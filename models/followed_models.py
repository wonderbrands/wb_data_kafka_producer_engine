from odoo import models, fields, api, tools

class BootstrapServers(models.Model):
    _name = 'bootstrap.servers'
    _description = 'Bootstrap Servers'

    bootstrap_server = fields.Char('Bootstrap Servers')
    followed_model = fields.Many2one('followed.model', 'Followed Model')

class FollowedModel(models.Model):
    _name = 'followed.model'
    _description = 'Followed Model'

    model = fields.Many2one('ir.model', 'Model')
    active = fields.Boolean('Active', default=True, help="Switch to enable/disable Kafka topic streaming for this model")
    bootstrap_servers = fields.One2many('bootstrap.servers', 'followed_model', 'Bootstrap Servers')
    use_uniques_bss = fields.Boolean('Use Uniques Bootstrap Servers')
    api_like = fields.Boolean('API Like')
    schema_like = fields.Boolean('Schema Like')

    @tools.ormcache()
    def _get_followed_models_map(self):
        """Return cached map of active followed models to avoid DB lookups on every write."""
        records = self.sudo().search([('active', '=', True)])
        return {
            rec.model.model: {
                'id': rec.id,
                'api_like': bool(rec.api_like),
                'schema_like': bool(rec.schema_like),
            }
            for rec in records
            if rec.model and rec.model.model
        }

    def _clear_followed_models_cache(self):
        if hasattr(self.env.registry, 'clear_cache'):
            self.env.registry.clear_cache()
        else:
            self._get_followed_models_map.clear_cache(self)

    @api.model
    def _register_default_models(self):
        """Idempotently register default API-like analytics models in followed.model."""
        target_models = (
            'res.partner',
            'account.journal',
            'stock.landed.cost',
            'crm.team',
            'stock.picking.type',
            'account.full.reconcile',
            'account.partial.reconcile',
        )
        IrModel = self.env['ir.model'].sudo()
        for model_name in target_models:
            ir_model = IrModel.search([('model', '=', model_name)], limit=1)
            if not ir_model:
                continue
            existing = self.sudo().with_context(active_test=False).search([('model', '=', ir_model.id)], limit=1)
            if not existing:
                self.sudo().create({
                    'model': ir_model.id,
                    'active': True,
                    'api_like': True,
                    'schema_like': False,
                })

    @api.model_create_multi
    def create(self, vals_list):
        records = super().create(vals_list)
        self._clear_followed_models_cache()
        for record in records:
            record._create_kafka_topics()
        return records

    def write(self, vals):
        res = super().write(vals)
        self._clear_followed_models_cache()
        if any(field in vals for field in ['api_like', 'schema_like', 'model', 'bootstrap_servers', 'use_uniques_bss', 'active']):
            for record in self:
                if record.active:
                    record._create_kafka_topics()
        return res

    def unlink(self):
        res = super().unlink()
        self._clear_followed_models_cache()
        return res

    def _create_kafka_topics(self):
        import threading
        import odoo
        if not self:
            return
        registry = self.env.registry
        ids = self.ids

        def run_in_background():
            with registry.cursor() as cr:
                env = api.Environment(cr, odoo.SUPERUSER_ID, {})
                records = env['followed.model'].browse(ids).exists()
                for record in records:
                    if not record.model or not record.active:
                        continue

                    handler = env['kafka.message.handler']
                    if record.api_like:
                        topic_name = f"{record.model.model}-_-api_like"
                        handler._ensure_topic_exists(topic_name, model_info=record)

                    if record.schema_like:
                        topic_name = f"{record.model.model}-_-schema_like"
                        handler._ensure_topic_exists(topic_name, model_info=record)
                cr.commit()

        self.env.cr.postcommit.add(
            lambda: threading.Thread(target=run_in_background, daemon=True).start()
        )

