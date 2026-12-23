# -*- coding: utf-8 -*-
import logging
from odoo import api, models

_logger = logging.getLogger(__name__)


class AccountMove(models.Model):
    _inherit = "account.move"

    def _notify_kafka_move_and_lines(self):
        """
        Enqueue move and line updates after state transitions (_post, button_draft, button_cancel).
        Lines' parent_state is a stored related field updated via cache flush without write().
        Also enqueues related sale.order and sale.order.line records so computed stored fields
        (invoice_status, qty_invoiced) stay synced.
        """
        try:
            if not self:
                return
            move_info = self._get_followed_info()
            if move_info and self.ids:
                self._enqueue_kafka_postcommit(self.ids, "update", move_info)

            lines = self.mapped("line_ids")
            if lines:
                line_info = lines._get_followed_info()
                if line_info and lines.ids:
                    lines._enqueue_kafka_postcommit(lines.ids, "update", line_info)
                if "sale_line_ids" in lines._fields:
                    sale_lines = lines.mapped("sale_line_ids")
                    if sale_lines:
                        sl_info = sale_lines._get_followed_info()
                        if sl_info and sale_lines.ids:
                            sale_lines._enqueue_kafka_postcommit(sale_lines.ids, "update", sl_info)
                        orders = sale_lines.mapped("order_id")
                        if orders:
                            so_info = orders._get_followed_info()
                            if so_info and orders.ids:
                                orders._enqueue_kafka_postcommit(orders.ids, "update", so_info)
        except Exception:
            _logger.error("Error queuing post-commit Kafka notification for account.move", exc_info=True)

    def _post(self, soft=True):
        res = super()._post(soft=soft)
        self._notify_kafka_move_and_lines()
        return res

    def button_draft(self):
        res = super().button_draft()
        self._notify_kafka_move_and_lines()
        return res

    def button_cancel(self):
        res = super().button_cancel()
        self._notify_kafka_move_and_lines()
        return res


class AccountMoveLine(models.Model):
    _inherit = "account.move.line"

    def _notify_kafka_reconciliation(self, lines):
        """Enqueue affected move lines and their parent moves when reconciliation changes."""
        try:
            if not lines:
                return
            line_info = lines._get_followed_info()
            if line_info and lines.ids:
                lines._enqueue_kafka_postcommit(lines.ids, "update", line_info)

            moves = lines.mapped("move_id")
            if moves:
                move_info = moves._get_followed_info()
                if move_info and moves.ids:
                    moves._enqueue_kafka_postcommit(moves.ids, "update", move_info)
        except Exception:
            _logger.error("Error queuing post-commit Kafka notification for reconciliation", exc_info=True)

    def reconcile(self):
        res = super().reconcile()
        self._notify_kafka_reconciliation(self)
        return res

    def remove_move_reconcile(self):
        affected = self | self.mapped("matched_debit_ids.debit_move_id") | self.mapped("matched_credit_ids.credit_move_id")
        res = super().remove_move_reconcile()
        self._notify_kafka_reconciliation(affected)
        return res


class AccountPartialReconcile(models.Model):
    _inherit = "account.partial.reconcile"

    @api.model_create_multi
    def create(self, vals_list):
        records = super().create(vals_list)
        try:
            affected = records.mapped("debit_move_id") | records.mapped("credit_move_id")
            if affected:
                affected._notify_kafka_reconciliation(affected)
        except Exception:
            _logger.error("Error queuing post-commit Kafka notification on partial reconcile create", exc_info=True)
        return records

    def unlink(self):
        affected = self.mapped("debit_move_id") | self.mapped("credit_move_id")
        res = super().unlink()
        try:
            if affected:
                affected._notify_kafka_reconciliation(affected)
        except Exception:
            _logger.error("Error queuing post-commit Kafka notification on partial reconcile unlink", exc_info=True)
        return res


class AccountFullReconcile(models.Model):
    _inherit = "account.full.reconcile"

    @api.model_create_multi
    def create(self, vals_list):
        records = super().create(vals_list)
        try:
            affected = records.mapped("reconciled_line_ids")
            if affected:
                affected._notify_kafka_reconciliation(affected)
        except Exception:
            _logger.error("Error queuing post-commit Kafka notification on full reconcile create", exc_info=True)
        return records

    def unlink(self):
        affected = self.mapped("reconciled_line_ids")
        res = super().unlink()
        try:
            if affected:
                affected._notify_kafka_reconciliation(affected)
        except Exception:
            _logger.error("Error queuing post-commit Kafka notification on full reconcile unlink", exc_info=True)
        return res


class BasePartnerMergeAutomaticWizard(models.TransientModel):
    _inherit = "base.partner.merge.automatic.wizard"

    def _merge(self, partner_ids, dst_partner=None, extra_checks=True):
        """Capture account.move / account.move.line IDs before SQL partner merge and re-enqueue updates post-commit."""
        move_ids = []
        line_ids = []
        try:
            partners = self.env["res.partner"].browse(
                partner_ids.ids if hasattr(partner_ids, "ids") else partner_ids
            ).exists()
            if len(partners) >= 2:
                if dst_partner and dst_partner in partners:
                    src_partners = partners - dst_partner
                else:
                    src_partners = self._get_ordered_partner(partners.ids)[:-1]
                src_ids = src_partners.ids
                if src_ids:
                    ids_tuple = tuple(src_ids)
                    if "commercial_partner_id" in self.env["account.move"]._fields:
                        self.env.cr.execute(
                            "SELECT id FROM account_move WHERE partner_id IN %s OR commercial_partner_id IN %s",
                            (ids_tuple, ids_tuple),
                        )
                    else:
                        self.env.cr.execute(
                            "SELECT id FROM account_move WHERE partner_id IN %s",
                            (ids_tuple,),
                        )
                    move_ids = [row[0] for row in self.env.cr.fetchall()]

                    self.env.cr.execute(
                        "SELECT id FROM account_move_line WHERE partner_id IN %s",
                        (ids_tuple,),
                    )
                    line_ids = [row[0] for row in self.env.cr.fetchall()]
        except Exception:
            _logger.error("Error querying affected account records before partner merge", exc_info=True)

        res = super()._merge(partner_ids, dst_partner=dst_partner, extra_checks=extra_checks)

        try:
            if move_ids:
                move_info = self.env["account.move"]._get_followed_info()
                if move_info:
                    self.env["account.move"]._enqueue_kafka_postcommit(move_ids, "update", move_info)
            if line_ids:
                line_info = self.env["account.move.line"]._get_followed_info()
                if line_info:
                    self.env["account.move.line"]._enqueue_kafka_postcommit(line_ids, "update", line_info)
        except Exception:
            _logger.error("Error queuing post-commit Kafka notification on partner merge", exc_info=True)

        return res
