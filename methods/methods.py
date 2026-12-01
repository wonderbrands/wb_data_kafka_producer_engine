import json
import datetime
import logging
from concurrent.futures import ThreadPoolExecutor
from odoo import models, api
import odoo

_logger = logging.getLogger(__name__)

# Global thread pool
executor = ThreadPoolExecutor(max_workers=4)


class KafkaAsyncMixin(models.AbstractModel):
    _inherit = "base"

    # ------------------------------
    # Helpers
    # ------------------------------
    def _convert(self, o):
        """Convert datetime to ISO string"""
        if isinstance(o, (datetime.date, datetime.datetime)):
            return o.isoformat()
        return str(o)

    def _record_label(self, record):
        """
        Return a human-readable label for any record or list of records.
        Handles single record, recordset, list, or nested list.
        """
        if record is None:
            return "None"

        # If it's iterable (list, tuple, recordset), join recursively
        if isinstance(record, (list, tuple)):
            return ", ".join([self._record_label(r) for r in record])

        # Try display_name
        try:
            return record.display_name
        except Exception:
            # Try id
            try:
                return str(record.id)
            except Exception:
                # fallback to str
                return str(record)

    def _prepare_vals(self, record, vals):
        """
        Prepare a dictionary of vals, resolving relational fields to labels and skipping binary fields
        """
        processed = {}
        for field, value in vals.items():
            field_obj = record._fields.get(field)
            if not field_obj:
                processed[field] = value
                continue

            if field_obj.type == "binary":
                continue

            if field_obj.type == "many2one":
                if isinstance(value, (list, tuple)) and len(value) == 2 and isinstance(value[0], int) and isinstance(value[1], str):
                    processed[field] = value[1]
                    continue
                # Leverage Odoo's batch prefetching
                relation_record = record[field]
                if relation_record:
                    processed[field] = self._record_label(relation_record)
                else:
                    processed[field] = value

            elif field_obj.type in ("one2many", "many2many"):
                relation_records = record[field]
                if relation_records:
                    processed[field] = [self._record_label(r) for r in relation_records]
                else:
                    processed[field] = []

            else:
                processed[field] = value

        return processed

    def _get_followed_info(self):
        """Return cached followed.model config dict for this model, or None."""
        if self._name in ("followed.model", "kafka.message.handler", "bootstrap.servers", "dump"):
            return None
        return self.env["followed.model"].sudo()._get_followed_models_map().get(self._name)

    def _is_origin_accepted(self):
        """
        Verify if current instance origin matches kafka_producer.accepted_origin.
        Protects production Kafka topics from test/staging instances restored from backups.
        """
        Config = self.env['ir.config_parameter'].sudo()
        accepted_origin_str = Config.get_param('kafka_producer.accepted_origin', '').strip()
        if not accepted_origin_str:
            return True

        accepted_origins = [o.strip().rstrip('/') for o in accepted_origin_str.split(',') if o.strip()]
        if not accepted_origins:
            return True

        base_url = Config.get_param('web.base.url', '').strip().rstrip('/')
        request_urls = []
        try:
            from odoo.http import request
            if request and hasattr(request, 'httprequest'):
                req = request.httprequest
                if hasattr(req, 'url_root') and req.url_root:
                    request_urls.append(req.url_root.strip().rstrip('/'))
                if hasattr(req, 'host_url') and req.host_url:
                    request_urls.append(req.host_url.strip().rstrip('/'))
                origin_header = req.headers.get('Origin')
                if origin_header:
                    request_urls.append(origin_header.strip().rstrip('/'))
        except Exception:
            pass

        for accepted in accepted_origins:
            if base_url and (base_url == accepted or base_url.startswith(accepted)):
                return True
            for req_url in request_urls:
                if req_url and (req_url == accepted or req_url.startswith(accepted)):
                    return True

        _logger.info("Kafka publishing skipped: current origin (base_url: '%s') does not match accepted_origin ('%s')", base_url, accepted_origin_str)
        return False

    def _background_job(self, messages, topic, operation_type, data_like):
        """Worker executed in a thread with a fresh DB cursor"""
        if not messages:
            return
        
        dbname = self.env.cr.dbname
        
        try:
            # Correct way to get registry
            with odoo.registry(dbname).cursor() as cr:
                # Use SUPERUSER_ID to avoid permission issues
                env = api.Environment(cr, odoo.SUPERUSER_ID, {})
                
                # Check / ensure topic asynchronously so broker issues never stall message ingestion
                full_topic = f"{topic}-_-{data_like}"
                model_info = env["followed.model"].search([("model.model", "=", topic)], limit=1)
                env["kafka.message.handler"]._ensure_topic_exists_async(full_topic, model_info=model_info)

                vals_list = []
                for msg in messages:
                    vals_list.append({
                        "message": msg,
                        "topic": full_topic,
                        "operation_type": operation_type,
                        "sent_status": "pending",
                        "data_like": data_like,
                    })
                
                try:
                    env["kafka.message.handler"].create(vals_list)
                    cr.commit()
                except Exception as e:
                    cr.rollback()
                    _logger.error("Failed to batch create kafka.message.handler records: %s", e, exc_info=True)
                
        except Exception as e:
            _logger.error("Background job failed completely: %s", e, exc_info=True)



    def _get_stored_scalar_fields(self):
        """Return stored scalar column names (excluding relational/binary/html) without triggering computes."""
        excluded_types = (
            "many2one",
            "one2many",
            "many2many",
            "binary",
            "html",
            "reference",
            "many2one_reference",
        )
        return [
            fname
            for fname, fobj in self._fields.items()
            if fname != "id"
            and getattr(fobj, "store", False)
            and getattr(fobj, "column_type", None)
            and fobj.type not in excluded_types
        ]

    def _enrich_api_vals_without_compute(self, record, processed_vals, db_row=None, scalar_fields=None):
        """Fill missing stored scalar fields (including _rec_name/create_date/write_date) from cache or raw SQL row."""
        fields_to_check = list(scalar_fields) if scalar_fields is not None else record._get_stored_scalar_fields()
        rec_name = getattr(record, "_rec_name", None)
        if rec_name and rec_name not in fields_to_check:
            rec_fobj = record._fields.get(rec_name)
            if (
                rec_fobj
                and getattr(rec_fobj, "store", False)
                and getattr(rec_fobj, "column_type", None)
                and rec_fobj.type not in ("many2one", "one2many", "many2many", "binary", "html", "reference", "many2one_reference")
            ):
                fields_to_check.append(rec_name)

        cache = record.env.cache
        lang = record.env.lang

        for fname in fields_to_check:
            if fname in processed_vals:
                continue
            fobj = record._fields.get(fname)
            if not fobj:
                continue

            val = None
            has_val = False
            try:
                if cache.contains(record, fobj):
                    val = cache.get(record, fobj)
                    has_val = True
            except Exception:
                has_val = False

            if not has_val and db_row is not None and fname in db_row:
                val = db_row.get(fname)
                has_val = True

            if not has_val or val is None:
                continue

            if getattr(fobj, "translate", False) and isinstance(val, dict):
                val = val.get(lang) or val.get("es_MX") or val.get("en_US") or next((v for v in val.values() if v), None)
                if val is None:
                    continue

            if fobj.type != "boolean" and val is False:
                continue

            processed_vals[fname] = val

    def _create_kafka_message_async(self, records, vals_list, operation_type, data_like, db_rows_by_id=None):
        """
        Prepare messages for records and submit to executor.
        For create/write, vals_list is required. For delete, pass None.
        """
        if not self._is_origin_accepted():
            return

        messages = []
        if vals_list:
            scalar_fields = records._get_stored_scalar_fields() if (data_like == 'api_like' and records) else None
            for record, vals in zip(records, vals_list):
                if data_like == 'api_like':
                    processed_vals = self._prepare_vals(record, vals)
                    db_row = db_rows_by_id.get(record.id) if db_rows_by_id else None
                    self._enrich_api_vals_without_compute(record, processed_vals, db_row=db_row, scalar_fields=scalar_fields)
                    if 'state' in record._fields and 'state' not in processed_vals:
                        try:
                            processed_vals['state'] = record.state
                        except Exception:
                            pass
                else:
                    processed_vals = vals
                processed_vals.update({
                    "odoo_internal_id": record.id,
                    "operation": operation_type,
                    "by": self.env.user.name or "Odoo System",
                    "timestamp": datetime.datetime.utcnow().isoformat(),
                })
                messages.append(json.dumps(processed_vals, default=self._convert))
        else:
            # For delete, use record info directly
            for record in records:
                data = {
                    "odoo_internal_id": record.id,
                    "record_name": self._record_label(record),
                    "model_name": record._name,
                    "operation": operation_type,
                    "timestamp": datetime.datetime.utcnow().isoformat(),
                    "by": self.env.user.name or "Odoo System",
                }
                messages.append(json.dumps(data, default=self._convert))

        #_logger.info("========================================")
        #_logger.info("Sending Kafka messages for %s: %s", records)

        executor.submit(self._background_job, messages, records[0]._name if records else "unknown", operation_type, data_like)

    def query_ids(self, rec_ids, model_name, fields=None):
        if not rec_ids:
            return []
        model = self.env[model_name]
        table = model._table
        cr = self.env.cr
        
        ids_tuple = tuple(rec_ids)
        if len(ids_tuple) == 1:
            query_placeholder = "= %s"
            query_val = ids_tuple[0]
        else:
            query_placeholder = "IN %s"
            query_val = ids_tuple

        if not fields:
            cr.execute(f"SELECT * FROM {table} WHERE id {query_placeholder}", (query_val,))
        else:
            cols = [f'"{f}"' for f in fields]
            cr.execute(f"SELECT {', '.join(cols)} FROM {table} WHERE id {query_placeholder}", (query_val,))
            
        rows = cr.fetchall()
        if not rows:
            return []
            
        colnames = [desc[0] for desc in cr.description]
        return [dict(zip(colnames, row)) for row in rows]

    def query_id(self, rec_id, model_name, fields=None):
        res = self.query_ids([rec_id], model_name, fields)
        return res[0] if res else None


    def write(self, vals):
        followed_info = self._get_followed_info()
        res = super().write(vals) 
        
        if followed_info and res:
            self.env.cr.flush()

            rows_by_id = {}
            if followed_info.get("schema_like"):
                try:
                    # Batch fetch all database rows in one SQL query instead of N queries in a loop!
                    rows = self.query_ids(self.ids, self._name)
                    rows_by_id = {row['id']: row for row in rows}
                except Exception:
                    _logger.error("Error fetching schema_like rows for write", exc_info=True)
            elif followed_info.get("api_like"):
                try:
                    scalar_cols = ["id"] + self._get_stored_scalar_fields()
                    rows = self.query_ids(self.ids, self._name, fields=scalar_cols)
                    rows_by_id = {row['id']: row for row in rows}
                except Exception:
                    _logger.warning("Error fetching stored scalar columns for api_like write", exc_info=True)

            if followed_info.get("api_like"):
                try:
                    vals_list = [vals] * len(self)
                    self._create_kafka_message_async(
                        self,
                        vals_list=vals_list,
                        operation_type="update",
                        data_like="api_like",
                        db_rows_by_id=rows_by_id,
                    )
                except Exception:
                    _logger.error("Error preparing Kafka messages for write", exc_info=True)

            if followed_info.get("schema_like"):
                try:
                    vals_list = [rows_by_id[record.id] for record in self if record.id in rows_by_id]
                    if vals_list:
                        self._create_kafka_message_async(self, vals_list=vals_list, operation_type="update", data_like="schema_like")
                except Exception:
                    _logger.error("Error preparing Kafka messages for write", exc_info=True)
        
        return res


    @api.model
    def create(self, vals):
        record = super().create(vals)
        followed_info = self._get_followed_info()
        if followed_info:
            rows_by_id = {}
            if followed_info.get("schema_like"):
                try:
                    rows = self.query_ids([record.id], record._name)
                    if rows:
                        rows_by_id = {rows[0]['id']: rows[0]}
                except Exception:
                    _logger.error("Error fetching schema_like row for create", exc_info=True)
            elif followed_info.get("api_like"):
                try:
                    scalar_cols = ["id"] + record._get_stored_scalar_fields()
                    rows = self.query_ids([record.id], record._name, fields=scalar_cols)
                    if rows:
                        rows_by_id = {rows[0]['id']: rows[0]}
                except Exception:
                    _logger.warning("Error fetching stored scalar columns for api_like create", exc_info=True)

            if followed_info.get("api_like"):
                try:
                    self._create_kafka_message_async(
                        record,
                        vals_list=[vals],
                        operation_type="create",
                        data_like="api_like",
                        db_rows_by_id=rows_by_id,
                    )
                except Exception:
                    _logger.error("Error preparing Kafka messages for create", exc_info=True)

            if followed_info.get("schema_like"):
                try:
                    if record.id in rows_by_id:
                        self._create_kafka_message_async(record, vals_list=[rows_by_id[record.id]], operation_type="create", data_like="schema_like")
                except Exception:
                    _logger.error("Error preparing Kafka messages for create", exc_info=True)
        return record


    # ------------------------------
    # Overridden unlink
    # ------------------------------
    def unlink(self):
        followed_info = self._get_followed_info()
        if followed_info:
            records_to_notify = list(self)  # copy before deletion
            result = super().unlink()
            if records_to_notify:
                if followed_info.get("api_like"):
                    try:
                        self._create_kafka_message_async(records_to_notify, vals_list=None, operation_type="delete", data_like="api_like")
                    except Exception:
                        _logger.error("Error preparing Kafka messages for delete", exc_info=True)

                if followed_info.get("schema_like"):
                    try:
                        self._create_kafka_message_async(records_to_notify, vals_list=None, operation_type="delete", data_like="schema_like")
                    except Exception:
                        _logger.error("Error preparing Kafka messages for delete", exc_info=True)

            return result
        else:
            return super().unlink()
