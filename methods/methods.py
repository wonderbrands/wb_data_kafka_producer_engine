import json
import datetime
import logging
from concurrent.futures import ThreadPoolExecutor
from odoo import models, api
import odoo

_logger = logging.getLogger(__name__)

# Global thread pool
executor = ThreadPoolExecutor(max_workers=4)

_POSTCOMMIT_QUEUE_KEY = "_wb_kafka_postcommit_queue"
_POSTCOMMIT_CHUNK_SIZE = 200
_EXCLUDED_API_M2M = ("message_partner_ids", "message_follower_ids", "activity_ids")


def _process_postcommit_batch(dbname, snapshot):
    """Fetch committed records on a fresh Postgres cursor and enqueue Kafka messages."""
    upserts = snapshot.get("upserts") or {}
    deletes = snapshot.get("deletes") or {}
    if not upserts and not deletes:
        return

    try:
        with odoo.modules.registry.Registry(dbname).cursor() as cr:
            env = api.Environment(cr, odoo.SUPERUSER_ID, {})
            base = env["base"]
            handler_env = env["kafka.message.handler"]

            # 1. Process upserts grouped by model
            upserts_by_model = {}
            for (model_name, rec_id), meta in upserts.items():
                upserts_by_model.setdefault(model_name, {})[rec_id] = meta

            for model_name, items_by_id in upserts_by_model.items():
                model_env = env[model_name].with_context(active_test=False)
                model_info = env["followed.model"].sudo().search([("model.model", "=", model_name)], limit=1)
                sorted_ids = sorted(items_by_id.keys())

                for i in range(0, len(sorted_ids), _POSTCOMMIT_CHUNK_SIZE):
                    chunk_ids = sorted_ids[i : i + _POSTCOMMIT_CHUNK_SIZE]
                    handlers_to_create = []

                    api_ids = [rid for rid in chunk_ids if items_by_id[rid]["api_like"]]
                    if api_ids:
                        handler_env._ensure_topic_exists_async(f"{model_name}-_-api_like", model_info=model_info)
                        recs = model_env.browse(api_ids).exists()
                        safe_fields = base._get_safe_api_like_fields(model_env)
                        read_rows = recs.read(safe_fields) if recs else []
                        rows_by_id = {r["id"]: r for r in read_rows}
                        for rec in recs:
                            row = rows_by_id.get(rec.id)
                            if row is None:
                                continue
                            data = base._prepare_vals(rec, row)
                            meta = items_by_id[rec.id]
                            data.update({
                                "odoo_internal_id": rec.id,
                                "operation": meta["op"],
                                "by": meta["by"],
                                "timestamp": meta["ts"],
                            })
                            handlers_to_create.append({
                                "message": json.dumps(data, default=base._convert),
                                "topic": f"{model_name}-_-api_like",
                                "operation_type": meta["op"],
                                "sent_status": "pending",
                                "data_like": "api_like",
                            })

                    schema_ids = [rid for rid in chunk_ids if items_by_id[rid]["schema_like"]]
                    if schema_ids:
                        handler_env._ensure_topic_exists_async(f"{model_name}-_-schema_like", model_info=model_info)
                        db_rows = base.query_ids(schema_ids, model_name)
                        db_by_id = {r["id"]: r for r in db_rows}
                        for rid in schema_ids:
                            db_row = db_by_id.get(rid)
                            if db_row is None:
                                continue
                            data = dict(db_row)
                            meta = items_by_id[rid]
                            data.update({
                                "odoo_internal_id": rid,
                                "operation": meta["op"],
                                "by": meta["by"],
                                "timestamp": meta["ts"],
                            })
                            handlers_to_create.append({
                                "message": json.dumps(data, default=base._convert),
                                "topic": f"{model_name}-_-schema_like",
                                "operation_type": meta["op"],
                                "sent_status": "pending",
                                "data_like": "schema_like",
                            })

                    if handlers_to_create:
                        try:
                            handler_env.create(handlers_to_create)
                            cr.commit()
                            env.invalidate_all()
                        except Exception as e:
                            cr.rollback()
                            _logger.error("Failed to create post-commit upsert handlers for %s: %s", model_name, e, exc_info=True)

            # 2. Process deletes grouped by model
            deletes_by_model = {}
            for (model_name, rec_id), dmeta in deletes.items():
                deletes_by_model.setdefault(model_name, []).append(dmeta)

            for model_name, dlist in deletes_by_model.items():
                model_info = env["followed.model"].sudo().search([("model.model", "=", model_name)], limit=1)
                has_api = any(d["api_like"] for d in dlist)
                has_schema = any(d["schema_like"] for d in dlist)
                if has_api:
                    handler_env._ensure_topic_exists_async(f"{model_name}-_-api_like", model_info=model_info)
                if has_schema:
                    handler_env._ensure_topic_exists_async(f"{model_name}-_-schema_like", model_info=model_info)

                for i in range(0, len(dlist), _POSTCOMMIT_CHUNK_SIZE):
                    handlers_to_create = []
                    for dmeta in dlist[i : i + _POSTCOMMIT_CHUNK_SIZE]:
                        msg_json = json.dumps(dmeta["payload"], default=base._convert)
                        if dmeta["api_like"]:
                            handlers_to_create.append({
                                "message": msg_json,
                                "topic": f"{model_name}-_-api_like",
                                "operation_type": "delete",
                                "sent_status": "pending",
                                "data_like": "api_like",
                            })
                        if dmeta["schema_like"]:
                            handlers_to_create.append({
                                "message": msg_json,
                                "topic": f"{model_name}-_-schema_like",
                                "operation_type": "delete",
                                "sent_status": "pending",
                                "data_like": "schema_like",
                            })
                    if handlers_to_create:
                        try:
                            handler_env.create(handlers_to_create)
                            cr.commit()
                        except Exception as e:
                            cr.rollback()
                            _logger.error("Failed to create post-commit delete handlers for %s: %s", model_name, e, exc_info=True)
    except Exception as e:
        _logger.error("Post-commit Kafka job failed: %s", e, exc_info=True)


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
                emit_partner_id = field == "partner_id" and record._name.startswith("account.")
                if isinstance(value, (list, tuple)) and len(value) == 2 and isinstance(value[0], int) and isinstance(value[1], str):
                    processed[field] = value[1]
                    if emit_partner_id:
                        processed["partner_odoo_id"] = value[0]
                    continue
                # Leverage Odoo's batch prefetching
                relation_record = record[field]
                if relation_record:
                    processed[field] = self._record_label(relation_record)
                    if emit_partner_id:
                        processed["partner_odoo_id"] = relation_record.id
                else:
                    processed[field] = value
                    if emit_partner_id:
                        processed["partner_odoo_id"] = None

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
        if not self.env.registry.ready:
            return None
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
            with odoo.modules.registry.Registry(dbname).cursor() as cr:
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


    _EXTRA_NON_STORED_API_FIELDS = {
        "stock.picking": ("picking_type_code",),
        "product.product": ("sku_classification",),
    }

    def _get_safe_api_like_fields(self, model):
        """Return stored fields safe for api_like reads (skip binary, one2many, chatter M2M), plus whitelisted non-stored fields."""
        fields_list = [
            fname for fname, fobj in model._fields.items()
            if getattr(fobj, "store", False)
            and fobj.type not in ("binary", "one2many")
            and fname not in _EXCLUDED_API_M2M
        ]
        for fname in self._EXTRA_NON_STORED_API_FIELDS.get(model._name, ()):
            if fname in model._fields and fname not in fields_list:
                fields_list.append(fname)
        return fields_list

    def _enqueue_kafka_postcommit(self, rec_ids, operation_type, followed_info, delete_payloads=None):
        """Coalesce record changes per transaction and dispatch after Postgres COMMIT."""
        if not followed_info or not self._is_origin_accepted():
            return

        api_like = bool(followed_info.get("api_like"))
        schema_like = bool(followed_info.get("schema_like"))
        if not api_like and not schema_like:
            return

        model_name = self._name
        dbname = self.env.cr.dbname
        by = self.env.user.name or "Odoo System"
        ts = datetime.datetime.utcnow().isoformat()

        cr = self.env.cr
        queue = cr.postcommit.data.get(_POSTCOMMIT_QUEUE_KEY)
        if queue is None:
            queue = {"upserts": {}, "deletes": {}}
            cr.postcommit.data[_POSTCOMMIT_QUEUE_KEY] = queue

            def _on_commit():
                q = cr.postcommit.data.pop(_POSTCOMMIT_QUEUE_KEY, None)
                if not q or (not q["upserts"] and not q["deletes"]):
                    return
                snapshot = {
                    "upserts": dict(q["upserts"]),
                    "deletes": dict(q["deletes"]),
                }
                q["upserts"].clear()
                q["deletes"].clear()
                executor.submit(_process_postcommit_batch, dbname, snapshot)

            cr.postcommit.add(_on_commit)

        upserts = queue["upserts"]
        deletes = queue["deletes"]

        if operation_type in ("create", "update"):
            for rid in rec_ids:
                key = (model_name, rid)
                prev = upserts.get(key)
                op = "create" if (prev and prev["op"] == "create") or operation_type == "create" else "update"
                upserts[key] = {
                    "op": op,
                    "api_like": (prev["api_like"] if prev else False) or api_like,
                    "schema_like": (prev["schema_like"] if prev else False) or schema_like,
                    "by": by,
                    "ts": ts,
                }
                deletes.pop(key, None)
        elif operation_type == "delete" and delete_payloads:
            for rid, payload in delete_payloads:
                key = (model_name, rid)
                prev = upserts.pop(key, None)
                if prev and prev["op"] == "create":
                    # Created and deleted within the same uncommitted transaction
                    continue
                deletes[key] = {
                    "payload": payload,
                    "api_like": api_like,
                    "schema_like": schema_like,
                }

    def _write_multi(self, vals_list):
        res = super()._write_multi(vals_list)
        followed_info = self._get_followed_info()
        if followed_info and self.ids:
            try:
                self._enqueue_kafka_postcommit(self.ids, "update", followed_info)
            except Exception:
                _logger.error("Error queuing post-commit Kafka messages for _write_multi", exc_info=True)
        return res

    def write(self, vals):
        followed_info = self._get_followed_info()
        res = super().write(vals)

        if followed_info and res and self.ids:
            try:
                self._enqueue_kafka_postcommit(self.ids, "update", followed_info)
            except Exception:
                _logger.error("Error queuing post-commit Kafka messages for write", exc_info=True)

        return res

    @api.model_create_multi
    def create(self, vals_list):
        records = super().create(vals_list)
        followed_info = self._get_followed_info()
        if followed_info and records.ids:
            try:
                records._enqueue_kafka_postcommit(records.ids, "create", followed_info)
            except Exception:
                _logger.error("Error queuing post-commit Kafka messages for create", exc_info=True)
        return records

    # ------------------------------
    # Overridden unlink
    # ------------------------------
    def unlink(self):
        followed_info = self._get_followed_info()
        if followed_info:
            by = self.env.user.name or "Odoo System"
            ts = datetime.datetime.utcnow().isoformat()
            delete_payloads = [
                (
                    rec.id,
                    {
                        "odoo_internal_id": rec.id,
                        "record_name": self._record_label(rec),
                        "model_name": rec._name,
                        "operation": "delete",
                        "timestamp": ts,
                        "by": by,
                    },
                )
                for rec in self
            ]
            result = super().unlink()
            if delete_payloads:
                try:
                    self._enqueue_kafka_postcommit([], "delete", followed_info, delete_payloads=delete_payloads)
                except Exception:
                    _logger.error("Error queuing post-commit Kafka messages for delete", exc_info=True)
            return result
        return super().unlink()
