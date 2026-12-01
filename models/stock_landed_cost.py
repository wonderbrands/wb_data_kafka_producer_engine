# -*- coding: utf-8 -*-
import logging
from odoo import models

_logger = logging.getLogger(__name__)


class StockLandedCost(models.Model):
    _inherit = "stock.landed.cost"

    def _notify_kafka_landed_cost_state(self):
        """Ensure landed cost validation emits state, stored scalars, and picking_ids to Kafka."""
        try:
            followed_info = self._get_followed_info()
            if not followed_info or not self:
                return

            self.env.cr.flush()

            rows_by_id = {}
            if followed_info.get("schema_like"):
                rows = self.query_ids(self.ids, self._name)
                rows_by_id = {row["id"]: row for row in rows}
            elif followed_info.get("api_like"):
                scalar_cols = ["id"] + self._get_stored_scalar_fields()
                rows = self.query_ids(self.ids, self._name, fields=scalar_cols)
                rows_by_id = {row["id"]: row for row in rows}

            if followed_info.get("api_like"):
                vals_list = []
                for rec in self:
                    vals_list.append({
                        "state": rec.state,
                        "name": rec.name,
                        "date": rec.date,
                        "amount_total": rec.amount_total,
                        "picking_ids": [self._record_label(p) for p in rec.picking_ids] if rec.picking_ids else [],
                    })
                self._create_kafka_message_async(
                    self,
                    vals_list=vals_list,
                    operation_type="update",
                    data_like="api_like",
                    db_rows_by_id=rows_by_id,
                )

            if followed_info.get("schema_like"):
                vals_list = [rows_by_id[rec.id] for rec in self if rec.id in rows_by_id]
                if vals_list:
                    self._create_kafka_message_async(
                        self,
                        vals_list=vals_list,
                        operation_type="update",
                        data_like="schema_like",
                    )
        except Exception:
            _logger.error("Error notifying Kafka of stock.landed.cost validation", exc_info=True)

    def button_validate(self):
        res = super().button_validate()
        self._notify_kafka_landed_cost_state()
        return res
