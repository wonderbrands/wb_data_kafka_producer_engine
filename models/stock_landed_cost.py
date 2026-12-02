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
            self._enqueue_kafka_postcommit(self.ids, "update", followed_info)
        except Exception:
            _logger.error("Error queuing post-commit Kafka notification for stock.landed.cost", exc_info=True)

    def button_validate(self):
        res = super().button_validate()
        self._notify_kafka_landed_cost_state()
        return res
