# -*- coding: utf-8 -*-
import logging
from odoo import models

_logger = logging.getLogger(__name__)


class StockPicking(models.Model):
    _inherit = "stock.picking"

    def _notify_kafka_picking_state(self):
        """
        Ensures state transitions of stock.picking are emitted to Kafka.
        Since stock.picking.state is a computed stored field, state transitions
        bypass standard write(vals) and write directly to the database via cache flushes.
        """
        try:
            followed_info = self._get_followed_info()
            if not followed_info or not self:
                return
            self._enqueue_kafka_postcommit(self.ids, "update", followed_info)
        except Exception:
            _logger.error("Error queuing post-commit Kafka notification for stock.picking", exc_info=True)

    def _action_done(self):
        res = super()._action_done()
        self._notify_kafka_picking_state()
        return res

    def action_cancel(self):
        res = super().action_cancel()
        self._notify_kafka_picking_state()
        return res

    def action_confirm(self):
        res = super().action_confirm()
        self._notify_kafka_picking_state()
        return res

    def action_assign(self):
        res = super().action_assign()
        self._notify_kafka_picking_state()
        return res

    def button_validate(self):
        res = super().button_validate()
        self._notify_kafka_picking_state()
        return res
