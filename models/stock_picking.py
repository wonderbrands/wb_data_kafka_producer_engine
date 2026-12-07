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
        Also enqueues related sale.order and sale.order.line records so delivery-driven
        computed stored fields (qty_delivered, invoice_status) stay synced.
        """
        try:
            if not self:
                return
            followed_info = self._get_followed_info()
            if followed_info and self.ids:
                self._enqueue_kafka_postcommit(self.ids, "update", followed_info)

            if "sale_id" in self._fields:
                orders = self.mapped("sale_id")
                if orders:
                    so_info = orders._get_followed_info()
                    if so_info and orders.ids:
                        orders._enqueue_kafka_postcommit(orders.ids, "update", so_info)

            if "move_ids" in self._fields:
                moves = self.mapped("move_ids")
                if moves and "sale_line_id" in moves._fields:
                    sale_lines = moves.mapped("sale_line_id")
                    if sale_lines:
                        sl_info = sale_lines._get_followed_info()
                        if sl_info and sale_lines.ids:
                            sale_lines._enqueue_kafka_postcommit(sale_lines.ids, "update", sl_info)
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
