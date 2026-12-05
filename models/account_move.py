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
