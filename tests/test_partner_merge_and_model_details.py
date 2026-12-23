import importlib.util
import json
import os
import sys
import types
import unittest


def _install_odoo_stubs():
    """Install minimal odoo stubs so producer modules can be unit-tested standalone."""
    odoo_mod = types.ModuleType("odoo")
    http_mod = types.ModuleType("odoo.http")

    class _BaseModel:
        _inherit = None
        _name = None

    class _Model(_BaseModel):
        pass

    class _TransientModel(_BaseModel):
        pass

    class _Response:
        def __init__(self, body, content_type=None, status=200):
            self.body = body
            self.content_type = content_type
            self.status = status

    class _Controller:
        pass

    def _route(*args, **kwargs):
        def decorator(fn):
            return fn
        return decorator

    models_mod = types.ModuleType("odoo.models")
    models_mod.Model = _Model
    models_mod.TransientModel = _TransientModel
    api_mod = types.ModuleType("odoo.api")
    api_mod.model_create_multi = lambda fn: fn

    http_mod.Controller = _Controller
    http_mod.Response = _Response
    http_mod.route = _route
    http_mod.request = None

    odoo_mod.api = api_mod
    odoo_mod.models = models_mod
    odoo_mod.http = http_mod

    sys.modules["odoo"] = odoo_mod
    sys.modules["odoo.api"] = api_mod
    sys.modules["odoo.models"] = models_mod
    sys.modules["odoo.http"] = http_mod
    return http_mod


_HTTP_MOD = _install_odoo_stubs()

_BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


def _load_module(name, rel_path):
    spec = importlib.util.spec_from_file_location(name, os.path.join(_BASE_DIR, rel_path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


model_details_mod = _load_module("wb_model_details", "controllers/model_details.py")
account_move_mod = _load_module("wb_account_move", "models/account_move.py")


class _FakeField:
    def __init__(self, name, ttype):
        self.name = name
        self.ttype = ttype


class _FakeIrModel:
    def __init__(self, model_name, fields_list):
        self.model = model_name
        self.field_id = fields_list


class _FakeEnv(dict):
    def __init__(self, ir_model_obj):
        super().__init__()
        self._ir_model_obj = ir_model_obj

    def __getitem__(self, key):
        if key == "ir.model":
            return self
        return super().__getitem__(key)

    def sudo(self):
        return self

    def search(self, domain, limit=1):
        return self._ir_model_obj


class _FakeRequest:
    def __init__(self, ir_model_obj):
        self.env = _FakeEnv(ir_model_obj)


class TestModelDetailsPartnerOdooId(unittest.TestCase):
    def setUp(self):
        self.ctrl = model_details_mod.ModelDetails()

    def tearDown(self):
        _HTTP_MOD.request = None
        model_details_mod.request = None

    def _call_get_model(self, model_name, field_tuples, data_like="api_like"):
        fake_req = _FakeRequest(_FakeIrModel(model_name, [_FakeField(n, t) for n, t in field_tuples]))
        _HTTP_MOD.request = fake_req
        model_details_mod.request = fake_req
        resp = self.ctrl.get_model(model=model_name, data_like=data_like)
        self.assertEqual(resp.status, 200)
        return json.loads(resp.body)

    def test_account_models_with_partner_id_expose_partner_odoo_id(self):
        for m in ("account.move", "account.move.line"):
            data = self._call_get_model(m, [("partner_id", "many2one"), ("state", "selection"), ("raw", "binary")])
            self.assertEqual(data["fields"].get("partner_odoo_id"), "integer")
            self.assertNotIn("raw", data["fields"])

    def test_non_account_model_does_not_expose_partner_odoo_id(self):
        data = self._call_get_model("sale.order", [("partner_id", "many2one"), ("state", "selection")])
        self.assertNotIn("partner_odoo_id", data["fields"])

    def test_account_model_without_partner_id_does_not_expose_partner_odoo_id(self):
        data = self._call_get_model("account.journal", [("name", "char"), ("type", "selection")])
        self.assertNotIn("partner_odoo_id", data["fields"])


class _FakeRecordSet:
    def __init__(self, ids):
        self.ids = list(ids)

    def exists(self):
        return self

    def __len__(self):
        return len(self.ids)

    def __contains__(self, other):
        return isinstance(other, _FakeRecordSet) and set(other.ids).issubset(set(self.ids))

    def __sub__(self, other):
        other_set = set(other.ids)
        return _FakeRecordSet([i for i in self.ids if i not in other_set])

    def __getitem__(self, item):
        res = self.ids[item]
        return _FakeRecordSet(res) if isinstance(res, list) else res


class _FakeCursor:
    def __init__(self, move_ids, line_ids):
        self.move_ids = move_ids
        self.line_ids = line_ids
        self.queries = []
        self._last = []

    def execute(self, sql, params=None):
        self.queries.append((sql, params))
        if "FROM account_move_line" in sql:
            self._last = [(i,) for i in self.line_ids]
        elif "FROM account_move" in sql:
            self._last = [(i,) for i in self.move_ids]
        else:
            self._last = []

    def fetchall(self):
        return list(self._last)


class _FakeFollowedModel:
    def __init__(self, info=None, fields=None):
        self._info = info
        self._fields = fields or {}
        self.enqueued = []

    def _get_followed_info(self):
        return self._info

    def _enqueue_kafka_postcommit(self, ids, op, info):
        self.enqueued.append((list(ids), op, info))


class _FakePartnerModel:
    def browse(self, ids):
        return _FakeRecordSet(ids)


class _BaseMergeParent:
    raise_on_merge = False
    calls = []

    def _merge(self, partner_ids, dst_partner=None, extra_checks=True):
        self.calls.append((partner_ids, dst_partner, extra_checks))
        if self.raise_on_merge:
            raise RuntimeError("validation failed")
        return "merged"


class _TestableWizard(account_move_mod.BasePartnerMergeAutomaticWizard, _BaseMergeParent):
    def __init__(self, env, ordered_ids=None):
        self.env = env
        self._ordered_ids = ordered_ids or []
        _BaseMergeParent.calls = []
        _BaseMergeParent.raise_on_merge = False

    def _get_ordered_partner(self, ids):
        return _FakeRecordSet(self._ordered_ids)


class TestPartnerMergeHook(unittest.TestCase):
    def _make_env(self, move_ids, line_ids, with_commercial=True):
        move_fields = {"partner_id": object()}
        if with_commercial:
            move_fields["commercial_partner_id"] = object()
        move_model = _FakeFollowedModel({"id": 1, "api_like": True, "schema_like": False}, fields=move_fields)
        line_model = _FakeFollowedModel({"id": 2, "api_like": True, "schema_like": False})
        cr = _FakeCursor(move_ids, line_ids)

        class _Env(dict):
            pass

        env = _Env({
            "res.partner": _FakePartnerModel(),
            "account.move": move_model,
            "account.move.line": line_model,
        })
        env.cr = cr
        return env, cr, move_model, line_model

    def test_merge_with_explicit_dst_enqueues_move_and_lines(self):
        env, cr, move_model, line_model = self._make_env([10, 11], [100, 101, 102])
        wiz = _TestableWizard(env)
        res = wiz._merge([1, 2], dst_partner=_FakeRecordSet([2]), extra_checks=False)
        self.assertEqual(res, "merged")
        self.assertEqual(len(_BaseMergeParent.calls), 1)
        self.assertEqual(cr.queries[0][1], ((1,), (1,)))
        self.assertEqual(cr.queries[1][1], ((1,),))
        self.assertEqual(move_model.enqueued, [([10, 11], "update", {"id": 1, "api_like": True, "schema_like": False})])
        self.assertEqual(line_model.enqueued, [([100, 101, 102], "update", {"id": 2, "api_like": True, "schema_like": False})])

    def test_merge_with_implicit_dst_uses_ordered_partners(self):
        env, cr, move_model, line_model = self._make_env([20], [200])
        wiz = _TestableWizard(env, ordered_ids=[3, 4])
        wiz._merge([3, 4], dst_partner=None)
        self.assertEqual(cr.queries[0][1], ((3,), (3,)))
        self.assertEqual(move_model.enqueued[0][0], [20])
        self.assertEqual(line_model.enqueued[0][0], [200])

    def test_merge_exception_does_not_enqueue(self):
        env, _, move_model, line_model = self._make_env([10], [100])
        wiz = _TestableWizard(env)
        _BaseMergeParent.raise_on_merge = True
        with self.assertRaises(RuntimeError):
            wiz._merge([1, 2], dst_partner=_FakeRecordSet([2]))
        self.assertEqual(move_model.enqueued, [])
        self.assertEqual(line_model.enqueued, [])


if __name__ == "__main__":
    unittest.main()
