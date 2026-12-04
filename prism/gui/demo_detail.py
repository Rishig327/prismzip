"""
demo_detail.py - an in-memory Detail Recon store for the local demo and for the GUI tests. It implements the same interface as
detail_recon.BqDetailStore, so the real service (rules, cost guard, override, isolation, stale jobs) runs on top of it unchanged.
Nothing here talks to Google. `execute_insert` fabricates a deterministic result so every status and pagination can be shown.
"""
import json
import uuid
from datetime import datetime, timedelta, timezone

import recon_logic as rl

DEMO_RAW = {"recon_id": "pgw_vs_ncc", "grain": "HOUR", "trigger": "changed", "readiness_table": "p.d.R", "lookback_days": 2, "settle_hours": 1,
            "side_a": {"table": "p.d.AGG_PGW", "window_expr": "window_hour", "source_types": ["PGW"], "label": "PGW"},
            "side_b": {"table": "p.d.AGG_NCC", "window_expr": "window_hour", "source_types": ["NCC"], "label": "NCC"},
            "dimensions": [{"name": "ROAMING_TYPE", "a": "ROAMING_TYPE", "b": "ROAMING_TYPE"}, {"name": "APN", "a": "APN", "b": "APN"}],
            "measures": [{"name": "cdr_count", "a": "SUM(cdr_count)", "b": "SUM(cdr_count)", "priority": 1, "label": "Count"},
                         {"name": "data_volume", "a": "SUM(vol)", "b": "SUM(vol)", "priority": 2, "label": "Volume"}],
            "dashboard": {"title": "PGW vs NCC", "chart": {"type": "bar", "measures": ["cdr_count", "data_volume"]}},
            "detail": {"key": [{"name": "session_id", "a": "SESSION_ID", "b": "RDR_CHARGING_ID"}],
                       "compare": [{"name": "data_volume", "a": "SUM(MES_DATA_VOLUME)", "b": "SUM(MES_DATA_VOLUME)", "tol": 0}],
                       "table_a": "p.d.DET_PGW", "table_b": "p.d.DET_NCC", "window_expr_a": "EVT_TS", "window_expr_b": "EVT_TS",
                       "partition_col_a": "EVT_DATE", "partition_col_b": "EVT_DATE", "record_id_a": "CDR_ID", "record_id_b": "RDR_ID",
                       "dimensions": [{"name": "ROAMING_TYPE", "a": "ROAMING_TYPE", "b": "ROAMING_TYPE"}, {"name": "APN", "a": "APN", "b": "APN"}]}}


def demo_defs() -> dict:
    d = rl.validate_definition(DEMO_RAW)
    return {d["recon_id"]: d}


def _now():
    return datetime.now(timezone.utc)


def _alarm(aid, w, rt, apn, state, name, atype, prio, sev):
    key = json.dumps({"ROAMING_TYPE": rt, "APN": apn}, separators=(",", ":"))
    return {"alarm_id": aid, "recon_id": "pgw_vs_ncc", "window_start": w, "state": state, "severity": sev, "alarm_type": atype, "alarm_name": name,
            "priority": prio, "dim_key": key, "dim_key_hash": rl.dim_key_hash(key), "dim_values": key, "breach_runs": 1, "last_seen_at": _now()}


class MemDetailStore:
    result_table = "memory"

    def __init__(self, dry_bytes=2 * 1024 ** 3):
        self.alarms, self.reqs, self.results, self.audit_log = {}, {}, {}, []
        self.dry_bytes, self.fail_next, self.broken, self.one_sided = dry_bytes, None, False, None     # one_sided 'A' / 'B': only that side has records

    # ---- demo data
    def seed(self):
        w = _now().replace(minute=0, second=0, microsecond=0) - timedelta(hours=5)
        for a in (_alarm("ALM-pgw_vs_ncc-2026112810-aaaa0001", w, "1", "internet", "OPEN", "Count Mismatch", "MISMATCH", 1, "HIGH"),
                  _alarm("ALM-pgw_vs_ncc-2026112810-aaaa0002", w, "1", "internet", "DIRTY", "Count Mismatch", "MISMATCH", 1, "HIGH"),
                  _alarm("ALM-pgw_vs_ncc-2026112810-aaaa0003", w, "0", "ims", "OPEN", "Volume Mismatch", "MISMATCH", 2, "MEDIUM"),
                  _alarm("ALM-pgw_vs_ncc-2026112811-aaaa0004", w + timedelta(hours=1), "0", "wap", "PENDING", "Count Missing in NCC", "MISSING_IN_B", 1, "HIGH")):
            self.alarms[a["alarm_id"]] = a
        return self

    def _check(self):
        if self.broken:
            raise RuntimeError("BigQuery error: access denied for service account x@y.iam password=hunter2 at /srv/app/store.py line 99")

    # ---- alarms
    def get_alarm(self, aid):
        self._check(); return dict(self.alarms[aid]) if aid in self.alarms else None

    def list_alarms(self, states, recon_id, days, limit, offset, window_from=None, window_to=None, dims=None):
        self._check()
        self.last_list = {"states": tuple(states), "recon_id": recon_id, "days": days, "window_from": window_from, "window_to": window_to, "dims": dims}

        def has_dims(a):
            try:
                have = json.loads(a.get("dim_key") or "{}")
            except ValueError:
                have = {}
            return all(("(null)" if have.get(k) is None else str(have.get(k))) == v for k, v in (dims or {}).items())
        rows = sorted([a for a in self.alarms.values() if a["state"] in states and (not recon_id or a["recon_id"] == recon_id)
                       and (window_from is None or window_from <= a["window_start"] < window_to) and has_dims(a)],
                      key=lambda a: (a["window_start"], -a["priority"], a["alarm_id"]), reverse=True)
        return len(rows), [dict(r) for r in rows[offset:offset + limit]]

    def items_for(self, ids, w_from, w_to):
        """Breached measures of the alarms: from `self.items` (alarm dashboard demo rows) when present, else a small fixed set by alarm type."""
        out = {}
        for aid in ids:
            its = [i for i in getattr(self, "items", []) if i["alarm_id"] == aid and i["item_status"] == "BREACHED"]
            if its:
                out[aid] = [{"measure": i["measure"], "label": i["measure_label"], "priority": i["priority"], "a_value": i["a_value"], "b_value": i["b_value"],
                             "diff": i["diff"], "diff_pct": i["diff_pct"]} for i in sorted(its, key=lambda i: (i["priority"], i["measure"]))]
            elif aid in self.alarms:
                a = self.alarms[aid]
                if a.get("alarm_type") == "MISSING_IN_B":
                    out[aid] = [{"measure": "cdr_count", "label": "Count", "priority": 1, "a_value": 1200, "b_value": None, "diff": None, "diff_pct": None}]
                else:
                    out[aid] = [{"measure": "cdr_count" if a["priority"] == 1 else "data_volume", "label": "Count" if a["priority"] == 1 else "Volume", "priority": a["priority"],
                                 "a_value": 1000, "b_value": 940, "diff": -60, "diff_pct": 6.0}]
        return out

    def latest_by_alarm(self, ids):
        out = {}
        for aid in ids:
            runs = sorted([r for r in self.reqs.values() if r["alarm_id"] == aid], key=lambda r: r["requested_at"])
            if runs:
                r = runs[-1]; out[aid] = {k: r[k] for k in ("alarm_id", "request_id", "run_no", "status", "requested_at")}
        return out

    # ---- requests
    def active_request(self, aid):
        return next((dict(r) for r in self.reqs.values() if r["alarm_id"] == aid and r["status"] in ("QUEUED", "RUNNING")), None)

    def insert_request(self, r):
        self._check()
        if self.active_request(r["alarm_id"]):
            return False
        n = 1 + max([x["run_no"] for x in self.reqs.values() if x["alarm_id"] == r["alarm_id"]] or [0])
        self.reqs[r["request_id"]] = {**r, "run_no": n, "requested_at": _now() + timedelta(microseconds=len(self.reqs)), "started_at": None, "heartbeat_at": None,
                                      "finished_at": _now() if r["status"] == "REFUSED" else None, "claimed_by": None, "deleted_at": None, "deleted_by": None,
                                      "delete_reason": None, "override_at": _now() if r.get("override_by") else None, "bytes_processed": None, "error": None,
                                      **{c: None for c in ("matched_count", "only_in_a_count", "only_in_b_count", "value_diff_count", "duplicate_key_count",
                                                           "duplicate_record_count", "source_a_records", "source_b_records", "context")}}
        return True

    def next_queued(self, n):
        return [dict(r) for r in self.reqs.values() if r["status"] == "QUEUED"][:n]

    def claim(self, rid, w):
        r = self.reqs[rid]
        if r["status"] != "QUEUED":
            return False
        r.update(status="RUNNING", claimed_by=w, started_at=_now(), heartbeat_at=_now()); return True

    def heartbeat(self, rid, w):
        self.reqs[rid]["heartbeat_at"] = _now()

    def finalize(self, rid, w, status, fields):
        r = self.reqs[rid]
        if r["status"] != "RUNNING" or r["claimed_by"] != w:
            return False
        r.update(status=status, finished_at=_now(), **fields); return True

    def stale(self, rm, qm):
        now = _now()
        return [dict(r) for r in self.reqs.values()
                if (r["status"] == "RUNNING" and now - (r["heartbeat_at"] or r["requested_at"]) > timedelta(minutes=rm))
                or (r["status"] == "QUEUED" and now - r["requested_at"] > timedelta(minutes=qm))]

    def fail_stale(self, rid, why):
        r = self.reqs[rid]
        if r["status"] not in ("QUEUED", "RUNNING"):
            return False
        r.update(status="FAILED", finished_at=_now(), error=why); return True

    # ---- execution (fabricated result)
    def dry_run(self, sql, params):
        return self.dry_bytes

    def execute_insert(self, sql, params, cap):
        if self.fail_next:
            msg, self.fail_next = self.fail_next, None
            raise RuntimeError(msg)
        rows = []
        def add(status, key, side, a, b, av=None, bv=None, diff=None, da=1, db=1):
            rows.append({"status": status, "side": side, "record_key": json.dumps({"session_id": key}), "a_record_id": a, "b_record_id": b,
                         "a_file_id": "f-a-1" if a else None, "b_file_id": "f-b-1" if b else None, "a_values": av, "b_values": bv, "diff_fields": diff,
                         "dup_count_a": da, "dup_count_b": db})
        for i in range(1, 41): add("MATCHED", f"S{i:04d}", "BOTH", f"A-CDR-{i:04d}", f"B-RDR-{i:04d}", '{"data_volume":100}', '{"data_volume":100}', "")
        for i in range(41, 47): add("VALUE_DIFF", f"S{i:04d}", "BOTH", f"A-CDR-{i:04d}", f"B-RDR-{i:04d}", '{"data_volume":100}', '{"data_volume":90}', "data_volume")
        for i in range(47, 51): add("ONLY_IN_A", f"S{i:04d}", "A", f"A-CDR-{i:04d}", None, '{"data_volume":5}', None, "", 1, 0)
        for i in range(51, 54): add("ONLY_IN_B", f"S{i:04d}", "B", None, f"B-RDR-{i:04d}", None, '{"data_volume":7}', "", 0, 1)
        for i in (54, 55):
            add("DUPLICATE_KEY", f"S{i:04d}", "A", f"A-CDR-{i:04d}a", None, '{"apn":"internet"}', None, None, 2, 1)
            add("DUPLICATE_KEY", f"S{i:04d}", "A", f"A-CDR-{i:04d}b", None, '{"apn":"internet"}', None, None, 2, 1)
            add("DUPLICATE_KEY", f"S{i:04d}", "B", None, f"B-RDR-{i:04d}", None, '{"apn":"internet"}', None, 2, 1)
        if self.one_sided:                                       # a MISSING_IN_x alarm: the other side holds nothing
            rows = [{**r, "status": "ONLY_IN_" + self.one_sided, "side": self.one_sided, "diff_fields": "",
                     "a_record_id": r["a_record_id"] if self.one_sided == "A" else None, "b_record_id": r["b_record_id"] if self.one_sided == "B" else None}
                    for r in rows if r["status"] == "MATCHED"]
        for r in rows:
            r["alarm_id"] = params["alarm_id"]
        self.results[params["request_id"]] = rows
        return 1_234_567

    def run_counts(self, rid, aid, since):
        rows = self.results.get(rid, [])
        n = lambda s: sum(1 for r in rows if r["status"] == s)         # noqa: E731
        dups = [r for r in rows if r["status"] == "DUPLICATE_KEY"]
        return {"matched_count": n("MATCHED"), "only_in_a_count": n("ONLY_IN_A"), "only_in_b_count": n("ONLY_IN_B"), "value_diff_count": n("VALUE_DIFF"),
                "duplicate_key_count": len({r["record_key"] for r in dups}), "duplicate_record_count": len(dups),
                "source_a_records": sum(1 for r in rows if r["side"] in ("BOTH", "A")), "source_b_records": sum(1 for r in rows if r["side"] in ("BOTH", "B"))}

    def file_context(self, d, w_from, w_to):
        return []

    def diagnose(self, sql, params):
        if self.one_sided == "A":                                 # A has records, B has none in the window
            return {"A": {"in_window": 120, "in_scope": 40}, "B": {"in_window": 0, "in_scope": 0}}
        return {"A": {"in_window": 75, "in_scope": 0}, "B": {"in_window": 90, "in_scope": 30}}      # B has records, A has rows but none with these dimension values

    # ---- reading
    def list_runs(self, aid):
        self._check()
        return [dict(r) for r in sorted(self.reqs.values(), key=lambda r: r["requested_at"], reverse=True) if r["alarm_id"] == aid]

    def get_run(self, aid, rid):
        self._check()
        r = self.reqs.get(rid); return dict(r) if r and r["alarm_id"] == aid else None

    def query_results(self, run, status, kq, rq, limit, offset):
        self._check()
        rows = [r for r in self.results.get(run["request_id"], []) if r["alarm_id"] == run["alarm_id"]]
        if status: rows = [r for r in rows if r["status"] == status]
        if kq: rows = [r for r in rows if kq.lower() in r["record_key"].lower()]
        if rq: rows = [r for r in rows if rq.lower() in (r["a_record_id"] or "").lower() or rq.lower() in (r["b_record_id"] or "").lower()]
        rows.sort(key=lambda r: (r["status"], r["record_key"], r["a_record_id"] or "", r["b_record_id"] or ""))
        return len(rows), [{k: v for k, v in r.items() if k != "alarm_id"} for r in rows[offset:offset + limit]]

    def delete_run(self, run, user, reason):
        self.results.pop(run["request_id"], None)
        self.reqs[run["request_id"]].update(deleted_at=_now(), deleted_by=user, delete_reason=reason)

    def audit(self, event, rid, aid, recon, actor, detail):
        self.audit_log.append({"event": event, "request_id": rid, "alarm_id": aid, "recon_id": recon, "actor": actor, "detail": detail, "id": uuid.uuid4().hex})
