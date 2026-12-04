"""
recon_runner.py - PRISM reconciliation: aggregate recon -> alarms -> manual detailed recon.
Runs on the VM (orchestrator side), schedule it like the ingestion jobs.

    python orchestrator/recon_runner.py run  [RECON_ID ...]            # all enabled definitions if none given
    python orchestrator/recon_runner.py run  RECON_ID --dry-run        # validate SQL on BigQuery + show bytes, writes nothing
    python orchestrator/recon_runner.py alarms [--state OPEN --state PENDING]
    python orchestrator/recon_runner.py ack      ALARM_ID --by NAME [--note TEXT]
    python orchestrator/recon_runner.py suppress ALARM_ID --by NAME [--note TEXT]
    python orchestrator/recon_runner.py detail   ALARM_ID --by NAME [--override-reason TEXT] [--dry-run] [--run-now]   # submit a Detail Recon (QUEUED)
    python orchestrator/recon_runner.py detail-worker [--max N] [--worker NAME]   # run QUEUED Detail Recons (schedule every minute) and fail stale ones
    python orchestrator/recon_runner.py detail-runs ALARM_ID                      # history of one alarm
    python orchestrator/recon_runner.py detail-delete ALARM_ID REQUEST_ID --by NAME --reason TEXT   # administrator action, audited

Definitions: stored in VPDB_ADM.prism_recon_definition (config_admin.py recon-put / recon-show; template: recon_definitions.example.json).
For a quick local test add  --defs-file path.json  before the command. Alarms are written to
VPDB_ADM.recon_alarm and logged as one ERROR line starting PRISM_RECON_ALARM, which a Cloud Logging
log-based alert can turn into email / Teams / paging.
"""
import argparse
import json
import logging
import os
import sys

from google.cloud import bigquery

# Local run from the project folder: prism_settings.py lives in ../common (in the image it sits beside this file).
_COMMON = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common")
if os.path.isdir(_COMMON) and _COMMON not in sys.path:
    sys.path.append(_COMMON)

import config_store as cs

import recon_logic as rl
from detail_recon import BqDetailStore, DetailRecon
from config import CTL_DATASET, KMS_KEY, LOCATION, PROJECT

log = logging.getLogger("prism.recon")
S, A = bigquery.ScalarQueryParameter, bigquery.ArrayQueryParameter
ALARM_COLS, ALARM_TYPES = rl.ALARM_COLS, rl.ALARM_COL_TYPES      # (column list, BigQuery types of the non-STRING columns)


class Recon:
    def __init__(self, project=PROJECT, location=LOCATION, ctl=CTL_DATASET, kms_key=KMS_KEY, notify_fn=None):
        self.enc = bigquery.EncryptionConfiguration(kms_key_name=kms_key) if kms_key else None
        self.bq = bigquery.Client(project=project, location=location)
        t = lambda n: f"{project}.{ctl}.{n}"          # noqa: E731
        self.result_t, self.alarm_t, self.req_t = t("recon_result"), t("recon_alarm"), t("recon_detail_request")
        self.sum_t, self.sample_t, self.reg_t = t("recon_detail_summary"), t("recon_detail_sample"), t("file_registry")
        self.item_t, self.detail_res_t, self.audit_t = t("recon_alarm_item"), t("recon_detail_result"), t("recon_detail_audit")
        self.notify_fn = notify_fn or self._log_alarm

    # ------------------------------------------------------------ BigQuery helpers (CMEK on every job)
    def _cfg(self, params, dry_run=False, max_bytes=None):
        cfg = bigquery.QueryJobConfig(query_parameters=params or [])
        if self.enc is not None:
            cfg.destination_encryption_configuration = self.enc
        if dry_run:
            cfg.dry_run, cfg.use_query_cache = True, False
        if max_bytes:
            cfg.maximum_bytes_billed = int(max_bytes)
        return cfg

    def _run(self, sql, params=None, max_bytes=None, session_id=None, create_session=False):
        cfg = self._cfg(params, max_bytes=max_bytes)
        if create_session:
            cfg.create_session = True
        elif session_id:
            cfg.connection_properties = [bigquery.ConnectionProperty("session_id", session_id)]
        job = self.bq.query(sql, job_config=cfg)
        job.result()
        return job

    def _rows(self, sql, params=None):
        return list(self._run(sql, params).result())

    def _dry(self, sql, params=None) -> int:
        return self.bq.query(sql, job_config=self._cfg(params, dry_run=True)).total_bytes_processed or 0

    # ------------------------------------------------------------ aggregate recon
    def _recent_pending_files(self, d) -> int:
        """Files still moving through ingestion (recently discovered, not yet COMPLETED). While they
        exist, differences may just be data in flight, so results are provisional and no alarm is raised.
        Files stuck for longer than the grace period do NOT gate - that is a real problem to alarm on."""
        types = sorted(set(d["side_a"]["source_types"]) | set(d["side_b"]["source_types"]))
        rows = self._rows(
            f"SELECT COUNT(*) AS c FROM `{self.reg_t}` WHERE source_type IN UNNEST(@t) "
            "AND status IN ('DISCOVERED','IN_PROGRESS','FAILED') "
            "AND discovered_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @g MINUTE)",
            [A("t", "STRING", types), S("g", "INT64", int(d["pending_grace_minutes"]))])
        return rows[0].c if rows else 0

    def _due_windows(self, d, frm, to) -> list:
        """trigger 'changed': the windows that got new data since this recon last evaluated them (readiness table of both sources)."""
        sources = sorted(set(d["side_a"]["source_types"]) | set(d["side_b"]["source_types"]))
        rows = self._rows(rl.build_dirty_sql(d, self.result_t),
                          [S("recon_id", "STRING", d["recon_id"]), A("sources", "STRING", sources),
                           S("from_ts", "TIMESTAMP", frm), S("to_ts", "TIMESTAMP", to)])
        return [r.window_start for r in rows]

    def _run_changed(self, d: dict, frm, to, now, dry_run) -> dict:
        """Evaluates ONLY the windows with new data. Nothing to do = no query against the aggregate tables at all."""
        windows = self._due_windows(d, frm, to)
        out = {"recon_id": d["recon_id"], "trigger": "changed", "windows_due": len(windows)}
        if not windows:
            return {**out, "skipped": "no window has new data since it was last evaluated"}
        lo, hi = min(windows), rl.window_end(max(windows), d["grain"])
        run_id = f"RECON-{d['recon_id']}-{now:%Y%m%d%H%M%S}"
        params = [S("recon_id", "STRING", d["recon_id"]), S("from_ts", "TIMESTAMP", lo), S("to_ts", "TIMESTAMP", hi),
                  A("windows", "TIMESTAMP", windows), S("provisional", "BOOL", False), S("run_id", "STRING", run_id)]
        sql = rl.build_aggregate_sql(d, self.result_t, windows=True)
        if dry_run:
            return {**out, "dry_run": True, "bytes": self._dry(sql, params), "sql": sql, "windows": windows}
        self._run(sql, params)
        out.update({"run_id": run_id, "from": lo, "to": hi})
        out.update(self._evaluate(d, lo, hi, False, now, windows=windows, run_id=run_id))
        return out

    def run_aggregate(self, d: dict, now=None, dry_run=False) -> dict:
        now = now or rl.utcnow()
        frm, to = rl.window_range(d, now)
        if to <= frm:
            return {"recon_id": d["recon_id"], "skipped": "no settled windows yet"}
        if d.get("trigger") == "changed":
            return self._run_changed(d, frm, to, now, dry_run)
        pending = self._recent_pending_files(d) if d["gate_on_pending_files"] else 0
        provisional = pending > 0
        run_id = f"RECON-{d['recon_id']}-{now:%Y%m%d%H%M%S}"
        params = [S("recon_id", "STRING", d["recon_id"]), S("from_ts", "TIMESTAMP", frm),
                  S("to_ts", "TIMESTAMP", to), S("provisional", "BOOL", provisional), S("run_id", "STRING", run_id)]
        sql = rl.build_aggregate_sql(d, self.result_t)
        if dry_run:
            return {"recon_id": d["recon_id"], "dry_run": True, "bytes": self._dry(sql, params), "sql": sql}
        self._run(sql, params)
        out = {"recon_id": d["recon_id"], "run_id": run_id, "from": frm, "to": to,
               "pending_files": pending, "provisional": provisional}
        out.update(self._evaluate(d, frm, to, provisional, now, run_id=run_id))
        return out

    def _existing_alarms(self, recon_id, frm, to):
        """(window_start, dim_key_hash) -> the actionable or SUPPRESSED alarm of that identity, plus `stray` = further actionable alarms of an identity
        that already has one (should not exist; they are turned DIRTY). RESOLVED and DIRTY alarms are history and never looked at here."""
        rows = self._rows(
            f"SELECT * FROM `{self.alarm_t}` WHERE recon_id=@r AND window_start >= @f AND window_start < @t "
            "AND state IN ('PENDING','OPEN','ACKNOWLEDGED','SUPPRESSED') ORDER BY first_raised_at DESC",
            [S("r", "STRING", recon_id), S("f", "TIMESTAMP", frm), S("t", "TIMESTAMP", to)])
        existing, stray = {}, []
        for r in rows:
            a = dict(r.items())
            ident = (a["window_start"], a.get("dim_key_hash"))
            if ident in existing:
                stray.append(a)
            else:
                existing[ident] = a
        return existing, stray

    def _key_results(self, recon_id, frm, to, windows=None) -> dict:
        p = [S("recon_id", "STRING", recon_id), S("from_ts", "TIMESTAMP", frm), S("to_ts", "TIMESTAMP", to)]
        if windows is not None:
            p.append(A("windows", "TIMESTAMP", windows))
        out = {}
        for r in self._rows(rl.build_key_results_sql(self.result_t, windows is not None), p):
            x = dict(r.items())
            out.setdefault((x["window_start"], x["dim_key"]), []).append(x)
        return out

    def _evaluate(self, d, frm, to, provisional, now, windows=None, run_id=None) -> dict:
        p = [S("recon_id", "STRING", d["recon_id"]), S("from_ts", "TIMESTAMP", frm), S("to_ts", "TIMESTAMP", to)]
        only = windows is not None
        if only:
            p.append(A("windows", "TIMESTAMP", windows))
        evaluated = {r.window_start for r in self._rows(rl.build_evaluated_sql(self.result_t, only), p)}
        results = self._key_results(d["recon_id"], frm, to, windows)
        existing, stray = self._existing_alarms(d["recon_id"], frm, to)
        plan = rl.plan_alarm_changes(d, existing, results, evaluated, now, run_id, provisional, tuple(stray))
        self._apply_plan(d["recon_id"], plan, evaluated)
        for a in plan["notify"]:
            self.notify_fn(a)
        return {"windows_evaluated": len(evaluated), "keys_breached": len(results), "alarms_created": len(plan["new"]),
                "alarms_dirty": len(plan["dirty"]), "alarm_items": len(plan["items"]), "alarms_notified": len(plan["notify"]),
                "alarms_written": len(plan["new"]) + len(plan["touched"]) + len(plan["dirty"])}

    def _apply_plan(self, recon_id, plan, evaluated):
        """Writes a plan from rl.plan_alarm_changes as ONE session transaction (see rl.build_apply_steps), sent in several size-limited requests (rl.chunk_by_size): batching, no cap."""
        if not (plan["dirty"] or plan["new"] or plan["touched"]):
            return
        def struct_array(name, fields, rows):
            """ARRAY<STRUCT> parameter WITH its element type: the BigQuery client cannot infer the type of an EMPTY array of structs (ValueError)."""
            st = bigquery.StructQueryParameterType(*[bigquery.ScalarQueryParameterType(t, name=c) for c, t in fields])
            vals = [bigquery.StructQueryParameter(None, *[S(c, t, r.get(c)) for c, t in fields]) for r in rows]
            return bigquery.ArrayQueryParameter(name, st, vals)

        dirty_f = [("alarm_id", "STRING"), ("dirty_at", "TIMESTAMP"), ("replaced_by_alarm_id", "STRING")]
        alarm_f = [(c, ALARM_TYPES.get(c, "STRING")) for c in ALARM_COLS]
        item_f = [(c, rl.ITEM_COL_TYPES.get(c, "STRING")) for c in rl.ITEM_COLS]
        dirty = [{"alarm_id": a["alarm_id"], "dirty_at": a["dirty_at"], "replaced_by_alarm_id": rb} for a, rb in plan["dirty"]]
        steps = rl.build_apply_steps(self.alarm_t, self.item_t)

        # One transaction in a SESSION, many small requests: a single script carrying every row exceeds BigQuery's request size limit (HTTP 413) on a large run.
        # (a session also keeps the CMEK key on every statement - child jobs of a script do not inherit it.)
        sid = self._run("BEGIN TRANSACTION;", create_session=True).session_info.session_id
        try:
            def q(sql, params):
                self._run(sql, params, session_id=sid)
            for c in rl.chunk_by_size(dirty, [f for f, _ in dirty_f]):
                q(steps["dirty"], [struct_array("dirty", dirty_f, c)])
            for c in rl.chunk_by_size(plan["new"] + plan["touched"], ALARM_COLS):
                q(steps["alarms"], [struct_array("alarms", alarm_f, c)])
            for c in rl.chunk_by_size(plan["items"], rl.ITEM_COLS):
                q(steps["items"], [struct_array("items", item_f, c)])
            q(steps["assert"], [S("recon_id", "STRING", recon_id), A("windows", "TIMESTAMP", sorted(evaluated))])
            self._run("COMMIT TRANSACTION;", session_id=sid)
        except Exception:
            try:
                self._run("ROLLBACK TRANSACTION;", session_id=sid)
            except Exception:
                log.exception("rollback failed; aborting session %s", sid)
                try:
                    self._run("CALL BQ.ABORT_SESSION();", session_id=sid)
                except Exception:
                    log.exception("could not abort session %s", sid)
            raise

    @staticmethod
    def _log_alarm(a: dict):
        log.error("PRISM_RECON_ALARM %s", json.dumps({
            "alarm_id": a["alarm_id"], "recon_id": a["recon_id"], "window_start": str(a["window_start"]),
            "alarm_name": a.get("alarm_name"), "alarm_type": a.get("alarm_type"), "priority": a.get("priority"), "dim_key": a.get("dim_key"),
            "state": a["state"], "severity": a["severity"], "breach_runs": a["breach_runs"],
            "summary": json.loads(a["summary"]) if a.get("summary") else None}, default=str))

    # ------------------------------------------------------------ alarm handling
    def list_alarms(self, states):
        return self._rows(
            f"SELECT alarm_id, recon_id, window_start, state, severity, alarm_name, alarm_type, priority, dim_key, breach_runs, last_seen_at, acknowledged_by "
            f"FROM `{self.alarm_t}` WHERE state IN UNNEST(@s) ORDER BY window_start DESC LIMIT 200",
            [A("s", "STRING", states)])

    def _set_state(self, alarm_id, state, by, note) -> bool:
        job = self._run(
            f"UPDATE `{self.alarm_t}` SET state=@st, acknowledged_by=@by, acknowledged_at=CURRENT_TIMESTAMP(), "
            "note=@n, last_seen_at=CURRENT_TIMESTAMP() WHERE alarm_id=@id AND state IN ('PENDING','OPEN','ACKNOWLEDGED')",
            [S("st", "STRING", state), S("by", "STRING", by), S("n", "STRING", note), S("id", "STRING", alarm_id)])
        return job.num_dml_affected_rows == 1

    def ack(self, alarm_id, by, note=None):
        return self._set_state(alarm_id, "ACKNOWLEDGED", by, note)

    def suppress(self, alarm_id, by, note=None):
        return self._set_state(alarm_id, "SUPPRESSED", by, note)

    # ------------------------------------------------------------ Detail Recon (service: detail_recon.py)
    @property
    def detail(self) -> DetailRecon:
        if getattr(self, "_detail", None) is None:
            self._detail = DetailRecon(BqDetailStore(self))
        return self._detail


# ---------------------------------------------------------------------- CLI
def main(argv=None):
    ap = argparse.ArgumentParser(description="PRISM reconciliation")
    ap.add_argument("--defs-file", help="use this local JSON instead of the table (testing)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run"); r.add_argument("recon_ids", nargs="*"); r.add_argument("--dry-run", action="store_true")
    a = sub.add_parser("alarms"); a.add_argument("--state", action="append")
    for name in ("ack", "suppress"):
        x = sub.add_parser(name); x.add_argument("alarm_id"); x.add_argument("--by", required=True); x.add_argument("--note")
    dt = sub.add_parser("detail"); dt.add_argument("alarm_id"); dt.add_argument("--by", required=True)
    dt.add_argument("--dim", action="append", default=[], help="NAME=VALUE (only for an alarm of the earlier per-window model; a keyed alarm carries its own values)")
    dt.add_argument("--override-reason", help="run although the estimated scan is above the limit (administrator action, audited)")
    dt.add_argument("--dry-run", action="store_true"); dt.add_argument("--run-now", action="store_true", help="also run the request in this process")
    wk = sub.add_parser("detail-worker"); wk.add_argument("--max", type=int, default=5); wk.add_argument("--worker", default=f"worker-{os.uname().nodename}")
    hs = sub.add_parser("detail-runs"); hs.add_argument("alarm_id")
    dd = sub.add_parser("detail-delete"); dd.add_argument("alarm_id"); dd.add_argument("request_id"); dd.add_argument("--by", required=True); dd.add_argument("--reason", required=True)
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    rc = Recon()
    if args.cmd == "alarms":
        for row in rc.list_alarms(args.state or ["PENDING", "OPEN", "ACKNOWLEDGED"]):
            print(dict(row.items()))
        return 0
    if args.cmd in ("ack", "suppress"):
        ok = getattr(rc, args.cmd)(args.alarm_id, args.by, args.note)
        print("done" if ok else "no active alarm with that id")
        return 0 if ok else 1

    if args.cmd == "detail-runs":
        print(json.dumps(rc.detail.list_runs(args.alarm_id), indent=2, default=str))
        return 0
    if args.cmd == "detail-delete":                        # the command line is operator access to the VM: it acts as an administrator, and is audited as such
        rc.detail.delete_run(args.alarm_id, args.request_id, {"user": args.by, "is_admin": True}, args.reason)
        print("deleted")
        return 0

    invalid = []                                           # (recon_id, problems) of stored definitions that are skipped
    if args.defs_file:
        defs = rl.load_definitions(args.defs_file)
    else:
        store = cs.ConfigStore(cs.BqHelper(PROJECT, LOCATION, KMS_KEY), PROJECT, CTL_DATASET)
        defs = rl.parse_definitions(list(store.latest_recons().values()), strict=False, errors=invalid)
        for rid, why in invalid:                           # an invalid stored definition is reported, the others still run
            log.error("recon %s is skipped: its stored definition is invalid. Fix it and store it again with recon-put.\n%s", rid, why)
        if not defs and not invalid:
            print("no recon definitions in the table; add one with: python orchestrator/config_admin.py recon-put ID file.json --by NAME")
            return 1
    if args.cmd == "run":
        ids = args.recon_ids or [k for k, v in defs.items() if v["enabled"]]
        failed = len(invalid)                              # a skipped (invalid) definition makes the exit code 1
        for rid in ids:
            if rid not in defs:
                failed += 0 if any(rid == r for r, _ in invalid) else 1       # an unknown id counts; an invalid one is already counted
                log.error("recon %s is not available (unknown, or its definition is invalid: see above)", rid)
                continue
            try:
                res = rc.run_aggregate(defs[rid], dry_run=args.dry_run)
                print(json.dumps({k: v for k, v in res.items() if k != "sql"}, default=str))
                if args.dry_run:
                    print(res["sql"])
            except Exception:
                failed += 1
                log.exception("recon %s failed", rid)
        return 1 if failed else 0
    if args.cmd == "detail-worker":
        done = []
        for _ in range(20):                                  # drain the queue (up to 20 batches), then exit: started by the GUI on demand, it must not wait around
            batch = rc.detail.run_pending(defs, args.worker, args.max)
            done += batch
            if not batch:
                break
        reaped = rc.detail.reap_stale()
        print(json.dumps({"ran": done, "reaped": reaped}, default=str))
        return 1 if any(x["status"] == "FAILED" for x in done) else 0
    if args.cmd == "detail":
        dims = dict(x.split("=", 1) for x in args.dim) or None
        actor = {"user": args.by, "is_admin": True}        # command line = operator access to the VM (see docs/RECON_DETAIL.md)
        res = rc.detail.submit(defs, args.alarm_id, actor, dims, args.override_reason, args.dry_run)
        if args.run_now and not args.dry_run and res.get("status") == "QUEUED" and not res.get("duplicate_of"):
            res["run"] = rc.detail.run_pending(defs, f"cli-{args.by}", 1)
        print(json.dumps(res, indent=2, default=str))
        return 1 if res.get("status") == "REFUSED" else 0


if __name__ == "__main__":
    sys.exit(main())
