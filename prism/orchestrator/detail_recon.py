"""
detail_recon.py - Detail Recon of ONE alarm: asynchronous, cost-guarded, every run kept.

  DetailRecon(store)  the service. Pure rules (scope, cost guard, Admin override, duplicate-request prevention, run life cycle, stale jobs).
  BqDetailStore(rc)   the BigQuery side of it (rc = recon_runner.Recon: its _rows/_run/_dry helpers and table names).

Flow
  submit()       any caller (CLI, GUI): checks the alarm, builds the scope FROM THE ALARM (never from the caller), dry-runs the query, applies the scan
                 limit, writes a QUEUED request (or REFUSED when over the limit and nobody authorised an override).
  run_pending()  a worker (cron, `recon_runner.py detail-worker`): claims QUEUED requests, runs the query (one INSERT into recon_detail_result),
                 writes counts / bytes onto the request, finishes COMPLETED or FAILED. A heartbeat shows the job is alive.
  reap_stale()   RUNNING jobs without a heartbeat and QUEUED jobs nobody picked up become FAILED, so nothing stays "running" forever.
  Reading        list_runs / latest_completed / get_run / query_results are always scoped by BOTH alarm id and request id: histories of alarms that
                 share one window and dimension key never mix.

Orchestrator-side module (imports recon_logic). A request / run id is unique; a new run never changes an old one.
"""
import json
import logging
import re
import threading
import uuid
from typing import Dict, List, Optional

import recon_logic as rl

log = logging.getLogger("prism.detail")

ACTIVE = ("QUEUED", "RUNNING")                      # equivalent requests are not started twice while one of these exists
TERMINAL = ("COMPLETED", "FAILED", "REFUSED")
DEFAULT_MAX_BYTES = 200 * 1024 ** 3                 # detail.max_bytes of the definition (default 200 GB per run)
MAX_PAGE = 500
MIN_REASON = 5


class DetailError(ValueError):
    """A request that cannot be accepted (unknown alarm, no detail section, forged scope ...). The message is safe to show."""


def _clean_reason(text) -> str:
    return (text or "").strip()


DIM_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
INTERNAL_FIELDS = ("error", "claimed_by", "dims_filter", "heartbeat_at")


def _public(run: Optional[dict]) -> Optional[dict]:
    """A run as callers (the GUI) may see it: the raw error text (SQL, project names, stack text) and worker internals never leave the service."""
    if run is None:
        return None
    out = {k: v for k, v in run.items() if k not in INTERNAL_FIELDS and k != "context"}
    out["failed_reason_available"] = bool(run.get("error"))
    try:
        c = json.loads(run.get("context") or "null")
    except (TypeError, ValueError):
        c = None
    out["scope"] = c.get("scope") if isinstance(c, dict) else None      # what a side holds for this alarm's window / dimension values (only written when a side was empty)
    return out


# ============================================================================== service
class DetailRecon:
    def __init__(self, store, stale_minutes: int = 60, queued_minutes: int = 180, heartbeat_seconds: int = 60):
        self.store, self.stale_minutes, self.queued_minutes, self.heartbeat_seconds = store, stale_minutes, queued_minutes, heartbeat_seconds

    # -------------------------------------------------------------- scope
    def context(self, defs: Dict[str, dict], alarm_id: str, dims: Optional[dict] = None) -> dict:
        """The scope of a Detail Recon, taken from the ALARM row: reconciliation, window and dimension values. `dims` is only accepted for an alarm of the
        earlier per-window model (no dim_key); for a keyed alarm it must be empty or equal to the alarm's own values, so a forged value never changes
        what is scanned. Every name is checked against the definition."""
        alarm = self.store.get_alarm(alarm_id)
        if not alarm:
            raise DetailError("alarm not found")
        d = defs.get(alarm["recon_id"])
        if not d:
            raise DetailError("the reconciliation of this alarm is not available (unknown or invalid definition)")
        if not d.get("detail"):
            raise DetailError("this reconciliation has no 'detail' section in its definition")
        names = {x["name"] for x in d["dimensions"]}
        if alarm.get("dim_key"):
            own = rl.dim_values_of(alarm["dim_key"])
            if own is None:
                raise DetailError("the dimension key of this alarm cannot be read")
            if set(own) - names:
                raise DetailError(f"the alarm has dimension(s) the definition no longer has: {sorted(set(own) - names)}")
            if dims and {k: (None if v is None else str(v)) for k, v in dims.items()} != {k: (None if v is None else str(v)) for k, v in own.items()}:
                raise DetailError("dimension values do not match the alarm")
            dims_filter, dim_key, key_hash = own, alarm["dim_key"], alarm.get("dim_key_hash") or rl.dim_key_hash(alarm["dim_key"])
        else:
            dims_filter, dim_key, key_hash = dict(dims or {}), None, None
            if set(dims_filter) - names:
                raise DetailError(f"unknown dimension(s): {sorted(set(dims_filter) - names)}")
        w_from = alarm["window_start"]
        return {"alarm": alarm, "d": d, "w_from": w_from, "w_to": rl.window_end(w_from, d["grain"]), "dims_filter": dims_filter,
                "dim_key": dim_key, "dim_key_hash": key_hash}

    def _plan(self, ctx, request_id="X"):
        sql, params = rl.build_detail_run_sql(ctx["d"], ctx["dims_filter"], self.store.result_table)
        warnings = rl.validate_detail_scope(ctx["d"], sql)
        return sql, params, warnings

    def _query_params(self, ctx, request_id, dim_params) -> dict:
        return {"request_id": request_id, "alarm_id": ctx["alarm"]["alarm_id"], "recon_id": ctx["d"]["recon_id"], "alarm_dim_key": ctx["dim_key"],
                "w_from": ctx["w_from"], "w_to": ctx["w_to"], **dim_params}

    # -------------------------------------------------------------- submit
    def submit(self, defs, alarm_id: str, actor: dict, dims: Optional[dict] = None, override_reason: Optional[str] = None, dry_run: bool = False) -> dict:
        """actor = {"user": name, "is_admin": bool}, taken from the authenticated session by the caller, never from a request parameter.
        Returns a dict with request_id, status (QUEUED | REFUSED), bytes_estimated, bytes_limit; or duplicate_of when an equivalent request is active."""
        user = actor.get("user") or "unknown"
        ctx = self.context(defs, alarm_id, dims)
        d = ctx["d"]
        active = self.store.active_request(alarm_id)
        if active and not dry_run:
            log.info("detail recon for %s not started: request %s is %s", alarm_id, active["request_id"], active["status"])
            return {"duplicate_of": active["request_id"], "request_id": active["request_id"], "status": active["status"], "alarm_id": alarm_id}
        sql, dim_params, warnings = self._plan(ctx)
        request_id = f"REQ-{alarm_id}-{uuid.uuid4().hex[:8]}"
        est = self.store.dry_run(sql, self._query_params(ctx, request_id, dim_params))
        limit = int(d["detail"].get("max_bytes") or DEFAULT_MAX_BYTES)
        out = {"request_id": request_id, "alarm_id": alarm_id, "recon_id": d["recon_id"], "window_start": ctx["w_from"], "bytes_estimated": est,
               "bytes_limit": limit, "warnings": warnings}
        over = est > limit
        reason = _clean_reason(override_reason)
        override_by = None
        if over and reason:
            if not actor.get("is_admin"):
                self.store.audit("OVERRIDE_DENIED", request_id, alarm_id, d["recon_id"], user, {"bytes_estimated": est, "bytes_limit": limit, "reason": reason})
                raise PermissionError("only an administrator can override the scan limit")
            if len(reason) < MIN_REASON:
                raise DetailError(f"an override needs a reason of at least {MIN_REASON} characters")
            override_by = user
        if dry_run:
            return {**out, "dry_run": True, "would_refuse": over and override_by is None, "override_possible": over}
        status, refusal = "QUEUED", None
        if over and override_by is None:
            status = "REFUSED"
            refusal = (f"estimated scan {est} bytes exceeds the limit of {limit} bytes; "
                       "narrow the scope (partition column) or ask an administrator to override with a reason")
        row = {"request_id": request_id, "alarm_id": alarm_id, "recon_id": d["recon_id"], "requested_by": user, "status": status,
               "window_start": ctx["w_from"], "dim_key": ctx["dim_key"], "dim_key_hash": ctx["dim_key_hash"],
               "dims_filter": json.dumps(ctx["dims_filter"], sort_keys=True), "bytes_estimated": est, "bytes_limit": limit,
               "override_by": override_by, "override_reason": reason if override_by else None, "refusal_reason": refusal,
               "warnings": json.dumps(warnings) if warnings else None}
        if not self.store.insert_request(row):                      # lost a race with an equivalent request: report that one
            other = self.store.active_request(alarm_id) or {}
            return {"duplicate_of": other.get("request_id"), "request_id": other.get("request_id"), "status": other.get("status"), "alarm_id": alarm_id}
        self.store.audit("REQUESTED", request_id, alarm_id, d["recon_id"], user,
                         {"window_start": str(ctx["w_from"]), "dim_key": ctx["dim_key"], "bytes_estimated": est, "bytes_limit": limit, "status": status})
        if override_by:
            self.store.audit("LIMIT_OVERRIDE", request_id, alarm_id, d["recon_id"], user,
                             {"bytes_estimated": est, "bytes_limit": limit, "reason": reason})
        if status == "REFUSED":
            self.store.audit("REFUSED", request_id, alarm_id, d["recon_id"], user, {"bytes_estimated": est, "bytes_limit": limit})
        return {**out, "status": status, "refusal_reason": refusal, "override_by": override_by}

    # -------------------------------------------------------------- worker
    def run_pending(self, defs, worker: str, max_jobs: int = 5) -> List[dict]:
        done = []
        for req in self.store.next_queued(max_jobs):
            if not self.store.claim(req["request_id"], worker):
                continue                                           # another worker was faster
            done.append(self.execute(defs, req, worker))
        return done

    def _diagnose(self, d, ctx):
        """{"A": {"in_window": n, "in_scope": n}, "B": {...}} or None. Never fails the run: it is an explanation, not a result."""
        try:
            sql, params = rl.build_detail_diag_sql(d, ctx["dims_filter"])
            return self.store.diagnose(sql, {"w_from": ctx["w_from"], "w_to": ctx["w_to"], **params})
        except Exception:
            log.exception("detail scope diagnosis failed")
            return None

    def execute(self, defs, req: dict, worker: str) -> dict:
        rid, aid, recon = req["request_id"], req["alarm_id"], req["recon_id"]
        self.store.audit("STARTED", rid, aid, recon, worker, {})
        beat = _Heartbeat(self.store, rid, worker, self.heartbeat_seconds)
        try:
            d = defs.get(recon)
            if not d or not d.get("detail"):
                raise DetailError("reconciliation definition is not available")
            ctx = {"alarm": {"alarm_id": aid}, "d": d, "w_from": req["window_start"], "w_to": rl.window_end(req["window_start"], d["grain"]),
                   "dims_filter": json.loads(req.get("dims_filter") or "{}"), "dim_key": req.get("dim_key")}
            sql, dim_params, _ = self._plan(ctx)                   # rebuilt from the stored scope, validated again
            limit = int(req.get("bytes_limit") or DEFAULT_MAX_BYTES)
            est = int(req.get("bytes_estimated") or 0)
            cap = max(est * 2, limit) if req.get("override_by") else limit     # the limit is enforced by BigQuery too, even if the data grew since the estimate
            beat.start()
            processed = self.store.execute_insert(sql, self._query_params(ctx, rid, dim_params), cap)
            beat.stop()
            counts = self.store.run_counts(rid, aid, req.get("requested_at"))
            ctxinfo = {"files": self.store.file_context(d, ctx["w_from"], ctx["w_to"]), "scope": None}
            if counts.get("source_a_records") == 0 or counts.get("source_b_records") == 0:
                ctxinfo["scope"] = self._diagnose(d, ctx)          # a side found nothing: say whether the window, or only the dimension values, is empty
            fields = {**counts, "bytes_processed": processed, "context": json.dumps(ctxinfo, default=str)}
            if not self.store.finalize(rid, worker, "COMPLETED", fields):
                log.warning("detail request %s finished but was no longer RUNNING for %s (marked stale?)", rid, worker)
                return {"request_id": rid, "status": "LOST"}
            self.store.audit("COMPLETED", rid, aid, recon, worker, {"bytes_processed": processed, **counts})
            return {"request_id": rid, "status": "COMPLETED", **counts, "bytes_processed": processed}
        except Exception as e:                                     # never swallowed: logged, stored on the request, audited
            beat.stop()
            log.exception("detail request %s failed", rid)
            if not self.store.finalize(rid, worker, "FAILED", {"error": f"{type(e).__name__}: {e}"[:2000]}):
                log.warning("detail request %s could not be marked FAILED (no longer RUNNING for %s)", rid, worker)
            self.store.audit("FAILED", rid, aid, recon, worker, {"error": type(e).__name__})
            return {"request_id": rid, "status": "FAILED"}

    def reap_stale(self) -> List[str]:
        """RUNNING without a heartbeat for stale_minutes, QUEUED for queued_minutes: FAILED. A worker that finishes later finds the request no longer
        RUNNING and does not overwrite it (see finalize)."""
        out = []
        for r in self.store.stale(self.stale_minutes, self.queued_minutes):
            why = (f"abandoned: no heartbeat for {self.stale_minutes} minutes" if r["status"] == "RUNNING"
                   else f"never started: queued for more than {self.queued_minutes} minutes (is the detail worker scheduled?)")
            if self.store.fail_stale(r["request_id"], why):
                self.store.audit("STALE", r["request_id"], r["alarm_id"], r["recon_id"], "system", {"was": r["status"]})
                out.append(r["request_id"])
        return out

    # -------------------------------------------------------------- alarms (for the list that hosts the Detail Recon buttons)
    ALARM_STATES = ("PENDING", "OPEN", "ACKNOWLEDGED", "SUPPRESSED", "RESOLVED", "DIRTY")

    def list_alarms(self, states=("PENDING", "OPEN", "ACKNOWLEDGED"), recon_id: Optional[str] = None, days: int = 30, limit: int = 50, offset: int = 0,
                    window_from=None, window_to=None, dims: Optional[Dict[str, str]] = None) -> dict:
        """window_from / window_to (both, already validated by the caller) replace the `days` filter: windows in [from, to).
        dims = {dimension name: value} narrows the list to alarms with exactly those dimension values (names are checked here, values are parameters).
        Every row carries `measures`: the measures of the alarm that breached (A / B value, difference), so the list shows WHAT is mismatched."""
        if (window_from is None) != (window_to is None):
            raise DetailError("a window filter needs both ends")
        states = [s for s in states if s in self.ALARM_STATES]
        if not states:
            raise DetailError("choose at least one alarm state")
        days, limit, offset = max(1, min(int(days), 365)), max(1, min(int(limit), MAX_PAGE)), max(0, int(offset))
        dims = {k: str(v)[:200] for k, v in (dims or {}).items()}
        bad = [k for k in dims if not DIM_NAME.match(k)]
        if bad:
            raise DetailError(f"invalid dimension name(s): {bad[:3]}")
        total, rows = self.store.list_alarms(states, recon_id, days, limit, offset, window_from, window_to, **({"dims": dims} if dims else {}))
        latest = self.store.latest_by_alarm([r["alarm_id"] for r in rows]) if rows else {}
        items = {}
        if rows and hasattr(self.store, "items_for"):
            try:
                items = self.store.items_for([r["alarm_id"] for r in rows], min(r["window_start"] for r in rows), max(r["window_start"] for r in rows))
            except Exception:
                log.exception("alarm measures could not be loaded")          # the list still works without them
        return {"total": total, "rows": [{**r, "latest_run": latest.get(r["alarm_id"]), "measures": items.get(r["alarm_id"], [])} for r in rows], "limit": limit, "offset": offset}

    def latest_runs(self, alarm_ids: List[str]) -> Dict[str, dict]:
        """The newest run of each given alarm (alarm id -> run summary), for the Run / See Results buttons of a list. Alarms without a run are absent."""
        ids = [a for a in dict.fromkeys(alarm_ids)][:MAX_PAGE]
        return self.store.latest_by_alarm(ids) if ids else {}

    def get_alarm(self, alarm_id: str) -> dict:
        a = self.store.get_alarm(alarm_id)
        if not a:
            raise DetailError("alarm not found")
        return a

    # -------------------------------------------------------------- history and results (alarm scoped)
    def list_runs(self, alarm_id: str) -> List[dict]:
        return [_public(r) for r in self.store.list_runs(alarm_id)]

    def latest_completed(self, alarm_id: str) -> Optional[dict]:
        done = [r for r in self.store.list_runs(alarm_id) if r["status"] == "COMPLETED" and not r.get("deleted_at")]
        return _public(max(done, key=lambda r: r["requested_at"])) if done else None

    def get_run(self, alarm_id: str, request_id: str) -> dict:
        r = self.store.get_run(alarm_id, request_id)
        if not r:
            raise DetailError("run not found for this alarm")
        return _public(r)

    def query_results(self, alarm_id: str, request_id: str, status: Optional[str] = None, key_search: Optional[str] = None,
                      record_id_search: Optional[str] = None, limit: int = 50, offset: int = 0) -> dict:
        run = self.get_run(alarm_id, request_id)
        if run["status"] != "COMPLETED" or run.get("deleted_at"):
            raise DetailError("this run has no results")
        if status and status not in rl.DETAIL_STATUSES:
            raise DetailError(f"unknown status filter {status!r}")
        limit, offset = max(1, min(int(limit), MAX_PAGE)), max(0, int(offset))
        total, rows = self.store.query_results(run, status, (key_search or "").strip() or None, (record_id_search or "").strip() or None, limit, offset)
        return {"run": run, "total": total, "rows": rows, "limit": limit, "offset": offset}

    # -------------------------------------------------------------- administration
    def delete_run(self, alarm_id: str, request_id: str, actor: dict, reason: str) -> bool:
        """Admin only, audited. The results of one finished run are removed; the request row stays (deleted_at / deleted_by / reason). No automatic deletion exists."""
        if not actor.get("is_admin"):
            self.store.audit("DELETE_DENIED", request_id, alarm_id, None, actor.get("user") or "unknown", {})
            raise PermissionError("only an administrator can delete a Detail Recon run")
        reason = _clean_reason(reason)
        if len(reason) < MIN_REASON:
            raise DetailError(f"deleting a run needs a reason of at least {MIN_REASON} characters")
        run = self.get_run(alarm_id, request_id)
        if run["status"] in ACTIVE or run.get("deleted_at"):
            raise DetailError("only a finished run that is not yet deleted can be deleted")
        self.store.delete_run(run, actor["user"], reason)
        self.store.audit("DELETED", request_id, alarm_id, run["recon_id"], actor["user"], {"reason": reason, "status": run["status"]})
        return True


class _Heartbeat:
    """Touches the request every few seconds while the query runs, so the reaper can tell a live job from an abandoned one."""
    def __init__(self, store, request_id, worker, every):
        self.store, self.request_id, self.worker, self.every = store, request_id, worker, every
        self._stop, self._t = threading.Event(), None

    def start(self):
        self._t = threading.Thread(target=self._loop, daemon=True)
        self._t.start()

    def _loop(self):
        while not self._stop.wait(self.every):
            try:
                self.store.heartbeat(self.request_id, self.worker)
            except Exception:
                log.exception("heartbeat of %s failed", self.request_id)

    def stop(self):
        self._stop.set()
        if self._t:
            self._t.join(timeout=5)


# ============================================================================== BigQuery store
REQ_PUBLIC = ["request_id", "alarm_id", "recon_id", "run_no", "status", "requested_by", "requested_at", "started_at", "finished_at", "window_start",
              "dim_key", "bytes_estimated", "bytes_limit", "bytes_processed", "override_by", "override_at", "override_reason", "refusal_reason", "warnings",
              "matched_count", "only_in_a_count", "only_in_b_count", "value_diff_count", "duplicate_key_count", "duplicate_record_count",
              "source_a_records", "source_b_records", "deleted_at", "deleted_by", "delete_reason", "context"]
COUNT_COLS = ["matched_count", "only_in_a_count", "only_in_b_count", "value_diff_count", "duplicate_key_count", "duplicate_record_count",
              "source_a_records", "source_b_records"]


class BqDetailStore:
    """rc = recon_runner.Recon (or anything with _rows / _run / _dry and the table names). Not verified against a live BigQuery in this repository."""
    def __init__(self, rc):
        from google.cloud import bigquery
        self.bq, self.rc = bigquery, rc
        self.S, self.A = bigquery.ScalarQueryParameter, bigquery.ArrayQueryParameter
        self.req_t, self.alarm_t, self.reg_t = rc.req_t, rc.alarm_t, rc.reg_t
        self.item_t = getattr(rc, "item_t", None)
        self.result_table, self.audit_t = rc.detail_res_t, rc.audit_t

    # -- helpers
    TYPES = {"w_from": "TIMESTAMP", "w_to": "TIMESTAMP", "window_start": "TIMESTAMP", "since": "TIMESTAMP", "bytes_estimated": "INT64", "bytes_limit": "INT64",
             "bytes_processed": "INT64", "limit": "INT64", "offset": "INT64", "n": "INT64", **{c: "INT64" for c in COUNT_COLS}}

    def _p(self, params: dict):
        return [self.S(k, self.TYPES.get(k, "STRING"), v) for k, v in params.items()]

    def _row(self, r):
        return dict(r.items())

    # -- alarms and requests
    def get_alarm(self, alarm_id):
        rows = self.rc._rows(f"SELECT alarm_id, recon_id, window_start, state, severity, alarm_type, alarm_name, priority, dim_key, dim_key_hash, dim_values, breach_runs, last_seen_at "
                             f"FROM `{self.alarm_t}` WHERE alarm_id = @id", self._p({"id": alarm_id}))
        return self._row(rows[0]) if rows else None

    def items_for(self, alarm_ids, w_from, w_to) -> Dict[str, List[dict]]:
        """Breached measures of the given alarms (alarm id -> [{measure, label, priority, a_value, b_value, diff, diff_pct}] by priority). The window bounds the scan."""
        rows = self.rc._rows(f"SELECT alarm_id, measure, measure_label, priority, a_value, b_value, diff, diff_pct, a_rows, b_rows FROM `{self.item_t}` "
                             "WHERE alarm_id IN UNNEST(@ids) AND window_start >= @wf AND window_start <= @wt AND item_status = 'BREACHED' ORDER BY alarm_id, priority, measure",
                             [self.A("ids", "STRING", list(alarm_ids)), self.S("wf", "TIMESTAMP", w_from), self.S("wt", "TIMESTAMP", w_to)])
        out: Dict[str, List[dict]] = {}
        for r in rows:
            out.setdefault(r.alarm_id, []).append({"measure": r.measure, "label": r.measure_label or r.measure, "priority": r.priority, "a_value": r.a_value,
                                                   "b_value": r.b_value, "diff": r.diff, "diff_pct": r.diff_pct, "a_rows": r.a_rows, "b_rows": r.b_rows})
        return out

    def list_alarms(self, states, recon_id, days, limit, offset, window_from=None, window_to=None, dims=None):
        if window_from is not None:
            where = "state IN UNNEST(@states) AND window_start >= @wf AND window_start < @wt"
            base = [self.A("states", "STRING", list(states)), self.S("wf", "TIMESTAMP", window_from), self.S("wt", "TIMESTAMP", window_to)]
        else:
            where = "state IN UNNEST(@states) AND window_start >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @days DAY)"
            base = [self.A("states", "STRING", list(states)), self.S("days", "INT64", days)]
        if recon_id:
            where += " AND recon_id = @recon_id"; base.append(self.S("recon_id", "STRING", recon_id))
        for i, (name, value) in enumerate((dims or {}).items()):             # names were checked against DIM_NAME; the value is always a parameter
            if value == "(null)":
                where += f" AND JSON_VALUE(dim_key, '$.{name}') IS NULL"
            else:
                where += f" AND JSON_VALUE(dim_key, '$.{name}') = @dv{i}"; base.append(self.S(f"dv{i}", "STRING", value))
        total = self.rc._rows(f"SELECT COUNT(*) AS n FROM `{self.alarm_t}` WHERE {where}", base)[0].n
        rows = self.rc._rows(f"SELECT alarm_id, recon_id, window_start, state, severity, alarm_type, alarm_name, priority, dim_key, dim_values, breach_runs, last_seen_at "
                             f"FROM `{self.alarm_t}` WHERE {where} ORDER BY window_start DESC, priority, alarm_id LIMIT @limit OFFSET @offset",
                             base + self._p({"limit": limit, "offset": offset}))
        return int(total), [self._row(r) for r in rows]

    def latest_by_alarm(self, alarm_ids):
        rows = self.rc._rows(f"SELECT alarm_id, request_id, run_no, status, requested_at FROM `{self.req_t}` WHERE alarm_id IN UNNEST(@ids) "
                             "AND requested_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 365 DAY) "
                             "QUALIFY ROW_NUMBER() OVER (PARTITION BY alarm_id ORDER BY requested_at DESC) = 1", [self.A("ids", "STRING", list(alarm_ids))])
        return {r.alarm_id: self._row(r) for r in rows}

    def active_request(self, alarm_id):
        rows = self.rc._rows(f"SELECT request_id, status FROM `{self.req_t}` WHERE alarm_id = @a AND status IN ('QUEUED', 'RUNNING') "
                             "AND requested_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY) ORDER BY requested_at DESC LIMIT 1", self._p({"a": alarm_id}))
        return self._row(rows[0]) if rows else None

    def insert_request(self, r: dict) -> bool:
        """One statement: inserts only when no QUEUED / RUNNING request of the alarm exists, so two submits at the same moment cannot both start."""
        cols = ["request_id", "alarm_id", "recon_id", "requested_by", "status", "window_start", "dim_key", "dim_key_hash", "dims_filter", "bytes_estimated",
                "bytes_limit", "override_by", "override_reason", "refusal_reason", "warnings"]
        job = self.rc._run(f"""INSERT INTO `{self.req_t}` (request_id, alarm_id, recon_id, run_no, requested_by, requested_at, status, window_start, dim_key, dim_key_hash,
  dims_filter, bytes_estimated, bytes_limit, override_by, override_at, override_reason, refusal_reason, warnings, finished_at)
SELECT @request_id, @alarm_id, @recon_id, (SELECT IFNULL(MAX(run_no), 0) + 1 FROM `{self.req_t}` WHERE alarm_id = @alarm_id), @requested_by,
  CURRENT_TIMESTAMP(), @status, @window_start, @dim_key, @dim_key_hash, @dims_filter, @bytes_estimated, @bytes_limit, @override_by,
  IF(@override_by IS NULL, NULL, CURRENT_TIMESTAMP()), @override_reason, @refusal_reason, @warnings, IF(@status = 'REFUSED', CURRENT_TIMESTAMP(), NULL)
FROM (SELECT 1)                                       -- BigQuery: a SELECT with a WHERE needs a FROM
WHERE NOT EXISTS (SELECT 1 FROM `{self.req_t}` WHERE alarm_id = @alarm_id AND status IN ('QUEUED', 'RUNNING'))""", self._p({c: r.get(c) for c in cols}))
        return job.num_dml_affected_rows == 1

    def next_queued(self, n):
        rows = self.rc._rows(f"SELECT request_id, alarm_id, recon_id, requested_at, window_start, dim_key, dims_filter, bytes_estimated, bytes_limit, override_by "
                             f"FROM `{self.req_t}` WHERE status = 'QUEUED' AND requested_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY) "
                             "ORDER BY requested_at LIMIT @n", self._p({"n": n}))
        return [self._row(r) for r in rows]

    def claim(self, request_id, worker) -> bool:
        job = self.rc._run(f"UPDATE `{self.req_t}` SET status = 'RUNNING', started_at = CURRENT_TIMESTAMP(), heartbeat_at = CURRENT_TIMESTAMP(), claimed_by = @w "
                           "WHERE request_id = @r AND status = 'QUEUED'", self._p({"r": request_id, "w": worker}))
        return job.num_dml_affected_rows == 1

    def heartbeat(self, request_id, worker):
        self.rc._run(f"UPDATE `{self.req_t}` SET heartbeat_at = CURRENT_TIMESTAMP() WHERE request_id = @r AND status = 'RUNNING' AND claimed_by = @w",
                     self._p({"r": request_id, "w": worker}))

    def finalize(self, request_id, worker, status, fields: dict) -> bool:
        allowed = set(COUNT_COLS) | {"bytes_processed", "context", "error"}
        bad = set(fields) - allowed
        if bad:
            raise ValueError(f"cannot finalize with {sorted(bad)}")
        sets = "".join(f", {k} = @{k}" for k in fields)
        job = self.rc._run(f"UPDATE `{self.req_t}` SET status = @status, finished_at = CURRENT_TIMESTAMP(){sets} "
                           "WHERE request_id = @r AND status = 'RUNNING' AND claimed_by = @w", self._p({"status": status, "r": request_id, "w": worker, **fields}))
        return job.num_dml_affected_rows == 1

    def stale(self, running_minutes, queued_minutes):
        rows = self.rc._rows(f"""SELECT request_id, alarm_id, recon_id, status FROM `{self.req_t}`
WHERE requested_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY) AND (
  (status = 'RUNNING' AND COALESCE(heartbeat_at, started_at, requested_at) < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @m MINUTE))
  OR (status = 'QUEUED' AND requested_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @q MINUTE)))""", [self.S("m", "INT64", running_minutes), self.S("q", "INT64", queued_minutes)])
        return [self._row(r) for r in rows]

    def fail_stale(self, request_id, why) -> bool:
        job = self.rc._run(f"UPDATE `{self.req_t}` SET status = 'FAILED', finished_at = CURRENT_TIMESTAMP(), error = @e "
                           "WHERE request_id = @r AND status IN ('QUEUED', 'RUNNING')", self._p({"e": why, "r": request_id}))
        return job.num_dml_affected_rows == 1

    # -- query execution and counts
    def dry_run(self, sql, params: dict) -> int:
        return int(self.rc._dry(sql, self._qp(params)) or 0)

    def execute_insert(self, sql, params: dict, max_bytes: int):
        job = self.rc._run(sql, self._qp(params), max_bytes=max_bytes)
        return getattr(job, "total_bytes_processed", None)

    def _qp(self, params: dict):
        return [self.S(k, "TIMESTAMP" if k in ("w_from", "w_to") else "STRING", v) for k, v in params.items()]

    def run_counts(self, request_id, alarm_id, requested_at) -> dict:
        rows = self.rc._rows(rl.build_detail_summary_sql(self.result_table), self._p({"request_id": request_id, "alarm_id": alarm_id, "since": requested_at}))
        by = {r.status: self._row(r) for r in rows}
        n = lambda s, f="records": int((by.get(s) or {}).get(f) or 0)         # noqa: E731
        return {"matched_count": n("MATCHED"), "only_in_a_count": n("ONLY_IN_A"), "only_in_b_count": n("ONLY_IN_B"), "value_diff_count": n("VALUE_DIFF"),
                "duplicate_key_count": n("DUPLICATE_KEY", "keys"), "duplicate_record_count": n("DUPLICATE_KEY"),
                "source_a_records": sum(int(v.get("a_records") or 0) for v in by.values()), "source_b_records": sum(int(v.get("b_records") or 0) for v in by.values())}

    def diagnose(self, sql, params) -> dict:
        rows = self.rc._rows(sql, self._p(params))
        return {r.side: {"in_window": int(r.in_window), "in_scope": int(r.in_scope)} for r in rows}

    def file_context(self, d, w_from, w_to):
        """File health around the window (failed / quarantined / pending / duplicate files), kept on the request so a difference can be tied to it."""
        out = []
        for label, side in (("A", d["side_a"]), ("B", d["side_b"])):
            rows = self.rc._rows(
                f"SELECT source_type, status, COUNT(*) AS files FROM `{self.reg_t}` WHERE source_type IN UNNEST(@t) "
                "AND status IN ('FAILED','QUARANTINED','DISCOVERED','IN_PROGRESS','DUPLICATE') "
                "AND discovered_at >= TIMESTAMP_SUB(@f, INTERVAL 1 DAY) AND discovered_at < TIMESTAMP_ADD(@e, INTERVAL 2 DAY) GROUP BY source_type, status",
                [self.A("t", "STRING", side["source_types"]), self.S("f", "TIMESTAMP", w_from), self.S("e", "TIMESTAMP", w_to)])
            out += [{"side": label, "source_type": r.source_type, "status": r.status, "files": r.files} for r in rows]
        return out

    # -- reading (always alarm AND request)
    def list_runs(self, alarm_id):
        rows = self.rc._rows(f"SELECT {', '.join(REQ_PUBLIC)} FROM `{self.req_t}` WHERE alarm_id = @a ORDER BY requested_at DESC", self._p({"a": alarm_id}))
        return [self._row(r) for r in rows]

    def get_run(self, alarm_id, request_id):
        rows = self.rc._rows(f"SELECT {', '.join(REQ_PUBLIC)} FROM `{self.req_t}` WHERE alarm_id = @a AND request_id = @r", self._p({"a": alarm_id, "r": request_id}))
        return self._row(rows[0]) if rows else None

    def query_results(self, run, status, key_search, record_id_search, limit, offset):
        where = "request_id = @r AND alarm_id = @a AND created_at >= @since"
        p = {"r": run["request_id"], "a": run["alarm_id"], "since": run["requested_at"]}
        if status:
            where += " AND status = @status"; p["status"] = status
        if key_search:
            where += " AND STRPOS(LOWER(record_key), LOWER(@kq)) > 0"; p["kq"] = key_search
        if record_id_search:
            where += " AND (STRPOS(LOWER(IFNULL(a_record_id, '')), LOWER(@rq)) > 0 OR STRPOS(LOWER(IFNULL(b_record_id, '')), LOWER(@rq)) > 0)"; p["rq"] = record_id_search
        total = self.rc._rows(f"SELECT COUNT(*) AS n FROM `{self.result_table}` WHERE {where}", self._p(p))[0].n
        rows = self.rc._rows(f"SELECT status, side, record_key, a_record_id, b_record_id, a_file_id, b_file_id, a_values, b_values, diff_fields, dup_count_a, dup_count_b "
                             f"FROM `{self.result_table}` WHERE {where} ORDER BY status, record_key, a_record_id, b_record_id LIMIT @limit OFFSET @offset",
                             self._p({**p, "limit": limit, "offset": offset}))
        return int(total), [self._row(r) for r in rows]

    def delete_run(self, run, user, reason):
        self.rc._run(f"""BEGIN TRANSACTION;
DELETE FROM `{self.result_table}` WHERE request_id = @r AND alarm_id = @a AND created_at >= @since;
UPDATE `{self.req_t}` SET deleted_at = CURRENT_TIMESTAMP(), deleted_by = @u, delete_reason = @why WHERE request_id = @r AND alarm_id = @a;
COMMIT TRANSACTION;""", self._p({"r": run["request_id"], "a": run["alarm_id"], "since": run["requested_at"], "u": user, "why": reason}))

    # -- audit
    def audit(self, event, request_id, alarm_id, recon_id, actor, detail: dict):
        try:
            self.rc._run(f"INSERT INTO `{self.audit_t}` (event_id, event_ts, event, request_id, alarm_id, recon_id, actor, detail) "
                         "VALUES (@id, CURRENT_TIMESTAMP(), @e, @r, @a, @c, @u, @d)",
                         self._p({"id": uuid.uuid4().hex, "e": event, "r": request_id, "a": alarm_id, "c": recon_id, "u": actor, "d": json.dumps(detail, default=str)}))
        except Exception:
            log.exception("could not write audit event %s for %s", event, request_id)       # the audit failure is logged loudly, the user's action is not lost
