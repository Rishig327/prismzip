"""
detail_routes.py - the alarm list and Detail Recon pages (server-rendered, no JavaScript, CSRF on every POST by app.py).

  GET  /alarms                                           alarm_list       module alarms >= View
  POST /alarms/<alarm>/detail/run                        detail_run       module detail_recon >= Edit      (Run Detail Recon)
  GET  /alarms/<alarm>/detail                            detail_results   module detail_recon >= View      (See Results)
  POST /alarms/<alarm>/detail/<request>/delete           detail_delete    module detail_admin >= Edit      (administrator, audited)

Rules enforced HERE and in orchestrator/detail_recon.py, never by hiding buttons:
  * who may do what comes from the server-side session (g.perms); the form carries no identity, no role, no scope.
  * the scope of a run (reconciliation, window, dimension values) is read from the alarm in the database. The run form accepts only `override_reason`;
    any other field (a forged dimension key, window, recon id, byte limit ...) is refused and audited.
  * a scan above the limit needs the detail_admin module AND a reason; the service re-checks and audits it.
  * errors shown to users are the service's own safe messages or a generic text; the exception goes to the log, never to the page.
"""
import json
import re
from datetime import datetime, timezone

from flask import abort, flash, g, redirect, render_template, request, url_for

import rbac

ALARM_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{2,199}$")
REQUEST_ID = re.compile(r"^REQ-[A-Za-z0-9._:-]{3,200}-[0-9a-f]{8}$")
RECON_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
RUN_FIELDS = {"csrf_token", "override_reason"}                       # the ONLY fields the run form may send
STATE_VIEWS = {"active": ("PENDING", "OPEN", "ACKNOWLEDGED"), "open": ("OPEN",), "history": ("DIRTY", "RESOLVED"),
               "all": ("PENDING", "OPEN", "ACKNOWLEDGED", "SUPPRESSED", "RESOLVED", "DIRTY")}
PAGE = 50


def _int(text, default, lo, hi):
    try:
        return max(lo, min(int(text), hi))
    except (TypeError, ValueError):
        return default


def _fmt_bytes(n):
    if n is None:
        return "—"
    n = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024


def _fmt_ts(v):
    return v.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if isinstance(v, datetime) else ("—" if v is None else str(v))


def _fmt_num(v):
    if v is None:
        return "—"
    try:
        f = float(v)
    except (TypeError, ValueError):
        return str(v)
    return f"{int(f):,}" if f == int(f) else f"{f:,.2f}"


def _dims(row):
    for k in ("dim_values", "dim_key"):
        try:
            v = json.loads(row.get(k) or "")
            if isinstance(v, dict):
                return {str(a): ("(null)" if b is None else str(b)) for a, b in v.items()}
        except (TypeError, ValueError):
            pass
    return {}


def register(app, detail, defs_loader, need, audit, forget, after_submit=None):
    """detail: detail_recon.DetailRecon or None.  defs_loader: () -> {recon_id: validated definition}.  after_submit: demo hook (runs the queued request at once)."""
    app.add_template_filter(_fmt_bytes, "bytes")
    app.add_template_filter(_fmt_ts, "ts")
    app.add_template_filter(_fmt_num, "num")

    def actor():
        return {"user": g.user["username"], "is_admin": rbac.allowed(g.perms, "detail_admin", rbac.EDIT)}

    def valid_alarm(alarm_id):
        if not ALARM_ID.match(alarm_id or ""):
            abort(404)
        return alarm_id

    def unavailable():
        return render_template("detail_unavailable.html"), 503

    # ------------------------------------------------------------------ alarm list (host of the two buttons)
    @app.get("/alarms")
    @need("alarms")
    def alarm_list():
        if detail is None:
            return unavailable()
        view = request.args.get("view", "active")
        view = view if view in STATE_VIEWS else "active"
        recon_id = (request.args.get("recon") or "").strip()
        recon_id = recon_id if RECON_ID.match(recon_id) else ""
        days = _int(request.args.get("days"), 30, 1, 365)
        page = _int(request.args.get("page"), 1, 1, 100000)
        data, error, cx, wf, wt = {"total": 0, "rows": []}, None, None, None, None
        dim_filter = {}
        defs_all = defs_loader()
        if recon_id and recon_id in defs_all:                           # dimension values from the dashboard (dim.<NAME>=value): the NAME must be a dimension of this reconciliation
            names = {x["name"] for x in defs_all[recon_id]["dimensions"]}
            for k in request.args:
                if k.startswith("dim."):
                    if k[4:] in names and request.args.get(k) is not None:
                        dim_filter[k[4:]] = request.args.get(k)[:200]
                    else:
                        flash(f"The filter {k[:40]} was ignored: it is not a dimension of this reconciliation.", "error")
        if recon_id and any(request.args.get(k) for k in ("date_from", "date_to", "hour")):
            d = defs_loader().get(recon_id)                            # context from the Reconciliation Dashboard: validated here, never trusted
            if d is None:
                flash("The date / hour context was ignored: unknown reconciliation.", "error")
            else:
                import recon_dash
                import recon_logic as rl
                c, problems = recon_dash.parse_range(d, request.args, max_days=366)       # the dashboard may link a whole month / year of alarms
                for msg in problems:
                    flash(msg, "error")
                if c["hour"]:
                    wf, wt = c["hour"], rl.window_end(c["hour"], d["grain"])
                else:
                    wf, wt = c["from_ts"], c["to_ts"]
                cx = {"date_from": c["date_from"].isoformat(), "date_to": c["date_to"].isoformat(), "hour": recon_dash.hour_token(c["hour"]) if c["hour"] else None,
                      "hour_label": _fmt_ts(c["hour"]) if c["hour"] else None}
        try:
            data = detail.list_alarms(STATE_VIEWS[view], recon_id or None, days, PAGE, (page - 1) * PAGE, wf, wt, dim_filter or None)
        except Exception:
            app.logger.exception("alarm list failed")
            error = "The alarms could not be loaded. Try again; if it persists, the problem has been logged for an administrator."
        rows = [{**r, "dims": _dims(r)} for r in data["rows"]]
        ctx_args = {**({"date_from": cx["date_from"], "date_to": cx["date_to"], "hour": cx["hour"]} if cx else {}), **{f"dim.{k}": v for k, v in dim_filter.items()}}
        labels = {rid: {"a": d["dashboard"]["labels"]["a"], "b": d["dashboard"]["labels"]["b"]} for rid, d in defs_all.items()}
        return render_template("alarms.html", ctx_args={k: v for k, v in ctx_args.items() if v is not None}, dim_filter=dim_filter, labels=labels, rows=rows, total=data["total"], page=page, pages=max(1, -(-data["total"] // PAGE)), view=view, days=days,
                               recon_id=recon_id, recons=sorted(defs_loader()), error=error, cx=cx, page_size=PAGE, views=list(STATE_VIEWS),
                               can_run=rbac.allowed(g.perms, "detail_recon", rbac.EDIT), can_view=rbac.allowed(g.perms, "detail_recon", rbac.VIEW))

    # ------------------------------------------------------------------ Run Detail Recon
    @app.post("/alarms/<alarm_id>/detail/run")
    @need("detail_recon", rbac.EDIT)
    def detail_run(alarm_id):
        valid_alarm(alarm_id)
        extra = (set(request.form) - RUN_FIELDS) | set(request.args)
        if extra:                                                      # a forged scope never reaches the service
            audit("DETAIL_RECON_REJECTED", g.user["username"], f"alarm={alarm_id} unexpected fields: {sorted(extra)[:10]}")
            abort(400, "The request contained unexpected fields.")
        if detail is None:
            return unavailable()
        reason = (request.form.get("override_reason") or "").strip()[:300]
        try:
            res = detail.submit(defs_loader(), alarm_id, actor(), None, reason or None)
        except PermissionError:
            audit("DETAIL_OVERRIDE_DENIED", g.user["username"], f"alarm={alarm_id}")
            abort(403)
        except Exception as e:
            from detail_recon import DetailError
            if isinstance(e, DetailError):
                flash(str(e), "error")
            else:
                app.logger.exception("detail recon submit failed")
                flash("Detail Recon could not be started. The problem has been logged.", "error")
            return redirect(url_for("alarm_list"))
        rid = res.get("request_id")
        if res.get("duplicate_of"):
            audit("DETAIL_RECON_DUPLICATE", g.user["username"], f"alarm={alarm_id} request={rid} already {res.get('status')}")
            flash(f"A Detail Recon for this alarm is already {str(res.get('status')).lower()}.", "info")
        else:
            audit("DETAIL_RECON_REQUESTED", g.user["username"],
                  f"alarm={alarm_id} recon={res.get('recon_id')} window={res.get('window_start')} request={rid} status={res.get('status')} "
                  f"estimate_bytes={res.get('bytes_estimated')} limit_bytes={res.get('bytes_limit')} override_by={res.get('override_by') or ''}")
            if res.get("override_by"):
                audit("DETAIL_LIMIT_OVERRIDE", g.user["username"], f"alarm={alarm_id} request={rid} estimate_bytes={res.get('bytes_estimated')} "
                                                                  f"limit_bytes={res.get('bytes_limit')} reason={reason}")
            if res["status"] == "REFUSED":
                flash("This Detail Recon was not started: " + res["refusal_reason"], "error")
            else:
                flash("Detail Recon queued. This page refreshes while it runs; you can leave and come back.", "ok")
                if after_submit:
                    after_submit()
        forget()
        return redirect(url_for("detail_results", alarm_id=alarm_id, run=rid))

    # ------------------------------------------------------------------ See Results
    @app.get("/alarms/<alarm_id>/detail")
    @need("detail_recon")
    def detail_results(alarm_id):
        valid_alarm(alarm_id)
        if detail is None:
            return unavailable()
        from detail_recon import DetailError
        from recon_logic import DETAIL_STATUSES
        run_id = (request.args.get("run") or "").strip()
        if run_id and not REQUEST_ID.match(run_id):
            abort(404)
        status = request.args.get("status") or ""
        status = status if status in DETAIL_STATUSES else ""
        key_q, rid_q = (request.args.get("key") or "").strip()[:200], (request.args.get("rid") or "").strip()[:200]
        page = _int(request.args.get("page"), 1, 1, 1000000)
        ctx = {"alarm": None, "runs": [], "run": None, "active_run": None, "results": None, "error": None, "result_error": None}
        try:
            alarm = detail.get_alarm(alarm_id)
            runs = detail.list_runs(alarm_id)                          # this alarm only: same-key alarms have their own history
        except DetailError:
            abort(404)
        except Exception:
            app.logger.exception("detail results: load failed")
            return render_template("detail_results.html", **{**ctx, "error": "The Detail Recon history could not be loaded. Try again; the problem has been logged."},
                                   alarm_id=alarm_id, **_flags()), 200
        ctx.update(alarm=alarm, runs=runs, dims=_dims(alarm))
        ctx["active_run"] = next((r for r in runs if r["status"] in ("QUEUED", "RUNNING")), None)
        if run_id:
            run = next((r for r in runs if r["request_id"] == run_id), None)
            if run is None:
                abort(404)                                             # a run of another alarm is never shown here
        else:
            done = [r for r in runs if r["status"] == "COMPLETED" and not r.get("deleted_at")]
            run = done[0] if done else (runs[0] if runs else None)     # runs are newest first: the latest completed one opens by itself
        ctx["run"] = run
        if run and run["status"] == "COMPLETED" and not run.get("deleted_at"):
            try:
                ctx["results"] = detail.query_results(alarm_id, run["request_id"], status or None, key_q or None, rid_q or None, PAGE, (page - 1) * PAGE)
            except DetailError as e:
                ctx["result_error"] = str(e)
            except Exception:
                app.logger.exception("detail results: query failed")
                ctx["result_error"] = "The results could not be loaded. Try again; the problem has been logged."
        total = ctx["results"]["total"] if ctx["results"] else 0
        return render_template("detail_results.html", **ctx, alarm_id=alarm_id, status=status, key_q=key_q, rid_q=rid_q, page=page,
                               pages=max(1, -(-total // PAGE)), statuses=DETAIL_STATUSES, page_size=PAGE, refresh=bool(ctx["active_run"]), **_flags())

    def _flags():
        return {"can_run": rbac.allowed(g.perms, "detail_recon", rbac.EDIT), "can_admin": rbac.allowed(g.perms, "detail_admin", rbac.EDIT)}

    # ------------------------------------------------------------------ administrator: delete a historical run
    @app.post("/alarms/<alarm_id>/detail/<request_id>/delete")
    @need("detail_admin", rbac.EDIT)
    def detail_delete(alarm_id, request_id):
        valid_alarm(alarm_id)
        if not REQUEST_ID.match(request_id):
            abort(404)
        extra = set(request.form) - {"csrf_token", "reason"}
        if extra or request.args:
            audit("DETAIL_RECON_REJECTED", g.user["username"], f"delete alarm={alarm_id} unexpected fields: {sorted(extra | set(request.args))[:10]}")
            abort(400, "The request contained unexpected fields.")
        if detail is None:
            return unavailable()
        from detail_recon import DetailError
        reason = (request.form.get("reason") or "").strip()[:300]
        try:
            detail.delete_run(alarm_id, request_id, actor(), reason)
        except PermissionError:
            abort(403)
        except DetailError as e:
            flash(str(e), "error")
            return redirect(url_for("detail_results", alarm_id=alarm_id, run=request_id))
        except Exception:
            app.logger.exception("detail run delete failed")
            flash("The run could not be deleted. The problem has been logged.", "error")
            return redirect(url_for("detail_results", alarm_id=alarm_id, run=request_id))
        audit("DETAIL_RUN_DELETED", g.user["username"], f"alarm={alarm_id} request={request_id} reason={reason}")
        forget()
        flash("The results of this run were deleted. The request stays in the history.", "ok")
        return redirect(url_for("detail_results", alarm_id=alarm_id))
