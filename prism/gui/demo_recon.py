"""
demo_recon.py - data for the Reconciliation Dashboard in demo mode and in the GUI tests. No Google access.

  DEMO_RAW_2          a SECOND reconciliation with different dimensions, measures, labels and dashboard settings (the same renderer must serve both)
  demo_defs_all()     validated definitions of both
  ReconDemoRunner     answers recon_dash.ReconQuery objects from fabricated recon_result rows. It reads the query's structured `spec` (what the SQL asks for) and
                      computes the answer in Python, so the page is exercised end to end. It is NOT a SQL interpreter: it cannot prove the SQL is right. Rows are generated from
                      the definition (its dimension and measure names), never from fixed PGW / NCC lists.
"""
import zlib
from datetime import datetime, timedelta, timezone

import demo_detail
import recon_logic as rl
from dash_exec import QueryError, Result

DEMO_RAW_2 = {"recon_id": "msc_vs_billing", "grain": "HOUR", "trigger": "changed", "readiness_table": "p.d.R2", "lookback_days": 2, "settle_hours": 1,
              "side_a": {"table": "p.d.AGG_MSC", "window_expr": "window_hour", "source_types": ["MSC"], "label": "MSC"},
              "side_b": {"table": "p.d.AGG_BILL", "window_expr": "window_hour", "source_types": ["BILL"], "label": "Billing"},
              "dimensions": [{"name": "MSC", "a": "MSC", "b": "MSC"}, {"name": "ROUTE", "a": "ROUTE", "b": "ROUTE"}, {"name": "SERVICE", "a": "SERVICE", "b": "SERVICE"}],
              "measures": [{"name": "calls", "a": "SUM(calls)", "b": "SUM(calls)", "priority": 1, "label": "Calls"},
                           {"name": "minutes", "a": "SUM(minutes)", "b": "SUM(minutes)", "priority": 2, "label": "Minutes"},
                           {"name": "charge", "a": "SUM(charge)", "b": "SUM(charge)", "priority": 3, "label": "Charge"}],
              "dashboard": {"title": "MSC to billing", "chart": {"type": "line", "measures": ["calls", "minutes"]},
                            "default_range": {"days": 2},
                            "table": {"dimensions": ["SERVICE", "MSC"], "measures": ["calls", "minutes"], "show": ["a", "b", "diff_pct"], "page_size": 5,
                                      "sort": {"by": "diff_pct:calls", "dir": "desc"}},
                            "labels": {"dimensions": {"MSC": "Switch"}, "measures": {"minutes": "Talk minutes"}},
                            "alarms_link": {"label": "Open alarms"},
                            "alarms": {"drilldown": ["window", "SERVICE", "MSC", "ROUTE"], "page_size": 5, "sort": {"by": "priority", "dir": "asc"},
                                       "labels": {"title": "MSC to billing: alarms", "dimensions": {"SERVICE": "Service line"}}}}}


def demo_defs_all() -> dict:
    out = demo_detail.demo_defs()
    d2 = rl.validate_definition(DEMO_RAW_2)
    out[d2["recon_id"]] = d2
    return out


def _rand(*parts) -> float:
    return (zlib.crc32("|".join(map(str, parts)).encode()) % 10000) / 10000.0


class ReconDemoRunner:
    """Answers the aggregate-table queries of recon_dash (spec kind `agg_view`) from fabricated hourly aggregate rows of BOTH sides. `gaps` = {recon_id: "a" | "b"} makes
    that side's table empty (to exercise the one-sided message). It is NOT a SQL interpreter: it cannot prove the SQL is right."""

    def __init__(self, defs, now=None, hours=24 * 45):
        self.defs, self.hours, self._cache = defs, hours, {}
        self.now = (now or datetime.now(timezone.utc)).replace(minute=0, second=0, microsecond=0)
        self.calls, self.fail, self.gaps = [], None, {}

    def _rows(self, d):
        """Aggregate rows of one reconciliation: every hour of the last `hours`, 2 values per dimension, every measure, side A and side B."""
        if d["recon_id"] in self._cache:
            return self._cache[d["recon_id"]]
        combos = [{}]
        for x in d["dimensions"]:
            combos = [{**c, x["name"]: f"{x['name'].lower()}{i}"} for c in combos for i in (1, 2)]
        out = []
        for h in range(self.hours):
            ts = self.now - timedelta(hours=h)
            for c in combos:
                for m in d["measures"]:
                    a = 100 + 400 * _rand(d["recon_id"], ts, sorted(c.items()), m["name"], "a")
                    r = _rand(d["recon_id"], ts, sorted(c.items()), m["name"], "b")
                    b = a if r < .6 else a * (0.85 + .3 * r)
                    out.append({"window_start": ts, "dims": c, "measure": m["name"], "a": round(a, 2), "b": round(b, 2)})
        self._cache[d["recon_id"]] = out
        return out

    def run(self, q):
        self.calls.append(q)
        if self.fail:
            raise self.fail
        spec = getattr(q, "spec", None)
        if not spec or spec.get("kind") != "agg_view":
            raise QueryError("The demo runner only answers aggregate dashboard queries.")
        d = self.defs[spec["recon_id"]]
        rows = [r for r in self._rows(d) if spec["from_ts"] <= r["window_start"] < spec["to_ts"] and r["measure"] in spec["measures"]
                and all(r["dims"].get(n) == v for n, v in spec["path"])]
        grp = {}
        for r in rows:
            k = rl.floor_window(r["window_start"], spec["bucket"]).isoformat() if not spec["group"] else r["dims"][spec["group"]]
            e = grp.setdefault(k, {"a_rows": 0, "b_rows": 0, **{f"{p}_{m}": 0.0 for m in spec["measures"] for p in "ab"}, "_n": set()})
            for side in "ab":
                if self.gaps.get(d["recon_id"]) == side:
                    continue
                e[f"{side}_rows"] += 1 if (r["window_start"], tuple(sorted(r["dims"].items())), side) not in e["_n"] else 0
                e["_n"].add((r["window_start"], tuple(sorted(r["dims"].items())), side))
                e[f"{side}_{r['measure']}"] += r[side]
        out = []
        for k, e in grp.items():
            row = {"k": k, "a_rows": e["a_rows"] or None, "b_rows": e["b_rows"] or None}
            for m in spec["measures"]:
                row[f"a_{m}"] = round(e[f"a_{m}"], 2) if e["a_rows"] else None
                row[f"b_{m}"] = round(e[f"b_{m}"], 2) if e["b_rows"] else None
            out.append(row)
        if spec["group"]:
            om = spec["order_measure"]
            out.sort(key=lambda r: (-max(abs(r[f"a_{om}"] or 0), abs(r[f"b_{om}"] or 0)), r["k"]))
        else:
            out.sort(key=lambda r: r["k"])
        return Result(out[:spec["limit"]])
