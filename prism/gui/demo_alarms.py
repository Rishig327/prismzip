"""
demo_alarms.py - alarm data for the Alarm Dashboard in demo mode and in the GUI tests. No Google access.

  seed_alarms(store, defs)   adds deterministic alarms (all states including DIRTY) and their items for EVERY reconciliation of `defs` to a demo_detail.MemDetailStore,
                             generated from the definition's own dimension and measure names (never from fixed PGW / NCC lists). Alarm ids follow the real format.
  AlarmDemoRunner(store)     answers alarm_dash.AlarmQuery objects from those rows. It reads the query's structured `spec` (what the SQL asks for: scope, filters, path, sort, page)
                             and computes the answer in Python, so the page is exercised end to end. It is NOT a SQL interpreter: it cannot prove the SQL is right.
  CombinedRunner             one runner for Dashboard Studio (catalog queries), the Reconciliation Dashboard and the Alarm Dashboard (dispatch on the query's spec kind).
"""
import json
import zlib
from datetime import datetime, timedelta, timezone

import recon_logic as rl
from dash_exec import QueryError, Result

ACTIVE = ("PENDING", "OPEN", "ACKNOWLEDGED")
NULL_TEXT = "(null)"
STATE_MIX = (("OPEN", .38), ("PENDING", .20), ("ACKNOWLEDGED", .12), ("SUPPRESSED", .05), ("RESOLVED", .10), ("DIRTY", .15))


def _rand(*parts) -> float:
    return (zlib.crc32("|".join(map(str, parts)).encode()) % 10000) / 10000.0


def _pick(r, table):
    acc = 0.0
    for name, w in table:
        acc += w
        if r < acc:
            return name
    return table[-1][0]


def seed_alarms(store, defs: dict, now=None, hours: int = 48, density: float = .30) -> int:
    """Returns the number of alarms added. `store.items` (a list) receives the alarm items of the same alarms."""
    now = (now or datetime.now(timezone.utc)).replace(minute=0, second=0, microsecond=0)
    if not hasattr(store, "items"):
        store.items = []
    added = 0
    for rid, d in sorted(defs.items()):
        combos = [{}]
        for x in d["dimensions"]:
            combos = [{**c, x["name"]: f"{x['name'].lower()}{i}"} for c in combos for i in (1, 2)]
        meas = sorted(d["measures"], key=lambda m: m["priority"])
        for h in range(1, hours):
            ts = now - timedelta(hours=h)
            for c in combos:
                if _rand(rid, ts, sorted(c.items()), "alarm") >= density:
                    continue
                key = json.dumps(c, separators=(",", ":"))
                state = _pick(_rand(rid, ts, key, "state"), STATE_MIX)
                drv = meas[int(_rand(rid, ts, key, "drv") * len(meas))]
                atype = _pick(_rand(rid, ts, key, "type"), (("MISMATCH", .7), ("MISSING_IN_A", .15), ("MISSING_IN_B", .15)))
                aid = f"ALM-{rid}-{ts:%Y%m%d%H}-{zlib.crc32((rid + key + str(ts)).encode()):08x}"
                store.alarms[aid] = {"alarm_id": aid, "recon_id": rid, "window_start": ts, "state": state, "severity": ("HIGH", "MEDIUM", "LOW")[int(_rand(rid, ts, key, "sev") * 3)],
                                     "alarm_type": atype, "alarm_name": f"{drv['label']} {'Mismatch' if atype == 'MISMATCH' else 'Missing in ' + (d['side_a'] if atype == 'MISSING_IN_A' else d['side_b'])['label']}",
                                     "priority": drv["priority"], "driving_measure": drv["name"], "dim_key": key, "dim_key_hash": rl.dim_key_hash(key), "dim_values": key,
                                     "breach_runs": 1, "first_raised_at": ts + timedelta(hours=1, minutes=int(_rand(rid, ts, key, "min") * 50)), "last_seen_at": now}
                for m in meas:
                    a = 100 + 400 * _rand(rid, ts, key, m["name"], "a")
                    breached = m["name"] == drv["name"] or _rand(rid, ts, key, m["name"], "b") < .25
                    b = a * (1 + (.08 + .2 * _rand(rid, ts, key, m["name"], "d") if breached else .001))
                    store.items.append({"alarm_id": aid, "recon_id": rid, "window_start": ts, "measure": m["name"], "measure_label": m["label"], "priority": m["priority"],
                                        "a_value": round(a, 2), "b_value": round(b, 2), "diff": round(b - a, 2), "diff_pct": round(abs(b - a) / max(a, b) * 100, 4),
                                        "deviation_abs": round(abs(b - a), 2), "deviation_pct": round(abs(b - a) / max(a, b) * 100, 4),
                                        "item_status": "BREACHED" if breached else "OK"})
                added += 1
    return added


def _dim(alarm, name):
    try:
        v = json.loads(alarm.get("dim_key") or "").get(name)
    except (TypeError, ValueError, AttributeError):
        return NULL_TEXT
    return NULL_TEXT if v is None else str(v)


def _iso(v):
    return v.isoformat() if isinstance(v, datetime) else v


class AlarmDemoRunner:
    def __init__(self, store):
        self.store = store
        self.calls, self.fail, self.fail_kinds = [], None, set()

    def _scope(self, spec):
        out = []
        for a in self.store.alarms.values():
            if a["recon_id"] != spec["recon_id"] or not (spec["from_ts"] <= a["window_start"] < spec["to_ts"]) or a["state"] not in spec["states"]:
                continue
            if spec.get("atype") and a.get("alarm_type") != spec["atype"]:
                continue
            if spec.get("priority") is not None and a.get("priority") != spec["priority"]:
                continue
            if spec.get("measure") and a.get("driving_measure") != spec["measure"]:
                continue
            if spec.get("q") and spec["q"] not in a["alarm_id"]:
                continue
            if any(_dim(a, n) != v for n, v in spec.get("path", [])):
                continue
            out.append(a)
        return out

    def run(self, q):
        self.calls.append(q)
        spec = getattr(q, "spec", None)
        if not spec or not str(spec.get("kind", "")).startswith("alarm"):
            raise QueryError("The alarm demo runner only answers alarm dashboard queries.")
        if self.fail or spec["kind"] in self.fail_kinds:
            raise self.fail or QueryError("The query took longer than 25 seconds and was stopped. Choose a shorter date range or add a filter.")
        if "DIRTY" in spec["states"]:
            raise AssertionError("a DIRTY alarm reached the query")                     # the demo runner doubles as a tripwire for the exclusion rule
        rows, kind = self._scope(spec), spec["kind"]
        if kind == "alarm_exists":
            return Result([{"n": len(rows)}])
        if kind == "alarm_counts":                                                          # active alarms per bar of the Reconciliation Dashboard
            g = {}
            for a in rows:
                k = rl.floor_window(a["window_start"], spec["bucket"]).isoformat() if not spec["group"] else _dim(a, spec["group"])
                g[k] = g.get(k, 0) + 1
            return Result([{"k": k, "n": n} for k, n in sorted(g.items())])
        if kind == "alarm_summary":
            g = {}
            for a in rows:
                k = (a["state"], a.get("alarm_type") or "(none)", a.get("priority"))
                g[k] = g.get(k, 0) + 1
            return Result([{"state": k[0], "atype": k[1], "priority": k[2], "n": n} for k, n in g.items()])
        if kind == "alarm_time":
            g = {}
            for a in rows:
                e = g.setdefault(a["window_start"], [0, 0]); e[0] += 1; e[1] += a["state"] in ACTIVE
            return Result([{"window_start": k.isoformat(), "n": v[0], "active_n": v[1]} for k, v in sorted(g.items())])
        if kind == "alarm_group":
            g = {}
            for a in rows:
                k = a["window_start"] if spec["field"] == "window" else _dim(a, spec["field"])
                e = g.setdefault(k, [0, 0, None])
                e[0] += 1; e[1] += a["state"] in ACTIVE
                if a.get("priority") is not None:
                    e[2] = a["priority"] if e[2] is None else min(e[2], a["priority"])
            if spec["field"] == "window":
                order = sorted(g.items(), key=lambda kv: kv[0], reverse=True)
                order.sort(key=lambda kv: -kv[1][0])
            else:
                order = sorted(g.items(), key=lambda kv: kv[0])
                order.sort(key=lambda kv: -kv[1][0])
            return Result([{"v": _iso(k), "n": v[0], "active_n": v[1], "top_priority": v[2]} for k, v in order[:spec["limit"]]])
        if kind == "alarm_measures":
            ids = {a["alarm_id"] for a in rows}
            g = {}
            for i in getattr(self.store, "items", []):
                if i["recon_id"] == spec["recon_id"] and spec["from_ts"] <= i["window_start"] < spec["to_ts"] and i["alarm_id"] in ids:
                    g.setdefault(i["measure"], []).append(i)
            out = []
            for name, its in g.items():
                br = [i for i in its if i["item_status"] == "BREACHED"]
                out.append({"measure_name": name, "measure_label": its[0]["measure_label"], "measure_priority": its[0]["priority"], "breached_n": len(br),
                            "ok_n": len(its) - len(br), "max_dev_pct": max((i["deviation_pct"] for i in br), default=None),
                            "avg_dev_pct": (sum(i["deviation_pct"] for i in br) / len(br)) if br else None, "abs_diff_sum": sum(abs(i["diff"]) for i in br) if br else None})
            return Result(sorted(out, key=lambda r: (r["measure_priority"], r["measure_name"])))
        if kind == "alarm_table":
            rows = sorted(rows, key=lambda a: a["alarm_id"])
            rows.sort(key=lambda a: a["window_start"], reverse=True)
            sev = {"HIGH": 3, "MEDIUM": 2, "LOW": 1}
            keyf = {"created": lambda a: a.get("first_raised_at"), "window": lambda a: a["window_start"], "priority": lambda a: a.get("priority"), "state": lambda a: a["state"],
                    "type": lambda a: a.get("alarm_type"), "name": lambda a: a.get("alarm_name"), "alarm_id": lambda a: a["alarm_id"], "severity": lambda a: sev.get(a.get("severity"))}[spec["sort"]]
            nn = [a for a in rows if keyf(a) is not None]
            nl = [a for a in rows if keyf(a) is None]
            nn.sort(key=keyf, reverse=spec["dir"] == "desc")
            rows = nn + nl
            total = len(rows)
            page = rows[spec["offset"]:spec["offset"] + spec["limit"]]
            return Result([{**{c: _iso(a.get(c)) for c in ("alarm_id", "recon_id", "alarm_name", "alarm_type", "priority", "severity", "driving_measure", "window_start", "dim_key",
                                                           "dim_values", "state", "first_raised_at")}, "total_rows": total} for a in page])
        raise QueryError("unknown alarm query")


class CombinedRunner:
    """Dashboard Studio queries -> `studio`; Reconciliation Dashboard queries -> `recon`; Alarm Dashboard queries -> `alarms` (dispatch on the structured spec)."""

    def __init__(self, studio, recon, alarms):
        self.studio, self.recon, self.alarms = studio, recon, alarms

    def run(self, q):
        spec = getattr(q, "spec", None)
        if spec is None:
            return self.studio.run(q)
        return (self.alarms if str(spec.get("kind", "")).startswith("alarm") else self.recon).run(q)
