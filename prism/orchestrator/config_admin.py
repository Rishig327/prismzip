"""
config_admin.py - read and change the configuration tables. Every change is a NEW version row (who, when, why),
so history and rollback are free. Works the same from the VM, Cloud Shell or a Cloud Run job.

    python orchestrator/config_admin.py seed --by NAME                       # first time: copy the values now in config.py (never overwrites)
    python orchestrator/config_admin.py show [SOURCE] [--effective]            # current values (--effective: what a run really uses)
    python orchestrator/config_admin.py set SOURCE key=value [key=value ...] --by NAME [--note TEXT] [--dry-run]
    python orchestrator/config_admin.py set-global key=value ...  --by NAME
    python orchestrator/config_admin.py history SOURCE [--limit 10]
    python orchestrator/config_admin.py rollback SOURCE --as-of 2026-10-10T08:00:00Z --by NAME
    python orchestrator/config_admin.py enable SOURCE --by NAME   |   disable SOURCE --by NAME     # pause a source, scheduler untouched
    python orchestrator/config_admin.py lookup-show [NAME] [--all]             # current lookup definitions (--all: include disabled)
    python orchestrator/config_admin.py lookup-set NAME key=value ... --by NAME [--new] [--note TEXT] [--dry-run]
    python orchestrator/config_admin.py lookup-history NAME [--limit 10]
    python orchestrator/config_admin.py recon-put RECON_ID definition.json --by NAME [--disabled]
    python orchestrator/config_admin.py recon-show [RECON_ID]
    python orchestrator/config_admin.py agg-put SOURCE definition.json --by NAME [--note TEXT]   (hourly aggregate VP_T_AGG_<SOURCE>)
    python orchestrator/config_admin.py agg-show [SOURCE]
    python orchestrator/config_admin.py agg-ddl SOURCE        (prints CREATE TABLE for the aggregate and readiness tables)
    python orchestrator/config_admin.py agg-check SOURCE      (dry-run: expressions valid? tables and columns present?)

Examples
    python orchestrator/config_admin.py lookup-set lk_VFUK_R_UC_MVNO_IMSI match_type=prefix value_fields=MVNO --by rishi
    python orchestrator/config_admin.py lookup-set lk_VFUK_R_UC_APN_LIST key_fields=APN,TYPE,NETWORK --by rishi     # lists are comma separated
    python orchestrator/config_admin.py lookup-set lk_NEW table_name=T key_fields=K value_fields=V match_type=exact --new --by rishi
    python orchestrator/config_admin.py lookup-set lk_VFUK_C_UC_PORTED enabled=false --by rishi                       # retire a lookup
    python orchestrator/config_admin.py set PGW conflict_policy=supersede lookup_window_days=45 --by rishi --note "corrections expected"
    python orchestrator/config_admin.py set PGW df_max_workers=20 --by rishi
    python orchestrator/config_admin.py set PGW ignore_suffixes=none --by rishi      # explicit: no suffixes ignored (columns cannot be blank)
"""
import argparse
import dataclasses
import json
import sys
from datetime import datetime, timezone

import os

# Local run from the project folder: prism_settings.py lives in ../common (in the image it sits beside this file).
_COMMON = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common")
if os.path.isdir(_COMMON) and _COMMON not in sys.path:
    sys.path.append(_COMMON)

import config_store as cs
from config import CTL_DATASET, KMS_KEY, LOCATION, LOOKUP_SEEDS, PROJECT, SOURCES, BATCH_FILES, LEASE_MIN, MAX_ATTEMPTS, MAX_JOB_WAIT_MIN


def store() -> cs.ConfigStore:
    return cs.ConfigStore(cs.BqHelper(PROJECT, LOCATION, KMS_KEY), PROJECT, CTL_DATASET)


def code_defaults() -> dict:
    return {"MAX_ATTEMPTS": MAX_ATTEMPTS, "BATCH_FILES": BATCH_FILES, "LEASE_MIN": LEASE_MIN, "MAX_JOB_WAIT_MIN": MAX_JOB_WAIT_MIN}


def parse_changes(pairs, spec) -> dict:
    out = {}
    for p in pairs:
        if "=" not in p:
            raise cs.ConfigError(f"{p!r}: use key=value")
        k, v = p.split("=", 1)
        out[k.strip()] = cs.coerce(k.strip(), v, spec)
    return out


def show_row(row: dict):
    for k, v in row.items():
        if not k.startswith("_"):
            print(f"  {k:26} {v!r}")


def agg_admin(st, source: str, check: bool):
    """agg-ddl: print the CREATE TABLE statements. agg-check: dry-run the aggregation SQL on the detail table and compare the tables' columns."""
    import agg_logic as al
    cur = st.latest_agg(source)
    if not cur:
        raise cs.ConfigError(f"{source} has no aggregation definition. Store one with agg-put first.")
    d = cur["definition"]
    row = st.latest_source(source)
    if not row:
        raise cs.ConfigError(f"source {source} is not configured")
    agg_t, ready_t = al.table_names(row["detail_table"], source)
    if not check:
        print(al.readiness_ddl(ready_t, KMS_KEY), "\n")
        print(al.agg_ddl(agg_t, d, KMS_KEY))
        return
    from google.cloud import bigquery
    bq = st.bq.client
    cfg = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
    bq.query(al.check_sql(row["detail_table"], d), job_config=cfg)                      # raises with BigQuery's message if an expression or column is wrong
    print(f"OK  the aggregation SQL is valid against {row['detail_table']}")
    problems = 0
    for name in (agg_t, ready_t):
        try:
            have = [f.name for f in bq.get_table(name).schema]
        except Exception as e:
            print(f"MISSING  {name}: {type(e).__name__}. Create it with agg-ddl.")
            problems += 1
            continue
        print(f"OK  {name} exists")
        if name == agg_t:
            miss = al.missing_columns(d, have)
            if miss:
                problems += 1
                print("MISSING COLUMNS in", name, ":", ", ".join(miss), "\nRun:\n  " + "\n  ".join(al.alter_hints(name, d, miss)))
    if problems:
        raise cs.ConfigError(f"{problems} problem(s) above")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="PRISM configuration tables")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("seed"); s.add_argument("--by", required=True)
    s = sub.add_parser("show"); s.add_argument("source", nargs="?")
    s.add_argument("--effective", action="store_true", help="also print the values a run would actually use (NULL columns resolved)")
    s = sub.add_parser("set"); s.add_argument("source"); s.add_argument("pairs", nargs="+")
    s.add_argument("--by", required=True); s.add_argument("--note"); s.add_argument("--dry-run", action="store_true")
    s = sub.add_parser("set-global"); s.add_argument("pairs", nargs="+")
    s.add_argument("--by", required=True); s.add_argument("--note"); s.add_argument("--dry-run", action="store_true")
    s = sub.add_parser("history"); s.add_argument("source"); s.add_argument("--limit", type=int, default=10)
    s = sub.add_parser("rollback"); s.add_argument("source"); s.add_argument("--as-of", required=True); s.add_argument("--by", required=True)
    for name in ("enable", "disable"):
        s = sub.add_parser(name); s.add_argument("source"); s.add_argument("--by", required=True)
    s = sub.add_parser("lookup-show"); s.add_argument("name", nargs="?"); s.add_argument("--all", action="store_true")
    s = sub.add_parser("lookup-set"); s.add_argument("name"); s.add_argument("pairs", nargs="+")
    s.add_argument("--by", required=True); s.add_argument("--note"); s.add_argument("--dry-run", action="store_true")
    s.add_argument("--new", action="store_true", help="allow a lookup name that does not exist yet")
    s = sub.add_parser("lookup-history"); s.add_argument("name"); s.add_argument("--limit", type=int, default=10)
    s = sub.add_parser("recon-put"); s.add_argument("recon_id"); s.add_argument("file")
    s.add_argument("--by", required=True); s.add_argument("--note"); s.add_argument("--disabled", action="store_true")
    s = sub.add_parser("recon-show"); s.add_argument("recon_id", nargs="?")
    s = sub.add_parser("agg-put"); s.add_argument("source"); s.add_argument("file"); s.add_argument("--by", required=True); s.add_argument("--note")
    s = sub.add_parser("agg-show"); s.add_argument("source", nargs="?")
    s = sub.add_parser("agg-ddl"); s.add_argument("source")
    s = sub.add_parser("agg-check"); s.add_argument("source")
    a = ap.parse_args(argv)

    st = store()
    try:
        if a.cmd == "seed":
            done = st.seed(SOURCES, code_defaults(), a.by) + [f"lookup {n}" for n in st.seed_lookups(LOOKUP_SEEDS, a.by)]
            print("written:", done or "nothing (configuration already exists)")
        elif a.cmd == "show":
            g = st.latest_global()
            print("GLOBAL (changed %s by %s)" % (g and g["changed_at"], g and g["changed_by"])); show_row(g or {})
            for name in ([a.source] if a.source else st.sources()):
                r = st.latest_source(name)
                print(f"\nSOURCE {name} (changed {r and r['changed_at']} by {r and r['changed_by']})"); show_row(r or {})
                if a.effective and r:
                    res = st.resolve(name, KMS_KEY)
                    print(f"  --- effective (what a run uses; enabled={res.enabled}, version {res.version}) ---")
                    print(json.dumps({k: v for k, v in dataclasses.asdict(res.settings).items()}, indent=2, default=str))
        elif a.cmd in ("set", "set-global"):
            spec = cs.SOURCE_SPEC if a.cmd == "set" else cs.GLOBAL_SPEC
            changes = parse_changes(a.pairs, spec)
            if a.dry_run:                                   # validate against the current version, write nothing
                cur = st.latest_source(a.source) if a.cmd == "set" else st.latest_global()
                new = {k: v for k, v in (cur or {}).items() if k in spec}; new.update(changes)
                cs.validate_row(new, spec, "configuration after the change")
                d = cs.diff(cur, new)
            else:
                d = st.set_source(a.source, changes, a.by, a.note) if a.cmd == "set" else st.set_global(changes, a.by, a.note)
            for k, old, new in d:
                print(f"  {k}: {old!r} -> {new!r}")
            print(("dry run, nothing written" if a.dry_run else "new version written; used from the next run") if d else "no change")
        elif a.cmd == "history":
            for r in st.history(cs.T_SOURCE, "source_type", a.source, a.limit):
                print(f"{r['changed_at']}  {r['changed_by']:12} changed: {', '.join(r['_changed']) or '-':50} {r.get('note') or ''}")
        elif a.cmd == "rollback":
            as_of = datetime.fromisoformat(a.as_of.replace("Z", "+00:00"))
            old = st.rollback_source(a.source, as_of, a.by)
            print(f"restored the version of {old['changed_at']} as the newest version")
        elif a.cmd in ("enable", "disable"):
            st.set_source(a.source, {"enabled": a.cmd == "enable"}, a.by, a.cmd)
            print(f"{a.source} {a.cmd}d; takes effect on the next run")
        elif a.cmd == "lookup-show":
            cur = st.latest_lookups()
            if a.name and a.name not in cur:
                raise cs.ConfigError(f"lookup {a.name!r} does not exist; known: {sorted(cur)}")
            for n in ([a.name] if a.name else sorted(cur)):
                r = cur[n]
                if not (a.all or a.name or r["enabled"]):
                    continue
                print(f"{n:34} {'on ' if r['enabled'] else 'OFF'} {r['match_type']:8} table={r['table_name']} "
                      f"key={','.join(r['key_fields'])} value={','.join(r['value_fields'])}  (changed {r['changed_at']} by {r['changed_by']})")
        elif a.cmd == "lookup-set":
            changes = {}
            for p_ in a.pairs:
                if "=" not in p_:
                    raise cs.ConfigError(f"{p_!r}: use key=value")
                k, v = p_.split("=", 1)
                changes[k.strip()] = cs.coerce_lookup(k.strip(), v)
            d = st.set_lookup(a.name, changes, a.by, a.note, create=a.new, dry_run=a.dry_run)
            for k, old, new in d:
                print(f"  {k}: {old!r} -> {new!r}")
            print(("dry run, nothing written" if a.dry_run else "new version written; workers use it from the next run") if d else "no change")
        elif a.cmd == "lookup-history":
            for r in st.lookup_history(a.name, a.limit):
                print(f"{r['changed_at']}  {str(r['changed_by']):12} changed: {', '.join(r['_changed']) or '-':50} {r.get('note') or ''}")
        elif a.cmd == "recon-put":
            st.put_recon(a.recon_id, open(a.file, encoding="utf-8").read(), a.by, a.note, not a.disabled)
            print("recon definition stored (validated)")
        elif a.cmd == "recon-show":
            defs = st.latest_recons()
            for rid in ([a.recon_id] if a.recon_id else sorted(defs)):
                print(rid, "enabled" if defs[rid].get("enabled", True) else "DISABLED")
                if a.recon_id:
                    print(json.dumps(defs[rid], indent=2))
        elif a.cmd == "agg-put":
            st.put_agg(a.source, open(a.file, encoding="utf-8").read(), a.by, a.note)
            print("aggregation definition stored (validated). Next: agg-ddl, agg-check. The next run of", a.source, "uses it.")
        elif a.cmd == "agg-show":
            for src in ([a.source] if a.source else st.sources()):
                cur = st.latest_agg(src)
                print(f"{src}: " + (f"aggregated since {cur['active_from']}, version of {cur['changed_at']}" if cur else "not aggregated"))
                if a.source and cur:
                    print(json.dumps(cur["definition"], indent=2))
        elif a.cmd in ("agg-ddl", "agg-check"):
            agg_admin(st, a.source, check=a.cmd == "agg-check")
    except cs.ConfigError as e:
        print("ERROR:", e, file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
