"""
agg_logic.py - pure logic for the per-source hourly aggregate table (VP_T_AGG_<SOURCE>) that reconciliation reads. No BigQuery calls.

One row per (window_hour, dimension values): the table is as small as an aggregate can be. It holds no file_id / run_id; every load ADDS its numbers
into the matching row (MERGE), and a file that is deleted from detail (superseded, or reloaded after a retry) SUBTRACTS what it had contributed.
The commit transaction does it all in one step, so the aggregate can never disagree with detail:

    subtract the totals of every detail row that is about to be deleted      (superseded files, retried files)
    DELETE detail rows / INSERT detail from staging                           (existing commit)
    add the totals of the rows just inserted                                  (from staging: only this batch is read)
    one readiness row per touched hour and change (ADD / SUBTRACT)            (tells recon which windows changed)

The definition (per source, stored in prism_agg_definition):
    {"hour_expr": "SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H:%M:%S', STARTTIME)",     # TIMESTAMP of the event; evaluated on detail / staging columns
     "hour_fallback": "TIMESTAMP(EVT_DATE)",                                    # optional: used when hour_expr is NULL, so no record is lost
     "dimensions": [{"name": "call_type", "expr": "CALL_TYPE"}],               # any expression; NULL / empty becomes 'UNKNOWN'
     "measures":   [{"name": "data_volume", "expr": "MES_DATA_VOLUME"}]}       # a per-row number; stored as SUM(expr). records = COUNT(*) always
Measures are plain per-row numbers on purpose: only additive values can be added and subtracted per load. For a conditional count use
CASE WHEN ... THEN 1 ELSE 0 END.
"""
import json
import re
from typing import Dict, List, Optional, Tuple

IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
RESERVED = {"window_hour", "records"}
MAX_DIMS, MAX_MEASURES, CLUSTER_COLS = 12, 12, 4
DEFAULT_FALLBACK = "TIMESTAMP(EVT_DATE)"


def validate(d: dict) -> dict:
    """Returns the definition with defaults filled in, or raises ValueError listing ALL problems."""
    errs: List[str] = []

    def need(cond, msg):
        if not cond:
            errs.append(msg)

    need(str(d.get("hour_expr") or "").strip(), "hour_expr is required (an expression returning the event TIMESTAMP)")
    dims, ms = d.get("dimensions") or [], d.get("measures") or []
    need(dims, "at least one dimension is required")
    need(len(dims) <= MAX_DIMS, f"at most {MAX_DIMS} dimensions")
    need(len(ms) <= MAX_MEASURES, f"at most {MAX_MEASURES} measures")
    names = [x.get("name") for x in dims + ms]
    for x in dims + ms:
        n = str(x.get("name", ""))
        need(IDENT.match(n), f"name {n!r} must be letters, digits and underscore")
        need(n.lower() not in RESERVED, f"name {n!r} is reserved (window_hour and records are always present)")
        need(str(x.get("expr") or "").strip(), f"{n or '(unnamed)'} needs an 'expr'")
    need(len({str(n).lower() for n in names}) == len(names), "dimension and measure names must be unique")
    for x in ms:
        e = str(x.get("expr", "")).upper()
        need(not re.search(r"\b(SUM|COUNT|AVG|MIN|MAX|ANY_VALUE|ARRAY_AGG|STRING_AGG)\s*\(", e),
             f"measure {x.get('name')}: write a per-row value, not an aggregate (it is summed for you; use CASE WHEN .. THEN 1 ELSE 0 END to count)")
    if "<" in json.dumps(d):
        errs.append("definition still contains <PLACEHOLDER> values; replace them with real columns")
    if errs:
        raise ValueError("aggregation definition invalid:\n  - " + "\n  - ".join(errs))
    out = json.loads(json.dumps(d))
    out.setdefault("hour_fallback", DEFAULT_FALLBACK)
    return out


def table_names(detail_table: str, source_type: str) -> Tuple[str, str]:
    """(aggregate table, readiness table) next to the detail table: project.dataset.VP_T_AGG_<SOURCE> and project.dataset.VP_T_AGG_READINESS."""
    prefix = detail_table.rsplit(".", 1)[0]
    return f"{prefix}.VP_T_AGG_{source_type}", f"{prefix}.VP_T_AGG_READINESS"


def columns(d: dict) -> List[str]:
    return ["window_hour"] + [x["name"] for x in d["dimensions"]] + ["records"] + [x["name"] for x in d["measures"]]


def _hour(d: dict) -> str:
    fb = d.get("hour_fallback") or DEFAULT_FALLBACK
    return f"TIMESTAMP_TRUNC(COALESCE(({d['hour_expr']}), ({fb})), HOUR)"


def _dim(x: dict) -> str:
    return f"IFNULL(NULLIF(TRIM(CAST(({x['expr']}) AS STRING)), ''), 'UNKNOWN')"


def _select(d: dict) -> str:
    dims = ", ".join(f"{_dim(x)} AS {x['name']}" for x in d["dimensions"])
    ms = "".join(f", SUM(CAST(IFNULL(({m['expr']}), 0) AS FLOAT64)) AS {m['name']}" for m in d["measures"])
    return f"{_hour(d)} AS window_hour, {dims}, COUNT(*) AS records{ms}"


def _group(d: dict) -> str:
    """Positional (GROUP BY 1, 2, ...): the first columns of the SELECT are window_hour and the dimensions. By name it could be ambiguous when a
    dimension has the same name as a detail column (EVENT_TYPE AS EVENT_TYPE), and grouping by the raw column would give several rows per key."""
    return "GROUP BY " + ", ".join(str(i) for i in range(1, len(d["dimensions"]) + 2))


def _on(d: dict) -> str:
    return "T.window_hour = S.window_hour" + "".join(f" AND T.{x['name']} = S.{x['name']}" for x in d["dimensions"])


def _insert(d: dict) -> str:
    cols = columns(d)
    return f"INSERT ({', '.join(cols)}) VALUES ({', '.join('S.' + c for c in cols)})"


def agg_ddl(table: str, d: dict, kms_key: Optional[str] = None) -> str:
    """CREATE TABLE for the aggregate: partitioned by day, clustered by the first dimensions. dimensions/measures are nullable (a column added
    later cannot be NOT NULL, and old rows simply have NULL there: history is not rebuilt)."""
    cols = ["  window_hour TIMESTAMP NOT NULL"] + [f"  {x['name']} STRING" for x in d["dimensions"]] + ["  records INT64 NOT NULL"] + \
           [f"  {m['name']} FLOAT64" for m in d["measures"]]
    cluster = ", ".join(x["name"] for x in d["dimensions"][:CLUSTER_COLS])
    opts = f"\nOPTIONS (kms_key_name = '{kms_key}')" if kms_key else ""
    return (f"CREATE TABLE IF NOT EXISTS `{table}` (\n" + ",\n".join(cols) + f"\n)\nPARTITION BY DATE(window_hour)\nCLUSTER BY {cluster}{opts};")


def readiness_ddl(table: str, kms_key: Optional[str] = None) -> str:
    opts = f", kms_key_name = '{kms_key}'" if kms_key else ""
    return (f"CREATE TABLE IF NOT EXISTS `{table}` (\n  source_type STRING NOT NULL,\n  window_hour TIMESTAMP NOT NULL,\n"
            "  change_type STRING NOT NULL,        -- ADD (a load) | SUBTRACT (a superseded / reloaded file)\n  run_id STRING,\n  changed_at TIMESTAMP NOT NULL\n)\n"
            f"PARTITION BY DATE(window_hour)\nCLUSTER BY source_type\nOPTIONS (partition_expiration_days = 400{opts});")


def missing_columns(d: dict, existing) -> List[str]:
    have = {c.lower() for c in existing}
    return [c for c in columns(d) if c.lower() not in have]


def alter_hints(table: str, d: dict, missing: List[str]) -> List[str]:
    kind = {x["name"]: "STRING" for x in d["dimensions"]}
    kind.update({m["name"]: "FLOAT64" for m in d["measures"]})
    return [f"ALTER TABLE `{table}` ADD COLUMN IF NOT EXISTS {c} {kind.get(c, 'INT64')};" for c in missing]


# ------------------------------------------------------------------ the statements of the commit transaction
STAGING_JOIN = "JOIN UNNEST(@pairs) p ON s.file_id = p.file_id AND s.attempt_no = p.attempt_no"


def subtract_sql(agg: str, detail: str, d: dict) -> str:
    """BEFORE the detail rows of @gone (file ids) are deleted: take their totals out of the aggregate. Only rows loaded after aggregation was
    switched on (@since) are subtracted, because older ones were never added. A row that reaches 0 is deleted. Params: @gone ARRAY<STRING>, @since."""
    sets = ", ".join(["T.records = T.records - S.records"] + [f"T.{m['name']} = IFNULL(T.{m['name']}, 0) - S.{m['name']}" for m in d["measures"]])
    return (f"MERGE `{agg}` T USING (\n  SELECT {_select(d)}\n  FROM `{detail}`\n  WHERE file_id IN UNNEST(@gone) AND loaded_at >= @since\n  {_group(d)}\n) S\n"
            f"ON {_on(d)}\nWHEN MATCHED AND T.records - S.records <= 0 THEN DELETE\nWHEN MATCHED THEN UPDATE SET {sets}")


def add_sql(agg: str, staging: str, d: dict) -> str:
    """AFTER detail was inserted: add the totals of the rows just inserted (read from staging: this batch only). Param: @pairs ARRAY<STRUCT<file_id, attempt_no>>."""
    sets = ", ".join(["T.records = T.records + S.records"] + [f"T.{m['name']} = IFNULL(T.{m['name']}, 0) + S.{m['name']}" for m in d["measures"]])
    return (f"MERGE `{agg}` T USING (\n  SELECT {_select(d)}\n  FROM `{staging}` s {STAGING_JOIN}\n  {_group(d)}\n) S\n"
            f"ON {_on(d)}\nWHEN MATCHED THEN UPDATE SET {sets}\nWHEN NOT MATCHED THEN {_insert(d)}")


def readiness_subtract_sql(readiness: str, detail: str, d: dict) -> str:
    return (f"INSERT INTO `{readiness}` (source_type, window_hour, change_type, run_id, changed_at)\n"
            f"SELECT @src, window_hour, 'SUBTRACT', @run, CURRENT_TIMESTAMP()\n"
            f"FROM (SELECT DISTINCT {_hour(d)} AS window_hour FROM `{detail}` WHERE file_id IN UNNEST(@gone) AND loaded_at >= @since)")


def readiness_add_sql(readiness: str, staging: str, d: dict) -> str:
    return (f"INSERT INTO `{readiness}` (source_type, window_hour, change_type, run_id, changed_at)\n"
            f"SELECT @src, window_hour, 'ADD', @run, CURRENT_TIMESTAMP()\n"
            f"FROM (SELECT DISTINCT {_hour(d)} AS window_hour FROM `{staging}` s {STAGING_JOIN})")


def check_sql(detail: str, d: dict) -> str:
    """For `agg-check`: the same SELECT the commit uses, over the detail table, dry-run only (validates every expression and column)."""
    return f"SELECT {_select(d)}\nFROM `{detail}`\nWHERE loaded_at >= TIMESTAMP '2000-01-01'\n{_group(d)}"
