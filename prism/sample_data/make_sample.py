#!/usr/bin/env python3
"""
make_sample.py - sample data for testing PRISM reconciliation (aggregate AND detail) without real files.

It creates ONE consistent set of events (data sessions) and writes every table from it, so the tables always agree:
    file_registry, file_processing_log, file_read_counts, file_reject_log      (VPDB_ADM)
    VP_T_EVENTS_DETAIL_PGW, VP_T_EVENTS_DETAIL_NCC                              (VPDB_DAT)
    VP_T_AGG_PGW, VP_T_AGG_NCC, VP_T_AGG_READINESS                              (VPDB_DAT)
The aggregate rows are computed from the detail rows with the same rules as your aggregation definitions
(docs/examples/agg_PGW.json, agg_NCC.json). Known differences are planted between PGW and NCC and written to expected_*.csv,
so you know what the recon must find.

Every sample row is tagged: file_id and run_id start with "SAMPLE-". cleanup.sql removes all of it.

Run:  python3 sample_data/make_sample.py [--start-date 2026-10-05] [--days 7] [--sessions 12000] [--seed 7] [--out sample_data/out]
Needs only Python 3.8+ (no packages). It reads the schemas / definitions from this repository.
"""
import argparse
import base64
import csv
import hashlib
import json
import os
import random
import re
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
for sub in ("sources/pgw", "sources/ncc", "orchestrator"):
    sys.path.insert(0, os.path.join(ROOT, sub))
import pgw_schema, ncc_schema            # noqa: E402
import agg_logic as al                   # noqa: E402

PROJECT, ADM, DAT = "vf-uk-raid-pre-prod", "VPDB_ADM", "VPDB_DAT"
BUCKET = "vf-uk-raid-pre-prod-working"
UTC = timezone.utc
PGW_SCHEMA, NCC_SCHEMA = dict(pgw_schema.DETAIL_SCHEMA), dict(ncc_schema.DETAIL_SCHEMA)

# The aggregation definitions this data is built for. If you change a definition, the expressions below must be updated, so the script stops.
EXPECT = {
    "PGW": {"CONTROL_POINT": "DIM_ENTITY", "START_DATE": "EVT_DATE", "NE": "NE_ID", "EVENT_TYPE": "EVENT_TYPE",
            "SUBSCRIBER_TYPE": "DIM_SUBSCRIBER_TYPE_ID", "ROAMING_TYPE": "CASE WHEN FILTER_CODE = 'FILTERED-ROAM' THEN '1' ELSE '0' END",
            "SERVICE_TYPE": "SERVICE_TYPE", "RATING_GROUP": "RATING_GROUP"},
    "NCC": {"CONTROL_POINT": "DIM_ENTITY", "START_DATE": "EVT_DATE", "NE": "DIM_NE_ID", "CALL_TYPE": "CALL_TYPE", "EVENT_TYPE": "EVENT_TYPE",
            "SUBSCRIBER_TYPE": "SUBS_TYPE", "ROAMING_TYPE": "CASE WHEN RDR_ROAMING_INDICATOR = 'HOME' THEN '0' ELSE '1' END",
            "SERVICE_TYPE": "DIM_SERVICE_TYPE_ID"},
}
EXPECT_MEASURES = {"PGW": {"cdr_count": "MES_CDR_COUNT", "data_volume": "MES_DATA_VOLUME", "charged": "MES_CHARGED_AMOUNT"},
                   "NCC": {"cdr_count": "MES_CDR_COUNT", "data_volume": "MES_DATA_VOLUME", "charged": "MES_CHARGED_AMOUNT", "duration": "RDR_DURATION"}}
EXPECT_HOUR = {"PGW": "SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H%M%S', STARTTIME)", "NCC": "SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H:%M:%S', STARTTIME)"}
NCC_FILTER = ("DATA_PARTIAL", "DATARECORDS")           # the NCC side of the recon only compares data records


def fmt_ts(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def hour_of(dt):
    return dt.replace(minute=0, second=0, microsecond=0)


def sha(s):
    return hashlib.sha256(s.encode()).hexdigest()


# ------------------------------------------------------------------------------------------------- definitions
def load_defs():
    defs = {}
    for src in ("PGW", "NCC"):
        path = os.path.join(ROOT, "docs", "examples", f"agg_{src}.json")
        d = al.validate(json.load(open(path, encoding="utf-8")))
        dims = {x["name"]: " ".join(x["expr"].split()) for x in d["dimensions"]}
        meas = {x["name"]: x["expr"].strip() for x in d["measures"]}
        if dims != EXPECT[src] or meas != EXPECT_MEASURES[src] or " ".join(d["hour_expr"].split()) != EXPECT_HOUR[src]:
            sys.exit(f"docs/examples/agg_{src}.json differs from the definition this generator was written for.\n"
                     f"  expected dimensions {EXPECT[src]}\n  found    {dims}\n  expected measures {EXPECT_MEASURES[src]}\n  found    {meas}\n"
                     "Update EXPECT in make_sample.py (and the dimension functions in agg_row_dims) to match.")
        defs[src] = d
    return defs


# ------------------------------------------------------------------------------------------------- the event universe
class Universe:
    def __init__(self, a):
        self.a = a
        self.rnd = random.Random(a.seed)
        self.start = datetime.strptime(a.start_date, "%Y-%m-%d").replace(tzinfo=UTC)
        self.hours = [self.start + timedelta(hours=i) for i in range(a.days * 24)]
        self.keys = set()
        self.sessions = []        # dicts
        self.planted = {}         # hour -> description

    def key(self):
        while True:
            k = str(self.rnd.randint(10 ** 9, 10 ** 10 - 1))
            if k not in self.keys:
                self.keys.add(k)
                return k

    def build(self):
        r = self.rnd
        # sessions per hour: daily curve x noise, scaled to the requested total
        w = []
        for h in self.hours:
            curve = 0.35 + 0.65 * (0.5 - 0.5 * __import__("math").cos((h.hour - 4) / 24 * 2 * 3.14159265))
            w.append(curve * r.uniform(0.85, 1.15))
        scale = self.a.sessions / sum(w)
        counts = [max(14, round(x * scale)) for x in w]
        for h, n in zip(self.hours, counts):
            for _ in range(n):
                self.sessions.append(self.new_session(h))
        by_hour = defaultdict(list)
        for s in self.sessions:
            by_hour[s["hour"]].append(s)
        # ---- planted cases (every hour used once)
        pool = [h for h in self.hours if len(by_hour[h]) >= 20 and 6 <= h.hour <= 22]
        r.shuffle(pool)
        take = lambda n: [pool.pop() for _ in range(n)]
        self.ncc_outage = take(3)          # NCC lost the whole hour
        self.pgw_outage = take(2)          # PGW lost the whole hour
        self.loss_hours = take(8)          # NCC lost 1-2 sessions (the first two have exactly 2)
        self.roam_hour = take(1)[0]        # NCC marks 4 roaming sessions as HOME
        self.late_hours = take(1)          # a hour that matches now and gets 2 extra PGW sessions in the late batch
        self.noise_hours = take(8)         # a few records missing on one side (small random differences)
        for h in self.ncc_outage:
            for s in by_hour[h]:
                s["role"] = "pgw_only"
            self.planted[h] = "NCC missing the whole hour"
        for h in self.pgw_outage:
            for s in by_hour[h]:
                s["role"] = "ncc_only"
            self.planted[h] = "PGW missing the whole hour"
        for i, h in enumerate(self.loss_hours):
            n = 2 if i < 2 else r.choice([1, 2])
            for s in r.sample([x for x in by_hour[h] if not x["roaming"]] or by_hour[h], n):
                s["role"] = "pgw_only"
            self.planted[h] = f"NCC missing {n} session(s)" + (" (completed by the late batch)" if i == 0 else " (half completed by the late batch)" if i == 1 else "")
        roamers = [s for s in by_hour[self.roam_hour] if s["roaming"]]
        while len(roamers) < 4:                       # make sure the hour has roamers
            s = by_hour[self.roam_hour][len(roamers)]
            s["roaming"] = True
            roamers.append(s)
        for s in roamers[:4]:
            s["ncc_roaming_as_home"] = True
        self.planted[self.roam_hour] = "NCC marks 4 roaming sessions as HOME (roaming and home counts differ both ways)"
        for h in self.late_hours:
            self.planted[h] = "matches now; the late batch adds 2 PGW-only sessions"
        # ---- small random differences, only in a few hours: 1-3 sessions missing on one side
        for i, h in enumerate(self.noise_hours):
            cand = [x for x in by_hour[h] if x["role"] == "core"]
            n = r.randint(1, 3)
            for x in r.sample(cand, n):
                x["role"] = "pgw_only" if i % 2 == 0 else "ncc_only"
            self.planted[h] = f"{n} session(s) missing in " + ("NCC" if i % 2 == 0 else "PGW") + " (small random difference)"
        # ---- value differences do not change the record count: they show up in data volume / charged amount and in the detail recon
        core = [x for x in self.sessions if x["role"] == "core"]
        r.shuffle(core)
        k = max(10, int(len(core) * 0.02))
        for x in core[:k]:
            x["vol_diff"] = r.choice([-1, 1]) * r.uniform(0.05, 0.30)
        for x in core[k:k + max(5, int(len(core) * 0.01))]:
            x["chg_diff"] = r.choice([-1, 1]) * r.uniform(0.10, 0.50)
        # ---- NCC sms / voice (not in PGW at all)
        for h in self.hours:
            for _ in range(max(2, round(len(by_hour[h]) * 0.22))):
                self.sessions.append(self.new_session(h, role="ncc_other", call=r.choice(["SMS", "SMS", "VOICE"])))
        self.sessions.sort(key=lambda s: s["start"])

    def new_session(self, hour, role="core", call=None):
        r = self.rnd
        start = hour + timedelta(seconds=r.randint(0, 3599))
        roaming = r.random() < (0.10 if call else 0.12)
        up = int(r.lognormvariate(11.0, 1.2))
        down = int(r.lognormvariate(12.5, 1.3))
        vol = up + down
        return {"key": self.key(), "msisdn": "4477" + "".join(r.choice("0123456789") for _ in range(8)), "hour": hour, "start": start,
                "roaming": roaming, "up": up, "down": down, "vol": vol, "charged": round(vol / 1024 * 0.1, 5), "dur": float(r.randint(5, 3600)),
                "sub": r.choices([1, 2], [0.6, 0.4])[0], "event": r.choices(["EUTRAN", "UTRAN", "GERAN", "WLAN", "HSPA-E", "_N"], [70, 15, 5, 4, 5, 1])[0],
                "rating": r.choices(["1000", "1001", "2000", "3000"], [50, 25, 15, 10])[0], "role": role,
                "ncc_call": call or r.choices(["DATARECORDS", "DATA_PARTIAL"], [85, 15])[0], "service": None, "late": False}


SERVICE_PGW = {False: [("VFUK_MOBILE_BROWSING_FREE|", 60), ("NON_MOBILE_BROWSING|", 25), ("INFO-BB-UK-PRE|", 10), ("_UN", 5)],
               True: [("ROAMERS_MOBILE_BROWSING_FREE|", 80), ("INFO-BB-ROAMER-PRE|", 20)]}
SERVICE_ID = {"VFUK_MOBILE_BROWSING_FREE|": 101, "NON_MOBILE_BROWSING|": 102, "INFO-BB-UK-PRE|": 103, "_UN": 100,
              "ROAMERS_MOBILE_BROWSING_FREE|": 104, "INFO-BB-ROAMER-PRE|": 105}


def finish_sessions(u):
    r = random.Random(u.a.seed + 1)
    for s in u.sessions:
        opts = SERVICE_PGW[s["roaming"]]
        s["service"] = r.choices([o for o, _ in opts], [w for _, w in opts])[0]
        s["filter"] = "FILTERED-ROAM" if s["roaming"] else r.choices(["BILLABLE", "FILTERED-UK"], [95, 5])[0]


# ------------------------------------------------------------------------------------------------- detail rows
def pgw_row(s):
    dt = s["start"]
    return {"STARTTIME": dt.strftime("%Y-%m-%d-%H%M%S"), "EVT_DATE": dt.strftime("%Y-%m-%d"), "DIM_ENTITY": 11, "EVENT_TYPE": s["event"], "CALL_TYPE": "GPRS",
            "DIM_SUBSCRIBER_TYPE_ID": s["sub"], "FILTER_CODE": s["filter"], "SERVICE_TYPE": s["service"], "RATING_GROUP": s["rating"],
            "MES_CDR_COUNT": 1.0, "MES_EVENT_COUNT": 1.0, "MES_DATA_VOLUME": s["vol"], "MES_UPLINK_VOLUME": s["up"], "MES_DOWNLINK_VOLUME": s["down"],
            "MES_CHARGED_AMOUNT": s["charged"], "MES_EVENT_DURATION": s["dur"], "SESSION_ID": s["key"], "SERVED_MSISDN": s["msisdn"]}


def ncc_row(s, ref):
    dt = s["start"]
    data = s["ncc_call"] in NCC_FILTER
    vol = s["vol"] if data else None
    charged = s["charged"] if data else round(s["dur"] / 60 * 0.02 if s["ncc_call"] == "VOICE" else 0.04, 5)
    if data and s.get("vol_diff"):
        vol = max(1, int(round(vol * (1 + s["vol_diff"]))))
    if data and s.get("chg_diff"):
        charged = round(charged * (1 + s["chg_diff"]), 5)
    home = (not s["roaming"]) or s.get("ncc_roaming_as_home")
    row = {"STARTTIME": dt.strftime("%Y-%m-%d-%H:%M:%S"), "EVT_DATE": dt.strftime("%Y-%m-%d"), "DIM_PROC_DATE": dt.strftime("%Y-%m-%d"),
           "DIM_ENTITY": "M33_NCC", "CALL_TYPE": s["ncc_call"], "EVENT_TYPE": s["ncc_call"], "SUBS_TYPE": "VFUK-PRE" if s["sub"] == 1 else "VFUK-POS",
           "RDR_ROAMING_INDICATOR": "HOME" if home else "ROAMING",
           "DIM_SERVICE_TYPE_ID": SERVICE_ID[s["service"]] if data else (201 if s["ncc_call"] == "SMS" else 202),
           "MES_CDR_COUNT": 1.0, "MES_EVENT_COUNT": 1.0, "MES_CHARGED_AMOUNT": charged, "MES_EVENT_DURATION": s["dur"], "RDR_DURATION": s["dur"],
           "RDR_CHARGING_ID": s["key"], "RDR_CDR_REFERENCE_NUMBER": ref}
    if vol is not None:
        row["MES_DATA_VOLUME"] = vol
    return row


# ------------------------------------------------------------------------------------------------- files, runs, tables
class Files:
    """Cuts the rows of one source into files and runs and writes every table row that belongs to them."""

    def __init__(self, src, rows_with_time, args, rnd, run_start_no, force_first_ids=None):
        self.src, self.a, self.r = src, args, rnd
        self.rows = rows_with_time                      # list of (start_dt, detail_row_dict)
        self.out = {"reg": [], "log": [], "rej": [], "cnt": [], "det": [], "ready": []}
        self.run_no = run_start_no
        self.files = []

    def base_name(self, n, ne_or_node, d):
        if self.src == "PGW":
            return f"{ne_or_node}_file{n:04d}.{d:%Y%m%d}.dat"
        return f"{ne_or_node}.cnmexgr01_-_{n + 173000:010d}.{d:%Y%m%d}_-_0705+0000.CDR.GY.gz"

    def make(self, per_file, first_seq=1, ready_time_shift=None):
        r, src = self.r, self.src
        rows = self.rows
        chunks = [rows[i:i + per_file] for i in range(0, len(rows), per_file)]
        nes = ["PGWLN1", "PGWMC1", "PGWBR1"] if src == "PGW" else ["IG06", "IG10"]
        batch = []
        for i, chunk in enumerate(chunks):
            seq = first_seq + i
            ne = r.choices(nes, [5, 3, 2] if src == "PGW" else [6, 4])[0]
            d = chunk[0][0]
            base = self.base_name(seq, ne, d)
            fid = "SAMPLE-" + sha(f"{src}|{base}")[:24]
            crc = base64.b64encode(hashlib.md5(base.encode()).digest()[:4]).decode()
            last = chunk[-1][0]
            arrive = last + timedelta(minutes=r.randint(6, 25))
            f = {"fid": fid, "base": base, "seq": seq, "ne": ne, "first": chunk[0][0], "last": last, "arrive": arrive, "crc": crc, "rows": chunk,
                 "attempts": 1}
            self.files.append(f)
            batch.append(f)
            if len(batch) == 6 or i == len(chunks) - 1:
                self.run(batch)
                batch = []
        return self

    def run(self, batch):
        r, src = self.r, self.src
        self.run_no += 1
        run_id = f"SAMPLE-{src}-{self.run_no:03d}"
        run_start = max(f["arrive"] for f in batch) + timedelta(minutes=3)
        commit = run_start + timedelta(minutes=r.randint(4, 9))
        hours = set()
        for f in batch:
            f["run_id"], f["run_start"], f["commit"] = run_id, run_start, commit
            n_rej = r.choice([0, 0, 0, 1, 2, 3, 5]) if len(f["rows"]) > 50 else 0
            loaded = len(f["rows"])
            f["rejected"], f["loaded"] = n_rej, loaded
            for (dt, row) in f["rows"]:
                d = dict(row)
                d["file_id"] = f["fid"]
                d["loaded_at"] = fmt_ts(run_start + timedelta(minutes=1))
                d["MES_SEQ_NUM"] = f"{f['seq']:04d}"
                if src == "PGW":
                    d["NE_ID"] = f["ne"]
                else:
                    d["DIM_NE_ID"] = f["ne"][:3]
                self.out["det"].append(d)
                hours.add(hour_of(dt))
            self.registry(f, "COMPLETED")
            self.out["log"].append({"file_id": f["fid"], "attempt_no": 1, "run_id": run_id, "event": "COMPLETED", "event_ts": fmt_ts(commit),
                                    "records_count": loaded, "message": None})
            self.out["cnt"].append({"file_id": f["fid"], "attempt_no": 1, "records_read": loaded + n_rej, "created_at": fmt_ts(commit - timedelta(minutes=2))})
            for k in range(n_rej):
                reason = r.choice(["RejectRecord: missing STARTTIME", "RejectRecord: bad RATING_GROUP", "ValueError: could not convert string to float: 'N/A'"])
                payload = f"{src}|offset={k}|corrupt-sample-record"
                self.out["rej"].append({"file_id": f["fid"], "attempt_no": 1, "record_offset": r.randint(0, max(1, loaded)), "reason": reason,
                                        "raw_payload": base64.b64encode(payload.encode()).decode(), "created_at": fmt_ts(commit - timedelta(minutes=2))})
        for h in sorted(hours):
            self.out["ready"].append({"source_type": src, "window_hour": fmt_ts(h), "change_type": "ADD", "run_id": run_id, "changed_at": fmt_ts(commit)})

    def registry(self, f, status, **over):
        src = self.src
        d0 = f["first"]
        row = {"file_id": f["fid"], "source_type": src, "bucket": BUCKET, "object_name": f"dataflow/{src}/input/{f['base']}", "base_name": f["base"],
               "current_path": f"dataflow/{src}/done/{d0:%Y/%m/%d}/{f['base']}", "generation": 1760000000000000 + f["seq"],
               "size_bytes": 90 * len(f["rows"]) + 400, "crc32c": f["crc"], "gcs_updated_at": fmt_ts(f["arrive"]), "status": status,
               "attempt_count": f.get("attempts", 1), "claimed_by": None, "lease_expiry": None, "records_read": f.get("loaded", 0) + f.get("rejected", 0),
               "records_loaded": f.get("loaded", 0), "records_rejected": f.get("rejected", 0), "last_error": None, "supersedes_file_id": f.get("supersedes"),
               "discovered_at": fmt_ts(f["arrive"] + timedelta(minutes=1)), "started_at": fmt_ts(f["run_start"]), "completed_at": fmt_ts(f["commit"]),
               "moved_at": fmt_ts(f["commit"] + timedelta(seconds=20)), "updated_at": fmt_ts(f["commit"] + timedelta(seconds=20))}
        row.update(over)
        self.out["reg"].append(row)

    # ---- the unhappy files (no detail rows: they were never committed)
    def extras(self, target):
        r, src = self.r, self.src
        done = [f for f in self.files if f["loaded"] > 100]
        # 1. a SUPERSEDED file: the same file name re-sent with different content; the old version has no detail rows any more
        f = done[len(done) // 3]
        old_id = "SAMPLE-" + sha(f"{src}|{f['base']}|old")[:24]
        old_commit = f["commit"] - timedelta(hours=3)
        f["supersedes"] = old_id
        for row in self.out["reg"]:
            if row["file_id"] == f["fid"]:
                row["supersedes_file_id"] = old_id
        self.out["reg"].append({**self.out["reg"][-1], "file_id": old_id, "crc32c": "old1", "status": "SUPERSEDED", "supersedes_file_id": None,
                                "records_read": f["loaded"] - 3, "records_loaded": f["loaded"] - 3, "records_rejected": 0, "completed_at": fmt_ts(old_commit),
                                "started_at": fmt_ts(old_commit - timedelta(minutes=6)), "updated_at": fmt_ts(f["commit"]), "moved_at": fmt_ts(old_commit)})
        # the registry row above copies another file's values: fix the identity columns
        old = self.out["reg"][-1]
        old.update({"object_name": f"dataflow/{src}/input/{f['base']}", "base_name": f["base"], "current_path": f"dataflow/{src}/done/{f['first']:%Y/%m/%d}/{f['base']}",
                    "size_bytes": 90 * (f["loaded"] - 3) + 400, "generation": 1760000000000000 + f["seq"] - 900})
        self.out["log"] += [{"file_id": old_id, "attempt_no": 1, "run_id": f["run_id"] + "-OLD", "event": "COMPLETED", "event_ts": fmt_ts(old_commit),
                             "records_count": f["loaded"] - 3, "message": None},
                            {"file_id": old_id, "attempt_no": None, "run_id": None, "event": "SUPERSEDED", "event_ts": fmt_ts(f["commit"]), "records_count": None,
                             "message": f"replaced by {f['fid']}"}]
        self.out["cnt"].append({"file_id": old_id, "attempt_no": 1, "records_read": f["loaded"] - 3, "created_at": fmt_ts(old_commit - timedelta(minutes=2))})
        hours = {hour_of(dt) for dt, _ in f["rows"]}
        for h in sorted(hours):
            self.out["ready"].append({"source_type": src, "window_hour": fmt_ts(h), "change_type": "ADD", "run_id": f["run_id"] + "-OLD", "changed_at": fmt_ts(old_commit)})
            self.out["ready"].append({"source_type": src, "window_hour": fmt_ts(h), "change_type": "SUBTRACT", "run_id": f["run_id"], "changed_at": fmt_ts(f["commit"])})
        # 2. a DUPLICATE: exactly the same content as a loaded file
        g = done[len(done) // 2]
        dup = {"fid": "SAMPLE-" + sha(f"{src}|{g['base']}|dup")[:24], "base": g["base"].replace(".dat", "_copy.dat").replace(".gz", "_copy.gz"), "seq": g["seq"],
               "first": g["first"], "last": g["last"], "arrive": g["arrive"] + timedelta(hours=2), "crc": g["crc"], "rows": g["rows"], "run_start": g["arrive"] + timedelta(hours=2),
               "commit": g["arrive"] + timedelta(hours=2), "attempts": 0}
        self.registry(dup, "DUPLICATE", records_read=None, records_loaded=None, records_rejected=None, last_error=f"same content as {g['fid']}", started_at=None,
                      completed_at=None, current_path=f"dataflow/{src}/duplicate/{dup['base']}", attempt_count=0)
        self.out["log"].append({"file_id": dup["fid"], "attempt_no": None, "run_id": None, "event": "DUPLICATE", "event_ts": fmt_ts(dup["arrive"]), "records_count": None,
                                "message": f"same content as {g['fid']}"})
        # 3. a QUARANTINED file: every record rejected, 3 attempts
        q = {"fid": "SAMPLE-" + sha(f"{src}|bad")[:24], "base": self.base_name(900, "PGWLN1" if src == "PGW" else "IG06", target), "seq": 900, "first": target, "last": target,
             "arrive": datetime.combine(target.date(), datetime.min.time(), tzinfo=UTC) + timedelta(hours=12), "crc": "bad1", "rows": [(target, {})] * 120, "attempts": 3}
        q["run_start"] = q["arrive"] + timedelta(minutes=10)
        q["commit"] = q["arrive"] + timedelta(hours=3)
        err = "reject ratio 120/120 above 0.05"
        self.registry(q, "QUARANTINED", records_read=120, records_loaded=0, records_rejected=120, last_error=err, attempt_count=3,
                      current_path=f"dataflow/{src}/quarantine/{q['base']}", moved_at=fmt_ts(q["commit"]))
        for att in (1, 2, 3):
            t = q["arrive"] + timedelta(hours=att)
            run = f"SAMPLE-{src}-BAD{att}"
            self.out["cnt"].append({"file_id": q["fid"], "attempt_no": att, "records_read": 120, "created_at": fmt_ts(t)})
            self.out["log"].append({"file_id": q["fid"], "attempt_no": att, "run_id": run, "event": "FAILED", "event_ts": fmt_ts(t + timedelta(minutes=3)),
                                    "records_count": 0, "message": err})
            for k in range(120):
                self.out["rej"].append({"file_id": q["fid"], "attempt_no": att, "record_offset": k, "reason": "ValueError: could not convert string to float: 'N/A'",
                                        "raw_payload": base64.b64encode(f"{src}|bad-record-{k}".encode()).decode(), "created_at": fmt_ts(t)})
        self.out["log"].append({"file_id": q["fid"], "attempt_no": None, "run_id": None, "event": "QUARANTINED", "event_ts": fmt_ts(q["commit"]), "records_count": None,
                                "message": "max attempts reached"})


# ------------------------------------------------------------------------------------------------- aggregation (same rules as the definitions)
def agg_row_dims(src, d):
    """The dimension values of one detail row, normalised like agg_logic: text, trimmed, empty -> UNKNOWN."""
    def n(v):
        s = "" if v is None else str(v).strip()
        return s if s else "UNKNOWN"
    if src == "PGW":
        return {"CONTROL_POINT": n(d.get("DIM_ENTITY")), "START_DATE": n(d.get("EVT_DATE")), "NE": n(d.get("NE_ID")), "EVENT_TYPE": n(d.get("EVENT_TYPE")),
                "SUBSCRIBER_TYPE": n(d.get("DIM_SUBSCRIBER_TYPE_ID")), "ROAMING_TYPE": "1" if d.get("FILTER_CODE") == "FILTERED-ROAM" else "0",
                "SERVICE_TYPE": n(d.get("SERVICE_TYPE")), "RATING_GROUP": n(d.get("RATING_GROUP"))}
    return {"CONTROL_POINT": n(d.get("DIM_ENTITY")), "START_DATE": n(d.get("EVT_DATE")), "NE": n(d.get("DIM_NE_ID")), "CALL_TYPE": n(d.get("CALL_TYPE")),
            "EVENT_TYPE": n(d.get("EVENT_TYPE")), "SUBSCRIBER_TYPE": n(d.get("SUBS_TYPE")),
            "ROAMING_TYPE": "0" if d.get("RDR_ROAMING_INDICATOR") == "HOME" else "1", "SERVICE_TYPE": n(d.get("DIM_SERVICE_TYPE_ID"))}


def parse_hour(src, starttime):
    fmt = "%Y-%m-%d-%H%M%S" if src == "PGW" else "%Y-%m-%d-%H:%M:%S"
    return hour_of(datetime.strptime(starttime, fmt).replace(tzinfo=UTC))


def aggregate(src, defn, det_rows):
    meas = {x["name"]: x["expr"] for x in defn["measures"]}
    acc = {}
    for d in det_rows:
        dims = agg_row_dims(src, d)
        k = (parse_hour(src, d["STARTTIME"]),) + tuple(dims[x["name"]] for x in defn["dimensions"])
        a = acc.setdefault(k, {"records": 0, **{m: 0.0 for m in meas}})
        a["records"] += 1
        for m, col in meas.items():
            a[m] += float(d.get(col) or 0)
    out = []
    for k in sorted(acc):
        row = {"window_hour": fmt_ts(k[0])}
        row.update({x["name"]: k[1 + i] for i, x in enumerate(defn["dimensions"])})
        row["records"] = acc[k]["records"]
        row.update({m: round(acc[k][m], 5) for m in meas})
        out.append(row)
    return out


# ------------------------------------------------------------------------------------------------- expected recon results
def trunc(dt, grain):
    if grain == "HOUR":
        return hour_of(dt)
    dt = dt.replace(hour=0, minute=0, second=0, microsecond=0)
    if grain == "WEEK":
        return dt - timedelta(days=dt.weekday())
    return dt


def expected(pgw_agg, ncc_agg, grain, measures=(("cdr_count", 0.0, 0.0),)):
    """What the recon pgw_vs_ncc must produce: ROAMING_TYPE x measure, NCC side filtered to data records. measures = (name, abs_tol, pct_tol)."""
    def side(rows, flt):
        acc = {}
        for r in rows:
            if flt and r["CALL_TYPE"] not in NCC_FILTER:
                continue
            k = (trunc(datetime.strptime(r["window_hour"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC), grain), r["ROAMING_TYPE"])
            a = acc.setdefault(k, {"rows": 0})
            a["rows"] += 1
            for m, _, _ in measures:
                a[m] = a.get(m, 0.0) + float(r.get(m) or 0)
        return acc
    A, B = side(pgw_agg, False), side(ncc_agg, True)
    res = []
    for k in sorted(set(A) | set(B)):
        a, b = A.get(k), B.get(k)
        for m, abs_tol, pct_tol in measures:
            av, bv = (a[m] if a else 0.0), (b[m] if b else 0.0)
            diff = bv - av
            mx = max(abs(av), abs(bv))
            pct = abs(diff) / mx * 100 if mx else None
            ok = abs(diff) <= abs_tol or (pct is not None and pct <= pct_tol)
            status = "MISSING_IN_A" if a is None else "MISSING_IN_B" if b is None else "MATCH" if ok else "MISMATCH"
            res.append({"window_start": fmt_ts(k[0]), "ROAMING_TYPE": k[1], "measure": m, "a_value": round(av, 5), "b_value": round(bv, 5), "diff": round(diff, 5),
                        "diff_pct": None if pct is None else round(pct, 4), "status": status})
    return res


def expected_detail(sessions, after_late=False):
    """Record level: PGW SESSION_ID vs NCC RDR_CHARGING_ID (data records only); compared: volume. After the late batch two more PGW sessions exist
    and the sessions in the late NCC file are no longer missing."""
    res = []
    for s in sessions:
        if s["role"] == "ncc_other":
            continue
        in_a = s["role"] in ("core", "pgw_only")
        in_b = s["role"] in ("core", "ncc_only") or (after_late and s.get("_late_ncc"))
        if in_a and in_b:
            case = "VALUE_DIFF" if (s.get("vol_diff") or s.get("chg_diff")) else "MATCHED"
        else:
            case = "ONLY_IN_A" if in_a else "ONLY_IN_B"
        vb = int(round(s["vol"] * (1 + s["vol_diff"]))) if s.get("vol_diff") else s["vol"]
        res.append({"key": s["key"], "window_hour": fmt_ts(s["hour"]), "case": case, "volume_a": s["vol"] if in_a else "", "volume_b": vb if in_b else "",
                    "roaming_a": ("1" if s["roaming"] else "0") if in_a else "",
                    "roaming_b": ("0" if (not s["roaming"] or s.get("ncc_roaming_as_home")) else "1") if in_b else "",
                    "charged_changed": "yes" if s.get("chg_diff") else ""})
    return res


# ------------------------------------------------------------------------------------------------- output helpers
def jsonl(path, rows):
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps({k: v for k, v in r.items() if v is not None}, ensure_ascii=False, separators=(",", ":")) + "\n")


def csv_out(path, rows):
    if not rows:
        open(path, "w").close()
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def parse_ddl(sqlfile, table):
    text = open(os.path.join(ROOT, "sql", sqlfile), encoding="utf-8", errors="replace").read()
    m = re.search(r"CREATE TABLE IF NOT EXISTS `[^`]*\." + table + r"` \((.*?)\n\)", text, re.S)
    cols = {}
    body = " ".join(line.split("--")[0] for line in m.group(1).splitlines())      # comments end at the line end
    for part in body.split(","):
        mm = re.match(r"\s*(\w+)\s+(\w+)", part)
        if mm:
            cols[mm.group(1)] = mm.group(2).upper()
    return cols


def check_types(name, rows, schema):
    """Every column exists in the table and has the right JSON type for a BigQuery load."""
    bad = []
    for i, r in enumerate(rows):
        for c, v in r.items():
            t = schema.get(c)
            if t is None:
                bad.append((i, c, "unknown column"))
            elif v is None:
                continue
            elif t == "STRING" and not isinstance(v, str):
                bad.append((i, c, f"{t} got {v!r}"))
            elif t == "INT64" and (isinstance(v, bool) or not isinstance(v, int)):
                bad.append((i, c, f"{t} got {v!r}"))
            elif t in ("FLOAT64", "NUMERIC") and (isinstance(v, bool) or not isinstance(v, (int, float))):
                bad.append((i, c, f"{t} got {v!r}"))
            elif t == "DATE" and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(v)):
                bad.append((i, c, f"{t} got {v!r}"))
            elif t == "TIMESTAMP" and not re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", str(v)):
                bad.append((i, c, f"{t} got {v!r}"))
            elif t == "BYTES" and not isinstance(v, str):
                bad.append((i, c, f"{t} got {v!r}"))
        if len(bad) > 5:
            break
    if bad:
        sys.exit(f"{name}: rows do not fit the table: {bad[:5]}")


# ------------------------------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start-date", default="2026-10-05", help="first day, UTC (a Monday gives one full ISO week)")
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--sessions", type=int, default=12000, help="approximate number of PGW data sessions (NCC gets about the same plus SMS / voice)")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--out", default=os.path.join(HERE, "out"))
    a = ap.parse_args()
    os.makedirs(os.path.join(a.out, "late_batch"), exist_ok=True)
    defs = load_defs()
    u = Universe(a)
    u.build()
    finish_sessions(u)
    S = u.sessions

    # ---------------- base load
    rnd = random.Random(a.seed + 2)
    pgw_sessions = [s for s in S if s["role"] in ("core", "pgw_only")]
    ncc_sessions = [s for s in S if s["role"] in ("core", "ncc_only", "ncc_other")]
    pgw_rows = [(s["start"], pgw_row(s)) for s in pgw_sessions]
    ncc_rows = [(s["start"], ncc_row(s, "REF" + s["key"][-7:])) for s in ncc_sessions]
    pg = Files("PGW", pgw_rows, a, rnd, 0).make(per_file=max(150, len(pgw_rows) // 40))
    nc = Files("NCC", ncc_rows, a, rnd, 0).make(per_file=max(150, len(ncc_rows) // 44))
    bad_day = u.hours[len(u.hours) // 2]
    pg.extras(bad_day)
    nc.extras(bad_day)

    detail_pgw = pg.out["det"]
    detail_ncc = nc.out["det"]
    agg_pgw = aggregate("PGW", defs["PGW"], detail_pgw)
    agg_ncc = aggregate("NCC", defs["NCC"], detail_ncc)
    reg = pg.out["reg"] + nc.out["reg"]
    logs = pg.out["log"] + nc.out["log"]
    cnts = pg.out["cnt"] + nc.out["cnt"]
    rejs = pg.out["rej"] + nc.out["rej"]
    ready = pg.out["ready"] + nc.out["ready"]

    # ---------------- late batch: files that arrive after the first recon run
    by_hour = defaultdict(list)
    for s in S:
        by_hour[s["hour"]].append(s)
    lost = lambda h: [s for s in by_hour[h] if s["role"] == "pgw_only" and s["hour"] == h]
    l1, l2 = u.loss_hours[0], u.loss_hours[1]
    ncc_late = lost(l1) + lost(l2)[:1]                                  # the first hour is completed, the second only half
    for s in ncc_late:
        s["_late_ncc"] = True
    l3 = u.late_hours[0]
    new_pgw = []
    for _ in range(2):
        s = u.new_session(l3)
        s["role"] = "pgw_only"
        s["_late_pgw"] = True
        s["roaming"] = False
        new_pgw.append(s)
    finish_sessions_one(new_pgw, a.seed + 3)
    late_ncc_rows = [(s["start"], ncc_row(s, "REF" + s["key"][-7:])) for s in ncc_late]
    late_pgw_rows = [(s["start"], pgw_row(s)) for s in new_pgw]
    shift = timedelta(days=(datetime(2026, 11, 19, 9, tzinfo=UTC) - max(u.hours)).days)    # the late files arrive on 2026-11-19
    for lst in (late_ncc_rows, late_pgw_rows):
        pass
    lrnd = random.Random(a.seed + 4)
    lp = Files("PGW", late_pgw_rows, a, lrnd, 90).make(per_file=10, first_seq=801)
    ln = Files("NCC", late_ncc_rows, a, lrnd, 90).make(per_file=10, first_seq=801)
    for fs in (lp, ln):                                                 # arrival time of the late batch: 2026-11-19 09:00
        base = datetime(2026, 11, 19, 9, 0, tzinfo=UTC)
        for f in fs.files:
            f["arrive"], f["run_start"], f["commit"] = base, base + timedelta(minutes=5), base + timedelta(minutes=10)
        fs.out = {"reg": [], "log": [], "rej": [], "cnt": [], "det": [], "ready": []}
        for f in fs.files:
            f["run_id"] = f"SAMPLE-{fs.src}-LATE"
            f["rejected"], f["loaded"] = 0, len(f["rows"])
            for dt, row in f["rows"]:
                d = dict(row)
                d.update({"file_id": f["fid"], "loaded_at": fmt_ts(f["run_start"]), "MES_SEQ_NUM": f"{f['seq']:04d}"})
                if fs.src == "PGW":
                    d["NE_ID"] = f["ne"]
                else:
                    d["DIM_NE_ID"] = f["ne"][:3]
                fs.out["det"].append(d)
            fs.registry(f, "COMPLETED")
            fs.out["log"].append({"file_id": f["fid"], "attempt_no": 1, "run_id": f["run_id"], "event": "COMPLETED", "event_ts": fmt_ts(f["commit"]), "records_count": f["loaded"], "message": None})
            fs.out["cnt"].append({"file_id": f["fid"], "attempt_no": 1, "records_read": f["loaded"], "created_at": fmt_ts(f["commit"] - timedelta(minutes=2))})
            for h in sorted({hour_of(dt) for dt, _ in f["rows"]}):
                fs.out["ready"].append({"source_type": fs.src, "window_hour": fmt_ts(h), "change_type": "ADD", "run_id": f["run_id"], "changed_at": fmt_ts(f["commit"])})
    late_agg_pgw = aggregate("PGW", defs["PGW"], lp.out["det"])
    late_agg_ncc = aggregate("NCC", defs["NCC"], ln.out["det"])
    late = {"detail_pgw": lp.out["det"], "detail_ncc": ln.out["det"], "agg_pgw": late_agg_pgw, "agg_ncc": late_agg_ncc, "agg_readiness": lp.out["ready"] + ln.out["ready"],
            "file_registry": lp.out["reg"] + ln.out["reg"], "file_processing_log": lp.out["log"] + ln.out["log"], "file_read_counts": lp.out["cnt"] + ln.out["cnt"]}

    # ---------------- validate every row against the real table definitions
    schemas = {"file_registry": parse_ddl("ddl.sql", "file_registry"), "file_processing_log": parse_ddl("ddl.sql", "file_processing_log"),
               "file_reject_log": parse_ddl("ddl.sql", "file_reject_log"), "file_read_counts": parse_ddl("ddl.sql", "file_read_counts"),
               "agg_readiness": parse_ddl("ddl_agg.sql", "VP_T_AGG_READINESS"), "detail_pgw": PGW_SCHEMA, "detail_ncc": NCC_SCHEMA}
    for src, rows in (("PGW", agg_pgw), ("NCC", agg_ncc)):
        d = defs[src]
        ddl = al.agg_ddl("p.d.t", d)
        schemas["agg_" + src.lower()] = {m.group(1): m.group(2).upper() for m in re.finditer(r"^\s+(\w+) (TIMESTAMP|STRING|INT64|FLOAT64)", ddl, re.M)}
    tables = {"file_registry": reg, "file_processing_log": logs, "file_read_counts": cnts, "file_reject_log": rejs, "detail_pgw": detail_pgw, "detail_ncc": detail_ncc,
              "agg_pgw": agg_pgw, "agg_ncc": agg_ncc, "agg_readiness": ready}
    for name, rows in tables.items():
        check_types(name, rows, schemas[name])
    for name, rows in late.items():
        check_types("late_" + name, rows, schemas[name])

    # ---------------- consistency checks (the same ones verify.sql does in BigQuery)
    for src, det, agg, fs in (("PGW", detail_pgw, agg_pgw, pg), ("NCC", detail_ncc, agg_ncc, nc)):
        assert sum(r["records"] for r in agg) == len(det), f"{src}: aggregate records != detail rows"
        again = aggregate(src, defs[src], det)
        assert again == agg, f"{src}: aggregate differs from a second aggregation of the detail"
        loaded = sum(r["records_loaded"] or 0 for r in reg if r["source_type"] == src and r["status"] == "COMPLETED")
        assert loaded == len(det), f"{src}: registry records_loaded {loaded} != detail rows {len(det)}"
        ids = {r["file_id"] for r in reg if r["source_type"] == src and r["status"] == "COMPLETED"}
        assert {d["file_id"] for d in det} == ids, f"{src}: files with detail rows != COMPLETED files"
    for r in reg:
        if r["status"] == "COMPLETED":
            c = [x for x in cnts if x["file_id"] == r["file_id"]]
            assert len(c) == 1 and c[0]["records_read"] == r["records_loaded"] + r["records_rejected"] == r["records_read"], f"counts differ for {r['file_id']}"

    # ---------------- expected recon results
    vol = (("cdr_count", 0.0, 0.0), ("data_volume", 0.0, 1.0))
    exp = {g: expected(agg_pgw, agg_ncc, g) for g in ("HOUR", "DAY", "WEEK")}
    after = {g: expected(agg_pgw + late_agg_pgw, agg_ncc + late_agg_ncc, g) for g in ("HOUR",)}
    det_exp = expected_detail(S)
    det_after = expected_detail(S + new_pgw, after_late=True)
    for g, name in (("HOUR", "hourly"), ("DAY", "daily"), ("WEEK", "weekly")):
        csv_out(os.path.join(a.out, f"expected_{name}.csv"), exp[g])
    csv_out(os.path.join(a.out, "expected_hourly_after_late_batch.csv"), after["HOUR"])
    csv_out(os.path.join(a.out, "expected_hourly_with_volume.csv"), expected(agg_pgw, agg_ncc, "HOUR", vol))
    csv_out(os.path.join(a.out, "expected_detail_records.csv"), det_exp)
    csv_out(os.path.join(a.out, "expected_detail_records_after_late_batch.csv"), det_after)
    write_recons(a.out)

    # ---------------- write
    names = {"file_registry": "file_registry", "file_processing_log": "file_processing_log", "file_read_counts": "file_read_counts", "file_reject_log": "file_reject_log",
             "detail_pgw": "detail_pgw", "detail_ncc": "detail_ncc", "agg_pgw": "agg_pgw", "agg_ncc": "agg_ncc", "agg_readiness": "agg_readiness"}
    for k, rows in tables.items():
        jsonl(os.path.join(a.out, names[k] + ".jsonl"), rows)
    for k, rows in late.items():
        jsonl(os.path.join(a.out, "late_batch", names[k] + ".jsonl"), rows)

    first_h, last_h = u.hours[0], u.hours[-1] + timedelta(hours=1)
    write_sql(a, defs, first_h, last_h)
    summary(a, u, tables, late, exp, after, det_exp, ncc_late, l1, l2, l3)
    write_readme(a, u, tables, det_exp)


def write_recons(out):
    """Recon definitions for the sample (the NCC filter inside side_b, where the recon reads it). Store with config_admin.py recon-put."""
    base = {"grain": "HOUR", "trigger": "schedule", "readiness_table": f"{PROJECT}.{DAT}.VP_T_AGG_READINESS", "lookback_days": 365, "settle_hours": 1,
            "side_a": {"label": "PGW", "table": f"{PROJECT}.{DAT}.VP_T_AGG_PGW", "window_expr": "window_hour", "source_types": ["PGW"], "where": "TRUE"},
            "side_b": {"label": "NCC", "table": f"{PROJECT}.{DAT}.VP_T_AGG_NCC", "window_expr": "window_hour", "source_types": ["NCC"],
                       "where": "CALL_TYPE IN ('DATA_PARTIAL','DATARECORDS')"},
            "dimensions": [{"name": "ROAMING_TYPE", "a": "ROAMING_TYPE", "b": "ROAMING_TYPE"}],
            "measures": [{"name": "cdr_count", "a": "SUM(cdr_count)", "b": "SUM(cdr_count)"}],
            "detail": {"key": [{"name": "session_id", "a": "SESSION_ID", "b": "RDR_CHARGING_ID"}],
                       "compare": [{"name": "data_volume", "a": "SUM(MES_DATA_VOLUME)", "b": "SUM(MES_DATA_VOLUME)", "tol": 0},
                                   {"name": "charged", "a": "SUM(MES_CHARGED_AMOUNT)", "b": "SUM(MES_CHARGED_AMOUNT)", "tol": 0.00001}],
                       "table_a": f"{PROJECT}.{DAT}.VP_T_EVENTS_DETAIL_PGW", "table_b": f"{PROJECT}.{DAT}.VP_T_EVENTS_DETAIL_NCC",
                       "window_expr_a": "COALESCE(SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H%M%S', STARTTIME), TIMESTAMP(EVT_DATE))",
                       "window_expr_b": "COALESCE(SAFE.PARSE_TIMESTAMP('%Y-%m-%d-%H:%M:%S', STARTTIME), TIMESTAMP(EVT_DATE))",
                       "where_a": "TRUE", "where_b": "CALL_TYPE IN ('DATA_PARTIAL','DATARECORDS')", "partition_col_a": "EVT_DATE", "partition_col_b": "EVT_DATE",
                       "dimensions": [{"name": "ROAMING_TYPE", "a": "CASE WHEN FILTER_CODE = 'FILTERED-ROAM' THEN '1' ELSE '0' END",
                                       "b": "CASE WHEN RDR_ROAMING_INDICATOR = 'HOME' THEN '0' ELSE '1' END"}]}}
    variants = {"recon_sample_hourly.json": base,
                "recon_sample_hourly_changed.json": {**base, "trigger": "changed"},
                "recon_sample_hourly_with_volume.json": {**base, "measures": base["measures"] + [{"name": "data_volume", "a": "SUM(data_volume)", "b": "SUM(data_volume)", "pct_tol": 1.0}]},
                "recon_sample_daily.json": {**base, "grain": "DAY", "settle_hours": 6},
                "recon_sample_weekly.json": {**base, "grain": "WEEK", "settle_hours": 6, "lookback_days": 400}}
    for name, d in variants.items():
        json.dump(d, open(os.path.join(out, name), "w"), indent=2)
        open(os.path.join(out, name), "a").write("\n")


def finish_sessions_one(sessions, seed):
    r = random.Random(seed)
    for s in sessions:
        opts = SERVICE_PGW[s["roaming"]]
        s["service"] = r.choices([o for o, _ in opts], [w for _, w in opts])[0]
        s["filter"] = "FILTERED-ROAM" if s["roaming"] else "BILLABLE"


# ------------------------------------------------------------------------------------------------- sql + docs
def write_sql(a, defs, first_h, last_h):
    out = a.out
    P = f"{PROJECT}"
    tables = [("file_registry", ADM, "file_registry"), ("file_processing_log", ADM, "file_processing_log"), ("file_read_counts", ADM, "file_read_counts"),
              ("file_reject_log", ADM, "file_reject_log"), ("detail_pgw", DAT, "VP_T_EVENTS_DETAIL_PGW"), ("detail_ncc", DAT, "VP_T_EVENTS_DETAIL_NCC"),
              ("agg_pgw", DAT, "VP_T_AGG_PGW"), ("agg_ncc", DAT, "VP_T_AGG_NCC"), ("agg_readiness", DAT, "VP_T_AGG_READINESS")]
    with open(os.path.join(out, "load_sample.sh"), "w", encoding="utf-8") as f:
        f.write("#!/bin/bash\n# Loads the sample data. Run from this folder. The tables must already exist (ddl.sql, agg-ddl).\n"
                "# --noreplace APPENDS: it never overwrites real data. Run cleanup.sql first if you load twice.\nset -e\n"
                f"P={P}\nL=europe-west2\n")
        for local, ds, tbl in tables:
            f.write(f'bq --location=$L load --noreplace --source_format=NEWLINE_DELIMITED_JSON $P:{ds}.{tbl} {local}.jsonl\n')
        f.write('echo "base sample loaded. Next: run verify.sql, then the recon."\n')
    with open(os.path.join(out, "late_batch", "load_late_batch.sh"), "w", encoding="utf-8") as f:
        f.write("#!/bin/bash\n# The late files. Load them AFTER the first recon run. Run from the late_batch folder.\nset -e\n"
                f"P={P}\nL=europe-west2\n")
        for local, ds, tbl in tables:
            if local in ("file_reject_log",):
                continue
            f.write(f'bq --location=$L load --noreplace --source_format=NEWLINE_DELIMITED_JSON $P:{ds}.{tbl} {local}.jsonl\n')
        f.write('echo "late batch loaded. Run the recon again."\n')
    lo, hi = fmt_ts(first_h), fmt_ts(last_h)
    with open(os.path.join(out, "cleanup.sql"), "w", encoding="utf-8") as f:
        f.write(f"""-- Removes ALL sample data (base load and late batch). Review the two date lines first: they must cover only sample hours.
DELETE FROM `{P}.{ADM}.file_registry`       WHERE file_id LIKE 'SAMPLE-%';
DELETE FROM `{P}.{ADM}.file_processing_log` WHERE file_id LIKE 'SAMPLE-%';
DELETE FROM `{P}.{ADM}.file_read_counts`    WHERE file_id LIKE 'SAMPLE-%';
DELETE FROM `{P}.{ADM}.file_reject_log`     WHERE file_id LIKE 'SAMPLE-%';
DELETE FROM `{P}.{DAT}.VP_T_EVENTS_DETAIL_PGW` WHERE file_id LIKE 'SAMPLE-%';
DELETE FROM `{P}.{DAT}.VP_T_EVENTS_DETAIL_NCC` WHERE file_id LIKE 'SAMPLE-%';
DELETE FROM `{P}.{DAT}.VP_T_AGG_READINESS`  WHERE run_id LIKE 'SAMPLE-%';
-- the aggregate has no file or run id: it is removed by the sample date range
DELETE FROM `{P}.{DAT}.VP_T_AGG_PGW` WHERE window_hour >= TIMESTAMP '{lo}' AND window_hour < TIMESTAMP '{hi}';
DELETE FROM `{P}.{DAT}.VP_T_AGG_NCC` WHERE window_hour >= TIMESTAMP '{lo}' AND window_hour < TIMESTAMP '{hi}';
-- recon results made from the sample (use your recon ids)
-- DELETE FROM `{P}.{ADM}.recon_result` WHERE recon_id IN ('pgw_vs_ncc_hourly');
-- DELETE FROM `{P}.{ADM}.recon_alarm`  WHERE recon_id IN ('pgw_vs_ncc_hourly');
""")
    # verify.sql: the aggregate must equal a GROUP BY of the detail rows (same SQL the commit uses)
    parts = []
    for src, tbl in (("PGW", "VP_T_EVENTS_DETAIL_PGW"), ("NCC", "VP_T_EVENTS_DETAIL_NCC")):
        d = defs[src]
        names = [x["name"] for x in d["dimensions"]]
        ms = [x["name"] for x in d["measures"]]
        on = " AND ".join([f"d.window_hour = a.window_hour"] + [f"d.{n} = a.{n}" for n in names])
        sums = ", ".join(["SUM(records) AS records"] + [f"SUM({m}) AS {m}" for m in ms])
        diffs = " OR ".join(["d.records IS DISTINCT FROM a.records"] + [f"ABS(IFNULL(d.{m},0) - IFNULL(a.{m},0)) > 0.001" for m in ms])
        parts.append(f"""-- {src}: aggregate vs GROUP BY of the sample detail rows
WITH d AS (
  SELECT {al._select(d)}
  FROM `{P}.{DAT}.{tbl}`
  WHERE file_id LIKE 'SAMPLE-%'
  {al._group(d)}
), a AS (
  SELECT window_hour, {', '.join(names)}, {sums}
  FROM `{P}.{DAT}.VP_T_AGG_{src}`
  WHERE window_hour >= TIMESTAMP '{lo}' AND window_hour < TIMESTAMP '{hi}'
  GROUP BY window_hour, {', '.join(names)}
)
SELECT '{src}' AS source, COUNT(*) AS rows_that_differ
FROM d FULL OUTER JOIN a ON {on}
WHERE {diffs};
""")
    with open(os.path.join(out, "verify.sql"), "w", encoding="utf-8") as f:
        f.write("-- Run after loading. Each query must return rows_that_differ = 0.\n\n" + "\n".join(parts) + f"""
-- Registry vs detail: records_loaded of COMPLETED files must equal the detail rows of those files (both = 0 differences)
SELECT r.source_type, COUNT(*) AS files_that_differ FROM `{P}.{ADM}.file_registry` r
LEFT JOIN (SELECT file_id, COUNT(*) n FROM `{P}.{DAT}.VP_T_EVENTS_DETAIL_PGW` GROUP BY 1 UNION ALL SELECT file_id, COUNT(*) FROM `{P}.{DAT}.VP_T_EVENTS_DETAIL_NCC` GROUP BY 1) d USING (file_id)
WHERE r.file_id LIKE 'SAMPLE-%' AND r.status = 'COMPLETED' AND r.records_loaded != IFNULL(d.n, 0)
GROUP BY 1;
-- Counts vs registry: records_read = loaded + rejected
SELECT COUNT(*) AS files_that_differ FROM `{P}.{ADM}.file_registry` r JOIN `{P}.{ADM}.file_read_counts` c USING (file_id)
WHERE r.file_id LIKE 'SAMPLE-%' AND r.status = 'COMPLETED' AND c.records_read != r.records_loaded + r.records_rejected;
""")


def summary(a, u, tables, late, exp, after, det_exp, ncc_late, l1, l2, l3):
    from collections import Counter
    st = Counter(r["status"] for r in exp["HOUR"])
    ds = Counter(r["case"] for r in det_exp)
    reg = Counter((r["source_type"], r["status"]) for r in tables["file_registry"])
    print("=" * 78)
    print(f"sample period: {a.start_date}  +{a.days} days   seed {a.seed}")
    for k, rows in tables.items():
        print(f"  {k:22} {len(rows):>7} rows")
    print("registry:", dict(reg))
    print("expected hourly recon (ROAMING_TYPE x cdr_count):", dict(st))
    print("expected detail recon (record level):", dict(ds))
    print("late batch:", {k: len(v) for k, v in late.items()})
    print("expected hourly after late batch:", dict(Counter(r["status"] for r in after["HOUR"])))
    print("planted hours:")
    for h in sorted(u.planted):
        print("  ", fmt_ts(h), u.planted[h])
    json.dump({"planted_hours": {fmt_ts(h): v for h, v in sorted(u.planted.items())}, "late_batch": {"completed_hour": fmt_ts(l1), "half_completed_hour": fmt_ts(l2), "new_mismatch_hour": fmt_ts(l3)}},
              open(os.path.join(a.out, "planted_cases.json"), "w"), indent=2)


def write_readme(a, u, tables, det_exp):
    o = a.out
    cnt = lambda f, col="status": dict(Counter(r[col] for r in csv.DictReader(open(os.path.join(o, f), encoding="utf-8"))))
    rows = lambda f: sum(1 for _ in open(os.path.join(o, f), encoding="utf-8"))
    pl = json.load(open(os.path.join(o, "planted_cases.json")))
    H, D, W, V = cnt("expected_hourly.csv"), cnt("expected_daily.csv"), cnt("expected_weekly.csv"), cnt("expected_hourly_with_volume.csv")
    DT, DA = cnt("expected_detail_records.csv", "case"), cnt("expected_detail_records_after_late_batch.csv", "case")
    roam_h = [k for k, v in pl["planted_hours"].items() if "HOME" in v][0]
    out_h = [k for k, v in pl["planted_hours"].items() if "NCC missing the whole hour" in v][0]
    hrows = [r for r in csv.DictReader(open(os.path.join(o, "expected_detail_records.csv"), encoding="utf-8")) if r["window_hour"] == roam_h]

    def roam(flag):
        c = Counter()
        for r in hrows:
            ia, ib = r["roaming_a"] == flag, r["roaming_b"] == flag
            if ia and ib:
                c["VALUE_DIFF" if r["case"] == "VALUE_DIFF" else "MATCHED"] += 1
            elif ia:
                c["ONLY_IN_A"] += 1
            elif ib:
                c["ONLY_IN_B"] += 1
        return dict(c)
    outc = dict(Counter(r["case"] for r in csv.DictReader(open(os.path.join(o, "expected_detail_records.csv"), encoding="utf-8")) if r["window_hour"] == out_h))
    names = [("file_registry", "VPDB_ADM.file_registry"), ("file_processing_log", "VPDB_ADM.file_processing_log"), ("file_read_counts", "VPDB_ADM.file_read_counts"),
             ("file_reject_log", "VPDB_ADM.file_reject_log"), ("detail_pgw", "VPDB_DAT.VP_T_EVENTS_DETAIL_PGW"), ("detail_ncc", "VPDB_DAT.VP_T_EVENTS_DETAIL_NCC"),
             ("agg_pgw", "VPDB_DAT.VP_T_AGG_PGW"), ("agg_ncc", "VPDB_DAT.VP_T_AGG_NCC"), ("agg_readiness", "VPDB_DAT.VP_T_AGG_READINESS")]
    t = "\n".join(f"| `{f}.jsonl` | `{n}` | {rows(f + '.jsonl'):,} |" for f, n in names)
    planted = "\n".join(f"| {h} | {v} |" for h, v in pl["planted_hours"].items())
    lb = pl["late_batch"]
    open(os.path.join(o, "README.md"), "w", encoding="utf-8").write(f"""# PRISM sample data for recon testing

Period **{a.start_date} + {a.days} days (UTC)**. Everything is tagged `SAMPLE-`; `cleanup.sql` removes it.
Generated by `../make_sample.py` (seed {a.seed}); regenerate with other dates or volumes: `python3 sample_data/make_sample.py --start-date 2026-09-07 --sessions 20000`.

## Files and tables
| file | loads into | rows |
|---|---|---|
{t}

One consistent set of events feeds every table: the registry says which files were loaded, the counts equal read = loaded + rejected, the detail rows carry those `file_id`s, and the
aggregate tables are the group-by of the detail rows (rules of `docs/examples/agg_PGW.json` and `agg_NCC.json`). Per source there is also one `SUPERSEDED`, one `DUPLICATE` and one
`QUARANTINED` file (terminal statuses: a real run never picks them up). Detail rows fill the columns that matter (time, dimensions, measures, keys); the others are empty.

## Load
1. `python orchestrator/config_admin.py agg-check PGW` and `agg-check NCC` must say OK (tables with the columns of your definitions; otherwise the load fails with "no such field").
2. In this folder: `bash load_sample.sh` (`bq load --noreplace`: appends, never overwrites real data).
3. Run `verify.sql`: every query must return 0 differences.

## Aggregate recon
```
python orchestrator/config_admin.py recon-put sample_hourly recon_sample_hourly.json --by YOU
python orchestrator/recon_runner.py run sample_hourly --dry-run
python orchestrator/recon_runner.py run sample_hourly
```
`recon_sample_hourly.json`: PGW against NCC, hourly, by ROAMING_TYPE, measure cdr_count, NCC filtered to data records (`CALL_TYPE IN ('DATA_PARTIAL','DATARECORDS')`, inside `side_b`), no tolerance,
and a `detail` block for the record level drill-down. Variants: `_changed`, `_with_volume`, `_daily`, `_weekly`.
Alarms need 2 runs in a row to go from PENDING to OPEN (`required_runs` 2); add `"required_runs": 1` to open at once.

| answer key | statuses |
|---|---|
| `expected_hourly.csv` | {H} |
| `expected_hourly_with_volume.csv` (two measures) | {V} |
| `expected_daily.csv` | {D} |
| `expected_weekly.csv` | {W} |

Planted differences (hourly):
| hour (UTC) | what |
|---|---|
{planted}

NCC also holds SMS and voice records in every hour; the filter removes them (without it every NCC count is higher).

## Detail (record level) recon
After the hourly recon has raised alarms, drill into one alarm window (`python orchestrator/recon_runner.py alarms` lists the ids):
```
python orchestrator/recon_runner.py detail ALARM_ID --by YOU --dry-run          # cost first
python orchestrator/recon_runner.py detail ALARM_ID --by YOU
python orchestrator/recon_runner.py detail ALARM_ID --by YOU --dim ROAMING_TYPE=1
```
It reads the DETAIL tables (`detail.table_a` / `table_b`), matches **PGW `SESSION_ID` = NCC `RDR_CHARGING_ID`** (assumed key), compares `MES_DATA_VOLUME` and `MES_CHARGED_AMOUNT`,
and classifies every record `MATCHED`, `ONLY_IN_A`, `ONLY_IN_B` or `VALUE_DIFF`. `expected_detail_records.csv` has the expected case of every record with its hour: filter on `window_hour` to
get the expected counts of an alarm window. Over the whole period: {DT}.
* NCC outage hour `{out_h}`: every PGW record is `ONLY_IN_A`: {outc}.
* Roaming hour `{roam_h}`: without a filter all records are matched (the key and volumes agree), **with** `--dim ROAMING_TYPE=1` expect {roam('1')}, with `--dim ROAMING_TYPE=0` expect {roam('0')}.
  This shows that the filter uses each side's own detail expression.
* VALUE_DIFF records have a volume 5-30 % off, or a charged amount 10-50 % off.

## Late batch
After the first recon run: in `late_batch/` run `bash load_late_batch.sh`, then run the recon again (`recon_sample_hourly_changed.json` re-evaluates only the changed hours).
| hour | before | after |
|---|---|---|
| {lb['completed_hour']} | MISMATCH (NCC missing 2) | **MATCH**: the alarm is RESOLVED |
| {lb['half_completed_hour']} | MISMATCH (NCC missing 2) | still MISMATCH (missing 1): old alarm DIRTY, a new one to acknowledge again |
| {lb['new_mismatch_hour']} | MATCH | **MISMATCH** (2 extra PGW sessions): new alarm |
Expected: `expected_hourly_after_late_batch.csv` and `expected_detail_records_after_late_batch.csv` ({DA}). Late rows are appended to the aggregate as extra rows for the same keys; recon
adds them up and `verify.sql` compares sums.

## Remove everything
`cleanup.sql` (check the two date lines first). If real aggregate rows already exist in the sample dates, generate with other dates.
""")


if __name__ == "__main__":
    main()
