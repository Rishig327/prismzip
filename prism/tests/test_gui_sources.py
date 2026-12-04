"""Sources page: New source and Edit settings (view role cannot, admin can; every rule of config_store enforced; each save = new version)."""
import re
from _gui_helpers import fresh, signin, post, text
import demo

cfg = demo.DemoConfig()
st, app, _ = fresh(cfg=cfg)
view, ops, admin = signin(app, "view"), signin(app, "ops"), signin(app, "admin")

def value(html, name):
    m = re.search(rf'name="{name}"[^>]*? value="([^"]*)"', html); return m.group(1) if m else None

# ---- 1. who sees and may use the buttons
for c in (view, ops):
    h = text(c.get("/sources")); assert "New source" not in h and "/sources/PGW/edit" not in h and "Edit access" in h
    assert "Edit settings" not in text(c.get("/sources/PGW"))
    assert c.get("/sources/new").status_code == 403, "creating needs Edit on Sources"
    f = text(c.get("/sources/PGW/edit")); assert "disabled" in f and "Save changes" not in f, "a viewer sees the form read only, without Save"
    assert post(c, "/sources/PGW/edit", {"input_prefix": "x/"}).status_code == 403 and cfg.src["PGW"]["input_prefix"] == "dataflow/PGW/input/"
h = text(admin.get("/sources")); assert "New source" in h and "/sources/PGW/edit" in h and "Edit settings" in text(admin.get("/sources/PGW"))
print("1 buttons only for Edit access; viewers get 403 / read-only form: ok")

# ---- 2. new source form starts from an existing source with the name replaced
f = text(admin.get("/sources/new?name=ncc&copy=PGW"))
assert value(f, "input_prefix") == "dataflow/NCC/input/" and value(f, "detail_table").endswith("VP_T_EVENTS_DETAIL_NCC") and value(f, "source_type") == "NCC"
assert value(f, "flex_template_gcs_path").endswith("prism_NCC.json") and 'name="df_max_workers" value=""' in f and "(optional)" in f
assert "Content-Security-Policy" in admin.get("/sources/new").headers and "script-src 'none'" in admin.get("/sources/new").headers["Content-Security-Policy"], "no JavaScript on this page"
print("2 form pre-filled from PGW with the name replaced, no JavaScript needed: ok")

# ---- 3. create
import source_form as sf
base = {c: value(f, c) for c in __import__("config_store").SOURCE_SPEC if value(f, c) is not None}
form = {**base, "source_type": "ncc", "enabled": "on", "conflict_policy": "quarantine", "skip_if_running": "on", "note": "first NCC"}
r = post(admin, "/sources/new", form)
assert r.status_code == 302 and r.headers["Location"].endswith("/sources/NCC"), text(r)[:300]
n = cfg.src["NCC"]; assert n["enabled"] and n["input_prefix"] == "dataflow/NCC/input/" and n["max_reject_ratio"] == 0.01 and n["lookup_window_days"] == 30 and n["df_max_workers"] is None
assert n["allow_empty_files"] is False and n["skip_if_running"] is True and n["changed_by"] == "admin" and n["note"] == "first NCC" and n["ignore_suffixes"] == ".tmp,.part"
assert "NCC" in text(admin.get("/sources")) and "SOURCE_CREATED" in repr(st.__dict__), "listed, audited"
print("3 new source written (name upper-cased, typed values, audit): ok")

# ---- 4. every mistake is reported and nothing is written
def bad(over, *expect, drop=()):
    before = dict(cfg.src); data = {**form, "source_type": "ZZZ", **over}
    for d in drop: data.pop(d, None)
    r = post(admin, "/sources/new", data); h = text(r)
    assert r.status_code == 200 and all(e in h for e in expect), (over, expect, re.findall(r'class="flash[^>]*>(.*?)<', h)[:4])
    assert cfg.src.keys() == before.keys(), "nothing written"
bad({"source_type": "NCC"}, "already exists")
bad({"source_type": "N"}, "2-32 capital letters")
bad({"source_type": "bad name"}, "2-32 capital letters")
bad({"input_prefix": ""}, "Input folder is required")
bad({"input_prefix": "dataflow/ZZZ/input"}, "must end with /")
bad({"detail_table": "just_a_table"}, "project.dataset.table")
bad({"max_reject_ratio": "2"}, "between 0 and 1")
bad({"max_reject_ratio": "abc"}, "not a valid float")
bad({"conflict_policy": "ignore"}, "quarantine or supersede")
bad({"lookup_window_days": "0"}, "at least 1")
bad({"min_age_seconds": "-5"}, "0 or more")
bad({"df_max_workers": "0"}, "at least 1")
bad({"df_temp_location": "bucket/tmp"}, "gs://")
bad({"flex_template_gcs_path": "gs://b/t.txt"}, "....json")
bad({"ignore_suffixes": "tmp"}, "start with a dot")
bad({"name_glob": " "}, "File name pattern is required")
h = text(admin.post("/sources/new", data={**form, "source_type": "ZZZ", "input_prefix": "", "name_glob": ""}))
assert "csrf" in h.lower() or "expired" in h.lower(), "no token: rejected"
r = post(admin, "/sources/new", {**form, "source_type": "ZZZ", "input_prefix": "", "name_glob": ""})
assert "Input folder is required" in text(r) and "File name pattern is required" in text(r) and value(text(r), "source_type") == "ZZZ", "all problems at once, typed values kept"
print("4 name, required, type, range, prefix, table, gs://, suffix, CSRF mistakes: reported together, nothing written: ok")

# ---- 5. optional Dataflow options and empty ignore list
r = post(admin, "/sources/new", {**form, "source_type": "OPT", "ignore_suffixes": "", "df_max_workers": "5", "df_machine_type": "n1-standard-4"})
o = cfg.src["OPT"]; assert r.status_code == 302 and o["ignore_suffixes"] == "" and o["df_max_workers"] == 5 and o["df_machine_type"] == "n1-standard-4" and o["df_network"] is None
print("5 Dataflow options optional, empty suffix list allowed: ok")

# ---- 6. edit = new version of only what changed
f = text(admin.get("/sources/NCC/edit")); assert "Save changes" in f and "NCC" in f and value(f, "lookup_window_days") == "30" and "source_type" not in f
cur = {c: value(f, c) for c in __import__("config_store").SOURCE_SPEC if value(f, c) is not None}
assert '<option selected>quarantine</option>' in f, "the dropdown shows the stored choice"
same = {**cur, "conflict_policy": "quarantine", "enabled": "on", "skip_if_running": "on"}
r = post(admin, "/sources/NCC/edit", same); assert r.status_code == 302 and cfg.src["NCC"]["changed_at"] == n["changed_at"], "unchanged form writes nothing"
assert "Nothing was changed" in text(admin.get("/sources/NCC"))
r = post(admin, "/sources/NCC/edit", {**same, "lookup_window_days": "45", "name_glob": "NCC*", "note": "more history"})
assert r.status_code == 302 and cfg.src["NCC"]["lookup_window_days"] == 45 and cfg.src["NCC"]["name_glob"] == "NCC*" and cfg.src["NCC"]["note"] == "more history"
h = text(admin.get("/sources/NCC")); assert "saved as a new version" in h and "lookup_window_days" in h and "name_glob" in h and "input_prefix" not in h.split("saved as a new version")[1][:120], "the message names only what changed"
assert "SOURCE_CHANGED" in repr(st.__dict__)
r = post(admin, "/sources/NCC/edit", {k: v for k, v in {**same, "lookup_window_days": "45", "name_glob": "NCC*"}.items() if k not in ("enabled", "skip_if_running")})      # unchecked boxes are off
assert cfg.src["NCC"]["enabled"] is False and cfg.src["NCC"]["skip_if_running"] is False and cfg.src["NCC"]["lookup_window_days"] == 45
r = post(admin, "/sources/NCC/edit", {**same, "lookup_window_days": "45", "input_prefix": "no-slash"}); assert r.status_code == 200 and "must end with /" in text(r) and cfg.src["NCC"]["input_prefix"] == "dataflow/NCC/input/"
assert admin.get("/sources/NOPE/edit").status_code == 404
print("6 edit: unchanged = nothing written, only changed columns recorded, switches off, rules enforced, unknown source 404: ok")
print("ALL SOURCE PAGE CHECKS PASSED")
