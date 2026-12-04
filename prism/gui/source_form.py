"""
source_form.py - what the "New source" / "Edit source" form shows and how its text is turned back into typed values.
No Flask, no BigQuery. The rules themselves (types, ranges, required columns) are config_store.SOURCE_SPEC / RULES: this module only adds
labels, hints and grouping, so a rule changed there is enforced here too.
"""
import config_store as cs

# (group title, [(column, label, hint)])
GROUPS = [
    ("Files in the bucket", [
        ("input_prefix", "Input folder", "Folder in the bucket where files arrive. Must end with / and not start with /, e.g. dataflow/NCC/input/"),
        ("processed_prefix", "Processed folder", "Where successfully loaded files are moved, e.g. dataflow/NCC/done/"),
        ("duplicate_prefix", "Duplicate folder", "Where exact duplicates are moved, e.g. dataflow/NCC/duplicate/"),
        ("quarantine_prefix", "Quarantine folder", "Where files that failed too often are moved, e.g. dataflow/NCC/quarantine/"),
        ("name_glob", "File name pattern", "Only matching files are picked up, e.g. *.dat or NCC*"),
        ("ignore_suffixes", "Ignore files ending with", "Comma separated, each starts with a dot, e.g. .tmp,.part. Leave empty to ignore none."),
        ("conflict_policy", "Same name, different content", "quarantine = keep the first, quarantine the new one. supersede = the new file replaces the old one."),
        ("min_age_seconds", "Wait before picking up a file (seconds)", "Protects against files that are still being copied. 0 = no wait."),
        ("lookup_window_days", "Duplicate check window (days)", "How far back already seen files are compared when looking for duplicates."),
    ]),
    ("BigQuery tables", [
        ("detail_table", "Detail table", "project.dataset.table: the final table the records are loaded into."),
        ("staging_table", "Staging table", "project.dataset.table: temporary table of the same shape."),
        ("reject_table", "Reject table", "project.dataset.table: records that could not be transformed."),
        ("read_counts_table", "Read counts table", "project.dataset.table: records read per file."),
    ]),
    ("Run behaviour", [
        ("max_reject_ratio", "Maximum reject ratio", "0 to 1. A file with a higher share of rejected records fails, e.g. 0.01 = 1 %."),
        ("allow_empty_files", "Allow empty files", "Off = a file with no records fails."),
        ("skip_if_running", "Skip if a run is active", "Off = start even when an earlier run of this source is still alive (not recommended)."),
        ("orphan_after_min", "Run counts as dead after (minutes)", "No heartbeat for this long = another run finishes it."),
        ("flex_template_gcs_path", "Flex Template path", "gs://.../....json: the template Cloud Run starts. Not used by VM test runs."),
        ("manifest_prefix", "Manifest folder", "Where each run writes its list of files, e.g. dataflow/NCC/manifests/"),
    ]),
    ("Dataflow options (optional)", [
        ("df_temp_location", "Temp location", "gs://... Leave empty to use Dataflow's default."),
        ("df_staging_location", "Staging location", "gs://... Leave empty to use Dataflow's default."),
        ("df_service_account", "Worker service account", "Leave empty to use the default."),
        ("df_network", "Network", "Leave empty to use the default."),
        ("df_subnetwork", "Subnetwork", "Leave empty to use the default."),
        ("df_max_workers", "Maximum workers", "Whole number, 1 or more. Leave empty for no limit."),
        ("df_machine_type", "Machine type", "e.g. n1-standard-4. Leave empty to use the default."),
    ]),
]
LABEL = {col: label for _, fields in GROUPS for col, label, _ in fields}
CHOICES = {"conflict_policy": ("quarantine", "supersede")}
BOOLS = [c for c, (t, _, _) in cs.SOURCE_SPEC.items() if t is bool]        # enabled, allow_empty_files, skip_if_running
assert {c for _, f in GROUPS for c, _, _ in f} | {"enabled"} == set(cs.SOURCE_SPEC), "every source setting must be on the form"


def as_text(row: dict) -> dict:
    """Stored row -> the strings shown in the form."""
    out = {}
    for col, (typ, _, _) in cs.SOURCE_SPEC.items():
        v = row.get(col)
        out[col] = "" if v is None else (bool(v) if typ is bool else str(v))
    return out


def parse(form, only=None) -> tuple:
    """Form fields -> ({column: typed value}, [problems]). `only`: limit to these columns (edit sends everything).
    Required columns may not be empty (the Dataflow options may; ignore_suffixes may, it then ignores none)."""
    values, problems = {}, []
    for col in (only or cs.SOURCE_SPEC):
        typ = cs.SOURCE_SPEC[col][0]
        if typ is bool:
            values[col] = form.get(col) == "on"
            continue
        text = (form.get(col) or "").strip()
        if text == "":
            if col == "ignore_suffixes":
                values[col] = ""
            elif col in cs.OPTIONAL:
                values[col] = None
            else:
                problems.append(f"{LABEL.get(col, col)} is required")
            continue
        try:
            values[col] = cs.coerce(col, text, cs.SOURCE_SPEC)
        except cs.ConfigError as e:
            problems.append(f"{LABEL.get(col, col)}: {str(e).split(': ', 1)[-1]}")
    return values, problems


def copy_from(row: dict, old: str, new: str) -> dict:
    """Starting values for a NEW source: the settings of an existing one with its name replaced (PGW -> NCC in paths and table names)."""
    out = {}
    for col, v in as_text(row).items():
        if isinstance(v, str):
            v = v.replace(old, new).replace(old.lower(), new.lower())
        out[col] = v
    return out
