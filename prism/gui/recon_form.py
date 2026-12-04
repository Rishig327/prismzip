"""Form helpers for versioned reconciliation definitions.

The GUI edits the documented definition structure and delegates final validation/defaults
filling to orchestrator.recon_logic.validate_definition via ConfigStore.put_recon.
"""
import json
import re

GRAINS = ("HOUR", "DAY", "WEEK", "MONTH")
TRIGGERS = ("schedule", "changed")


def as_text(definition):
    d = dict(definition or {})
    a, b = d.get("side_a") or {}, d.get("side_b") or {}
    sev = d.get("severity") or {}
    return {
        "enabled": bool(d.get("enabled", True)),
        "grain": d.get("grain", "HOUR"), "trigger": d.get("trigger", "schedule"),
        "readiness_table": d.get("readiness_table", ""),
        "lookback_days": d.get("lookback_days", 3), "settle_hours": d.get("settle_hours", 6),
        "required_runs": d.get("required_runs", 2 if d.get("trigger", "schedule") == "schedule" else 1),
        "gate_on_pending_files": bool(d.get("gate_on_pending_files", d.get("trigger", "schedule") != "changed")),
        "pending_grace_minutes": d.get("pending_grace_minutes", 120),
        "high_pct": sev.get("high_pct", 5.0), "medium_pct": sev.get("medium_pct", 1.0),
        "side_a_label": a.get("label", "SIDE_A"), "side_a_table": a.get("table", ""),
        "side_a_window_expr": a.get("window_expr", ""), "side_a_source_types": ", ".join(a.get("source_types") or []),
        "side_a_where": a.get("where", "TRUE"),
        "side_b_label": b.get("label", "SIDE_B"), "side_b_table": b.get("table", ""),
        "side_b_window_expr": b.get("window_expr", ""), "side_b_source_types": ", ".join(b.get("source_types") or []),
        "side_b_where": b.get("where", "TRUE"),
        "dimensions_json": json.dumps(d.get("dimensions") or [], indent=2),
        "measures_json": json.dumps(d.get("measures") or [], indent=2),
        "detail_json": json.dumps(d.get("detail") or {}, indent=2) if d.get("detail") else "",
        "dashboard_json": json.dumps(d.get("dashboard") or {}, indent=2) if d.get("dashboard") else "",
        "description": d.get("description", ""),
    }


def parse(form, existing=None):
    """Return (recon_id, definition, enabled, problems) from posted fields."""
    problems = []
    rid = (form.get("recon_id") or "").strip()
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", rid):
        problems.append("Recon ID must start with a letter or underscore and contain only letters, digits and underscores.")

    def number(name, cast, default):
        raw = (form.get(name) or "").strip()
        try:
            return cast(raw) if raw else default
        except (TypeError, ValueError):
            problems.append(f"{name.replace('_', ' ')} must be a valid {cast.__name__}.")
            return default

    def json_field(name, default, expected):
        raw = (form.get(name) or "").strip()
        if not raw:
            return default
        try:
            value = json.loads(raw)
            if not isinstance(value, expected):
                raise ValueError(f"must be a {expected.__name__}")
            return value
        except (ValueError, TypeError) as e:
            problems.append(f"{name.replace('_', ' ')}: invalid JSON ({e}).")
            return default

    grain = (form.get("grain") or "").strip().upper()
    trigger = (form.get("trigger") or "schedule").strip().lower()
    if grain not in GRAINS: problems.append("Grain must be HOUR, DAY, WEEK or MONTH.")
    if trigger not in TRIGGERS: problems.append("Trigger must be schedule or changed.")

    def side(which):
        prefix = f"side_{which}_"
        return {
            "label": (form.get(prefix + "label") or "").strip(),
            "table": (form.get(prefix + "table") or "").strip(),
            "window_expr": (form.get(prefix + "window_expr") or "").strip(),
            "source_types": [x.strip().upper() for x in (form.get(prefix + "source_types") or "").split(",") if x.strip()],
            "where": (form.get(prefix + "where") or "TRUE").strip() or "TRUE",
        }

    dimensions = json_field("dimensions_json", [], list)
    measures = json_field("measures_json", [], list)
    detail = json_field("detail_json", {}, dict)
    dashboard = json_field("dashboard_json", {}, dict)
    definition = {
        "grain": grain, "trigger": trigger,
        "lookback_days": number("lookback_days", int, 3),
        "settle_hours": number("settle_hours", int, 6),
        "required_runs": number("required_runs", int, 1 if trigger == "changed" else 2),
        "gate_on_pending_files": form.get("gate_on_pending_files") == "on",
        "pending_grace_minutes": number("pending_grace_minutes", int, 120),
        "severity": {"high_pct": number("high_pct", float, 5.0), "medium_pct": number("medium_pct", float, 1.0)},
        "side_a": side("a"), "side_b": side("b"),
        "dimensions": dimensions, "measures": measures,
    }
    readiness = (form.get("readiness_table") or "").strip()
    if readiness: definition["readiness_table"] = readiness
    description = (form.get("description") or "").strip()
    if description: definition["description"] = description
    if detail: definition["detail"] = detail
    if dashboard: definition["dashboard"] = dashboard          # the dashboard settings of this reconciliation (docs/RECON_DASHBOARD.md); saving without them would erase them
    # Preserve explicitly permitted free-text metadata (description/comment and private underscore keys)
    # when an existing definition is edited, even though the standard form does not expose these fields.
    for key, value in (existing or {}).items():
        if (str(key).startswith("_") or key in ("comment",)) and key not in definition:
            definition[key] = value
    return rid, definition, form.get("enabled") == "on", problems
