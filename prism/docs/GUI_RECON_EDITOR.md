# PRISM GUI — reconciliation editor

The Reconciliation module now supports creating and editing definitions for users with `recon=EDIT` permission.

## Behaviour

- `/recon` lists definitions and links to edit/view and version history.
- `/recon/new` creates a definition; an existing ID cannot be reused from the create screen.
- `/recon/<recon_id>/edit` edits an existing definition. The ID is immutable.
- `/recon/<recon_id>/history` shows the retained versions and change metadata.
- Every successful save inserts a new version through `ConfigStore.put_recon`; existing versions are not overwritten.
- The save path delegates to `recon_logic.validate_definition`, the same validator used by the reconciliation runner.
- Side A and Side B fields are separate. Dimensions, measures and optional detail settings remain JSON arrays/objects so arbitrary documented SQL expressions and advanced detail settings are retained.
- The `recon` RBAC module now supports VIEW and EDIT. The built-in admin role receives EDIT; existing operator/viewer roles remain VIEW until an administrator grants an override or changes their role permissions.

## Local demo

Run the existing GUI demo command from the project root:

```bash
PRISM_GUI_DEV=1 python gui/app.py
```

The demo store keeps reconciliation changes in memory only. Production persistence is handled by the existing BigQuery-backed `ConfigStore`.

## Validation

Pure form/definition tests:

```bash
pytest -q tests/test_recon_form.py tests/test_recon.py tests/test_recon_changed.py tests/test_recon_detail.py
```
