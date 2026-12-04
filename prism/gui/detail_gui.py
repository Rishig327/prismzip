"""
detail_gui.py - connects the GUI to the Detail Recon service (orchestrator/detail_recon.py).

The GUI only SUBMITS requests (dry-run + a QUEUED row) and READS runs and results; the query itself is run by `recon_runner.py detail-worker` on the VM.
GuiBqAdapter gives detail_recon.BqDetailStore what it needs from the GUI's BigQuery helper (config_store.BqHelper, CMEK on every job, 40 s page timeout).
"""


class GuiBqAdapter:
    def __init__(self, bq, project: str, ctl_dataset: str):
        self.bq = bq
        t = lambda n: f"{project}.{ctl_dataset}.{n}"                       # noqa: E731
        self.req_t, self.alarm_t, self.reg_t = t("recon_detail_request"), t("recon_alarm"), t("file_registry")
        self.item_t = t("recon_alarm_item")
        self.detail_res_t, self.audit_t = t("recon_detail_result"), t("recon_detail_audit")

    def _run(self, sql, params=None, max_bytes=None):
        if max_bytes:
            raise RuntimeError("the GUI never runs the Detail Recon query: the detail worker does")
        return self.bq.run(sql, params)

    def _rows(self, sql, params=None):
        return self.bq.rows(sql, params)

    def _dry(self, sql, params=None) -> int:
        from google.cloud import bigquery
        cfg = bigquery.QueryJobConfig(query_parameters=params or [], dry_run=True, use_query_cache=False)
        return self.bq.client.query(sql, job_config=cfg).total_bytes_processed or 0


def build_service(bq, project: str, ctl_dataset: str):
    from detail_recon import BqDetailStore, DetailRecon
    return DetailRecon(BqDetailStore(GuiBqAdapter(bq, project, ctl_dataset)))
