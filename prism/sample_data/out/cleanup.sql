-- Removes ALL sample data (base load and late batch). Review the two date lines first: they must cover only sample hours.
DELETE FROM `vf-uk-raid-pre-prod.VPDB_ADM.file_registry`       WHERE file_id LIKE 'SAMPLE-%';
DELETE FROM `vf-uk-raid-pre-prod.VPDB_ADM.file_processing_log` WHERE file_id LIKE 'SAMPLE-%';
DELETE FROM `vf-uk-raid-pre-prod.VPDB_ADM.file_read_counts`    WHERE file_id LIKE 'SAMPLE-%';
DELETE FROM `vf-uk-raid-pre-prod.VPDB_ADM.file_reject_log`     WHERE file_id LIKE 'SAMPLE-%';
DELETE FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_PGW` WHERE file_id LIKE 'SAMPLE-%';
DELETE FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_EVENTS_DETAIL_NCC` WHERE file_id LIKE 'SAMPLE-%';
DELETE FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_AGG_READINESS`  WHERE run_id LIKE 'SAMPLE-%';
-- the aggregate has no file or run id: it is removed by the sample date range
DELETE FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_AGG_PGW` WHERE window_hour >= TIMESTAMP '2026-10-05 00:00:00' AND window_hour < TIMESTAMP '2026-10-12 00:00:00';
DELETE FROM `vf-uk-raid-pre-prod.VPDB_DAT.VP_T_AGG_NCC` WHERE window_hour >= TIMESTAMP '2026-10-05 00:00:00' AND window_hour < TIMESTAMP '2026-10-12 00:00:00';
-- recon results made from the sample (use your recon ids)
-- DELETE FROM `vf-uk-raid-pre-prod.VPDB_ADM.recon_result` WHERE recon_id IN ('pgw_vs_ncc_hourly');
-- DELETE FROM `vf-uk-raid-pre-prod.VPDB_ADM.recon_alarm`  WHERE recon_id IN ('pgw_vs_ncc_hourly');
