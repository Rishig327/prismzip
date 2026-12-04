"""
run_prism_batch.py - orchestrator. One Dataflow job and ONE batch commit per run.

    python orchestrator/run_prism_batch.py PGW

Steps
  1 discover      register new files from input/, move already-known files
  2 quarantine    files that exhausted attempts
  3 claim_batch   lease up to BATCH_FILES files (atomic)
  4 manifest      one JSON line per file {file_id, attempt_no, path} -> GCS
  5 dataflow      run the pipeline, wait (heartbeat leases)  -> staging, read_counts, reject_log
  6 check         per file in Python (decode error, empty, reject ratio, read = loaded + rejected)
  7 commit_batch  all files that passed: ONE transaction on the detail table, then registry COMPLETED
  8 move          committed files -> processed/ (parallel), staging cleaned
Files that fail their checks are marked FAILED (retried next run); they never block the others.

Two launch modes (SourceSettings.launch_mode)
  "vm"   : the pipeline runs as a local process of this program (testing). Behaves exactly as before.
  "flex" : Flex Template through the Dataflow API - for Cloud Run jobs, no VM. Extra behaviour, all
           recorded in the prism_runs table:
             * skip_if_running : a newer run of the same source stands down while an earlier one is alive
             * SIGTERM         : on shutdown the run marks itself ORPHANED; the Dataflow job keeps running
             * recovery        : the next run adopts every orphaned run, waits for its job if it is still
                                 running, then checks/commits/moves its files (no second Dataflow job)

Settings: ALL of them are read from the configuration tables in VPDB_ADM at the start of every run
(config_store.py; change them with config_admin.py). The same settings apply to both launch modes.
Only the project, location, control dataset and encryption key stay in code (config.py / prism_settings.py).

    python orchestrator/run_prism_batch.py PGW                     # flex mode (Cloud Run, the default)
    python orchestrator/run_prism_batch.py PGW --launch-mode vm    # VM test: pipeline runs as a local process
"""
import argparse
import dataclasses
import glob
import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import traceback
import uuid

from google.cloud import storage
from googleapiclient.discovery import build

# Local run from the project folder: prism_settings.py lives in ../common (in the image it sits beside this file).
_COMMON = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common")
if os.path.isdir(_COMMON) and _COMMON not in sys.path:
    sys.path.append(_COMMON)

import config_store as cs
from transform_store import SimpleBq, TransformTable, TransformUnavailable      # noqa: F401  (TransformUnavailable: raised by resolve_transform)
from config import (PROJECT, BUCKET, LOCATION, CTL_DATASET, KMS_KEY, MAX_ATTEMPTS, BATCH_FILES,
                    LEASE_MIN, MAX_JOB_WAIT_MIN, SourceSettings)
from file_tracker import CommitItem, FileTracker

logging.basicConfig(level=logging.INFO)
logging.getLogger("google_auth_httplib2").setLevel(logging.ERROR)   # "httplib2 transport does not support per-request timeout": harmless, printed on every API call
log = logging.getLogger("prism.batch")

# The approved transformation code this process launches jobs with. Set once by run() from prism_transform_code; every job of the run gets the same.
TRANSFORM_VERSION = None
TRANSFORM_SHA = ""

TERMINAL = {"JOB_STATE_DONE", "JOB_STATE_FAILED", "JOB_STATE_CANCELLED",
            "JOB_STATE_UPDATED", "JOB_STATE_DRAINED"}
CLEANING_UP = "JOB_STATE_RESOURCE_CLEANING_UP"          # the job has finished its work and is releasing workers / resources
POLL_SECONDS = int(os.environ.get("PRISM_POLL_SECONDS", "10"))     # how often the job state is looked at
HEARTBEAT_SECONDS = 60                                  # leases / run row are refreshed this often (not at every poll)
READY_AFTER_SECONDS = int(os.environ.get("PRISM_READY_AFTER_SECONDS", "180"))    # first look at the loaded data this long after launch
READY_EVERY_SECONDS = int(os.environ.get("PRISM_READY_EVERY_SECONDS", "30"))    # then this often (every 60 s once the job has run 15 min)


class Shutdown(BaseException):
    """Raised by the SIGTERM handler. A BaseException on purpose: the many `except Exception` blocks
    must not swallow it, or mark files failed just because the container is being stopped."""


def _raise_shutdown(signum, frame):
    raise Shutdown()


def safe_heartbeat(tr: FileTracker, run_id: str, source_type: str, track_run: bool = False, also_beat: str = None):
    """A failed heartbeat (BigQuery DML conflict/queue) must not kill the run; the lease is long."""
    try:
        tr.heartbeat_batch(run_id, LEASE_MIN, source_type)
        if track_run:
            tr.run_heartbeat(run_id, source_type)
            if also_beat:
                tr.run_heartbeat(also_beat, source_type)
    except Exception:
        log.warning("heartbeat failed, will retry next poll", exc_info=True)


def bq_ref(table: str) -> str:
    """project.dataset.table -> project:dataset.table (Beam format)"""
    p, rest = table.split(".", 1)
    return f"{p}:{rest}"


def job_name(cfg: SourceSettings, run_id: str) -> str:
    return f"prism-{cfg.src.source_type}-{run_id[-12:]}".lower()


def write_manifest(cfg: SourceSettings, run_id, recs, claimed) -> str:
    lines = [json.dumps({"file_id": r.file_id, "attempt_no": claimed[r.file_id],
                         "path": f"gs://{BUCKET}/{r.object_name}"})
             for r in recs if r.file_id in claimed]
    blob_name = f"{cfg.manifest_prefix}{run_id}.jsonl"
    storage.Client(project=PROJECT).bucket(BUCKET).blob(blob_name).upload_from_string("\n".join(lines))
    return f"gs://{BUCKET}/{blob_name}"


def launch_dataflow(cfg: SourceSettings, manifest_uri: str, run_id: str) -> str:
    """Launch the Flex Template. Parameter names must match dataflow_pipeline.py arguments."""
    df = build("dataflow", "v1b3", cache_discovery=False)
    body = {"launchParameter": {
        "jobName": job_name(cfg, run_id),
        "containerSpecGcsPath": cfg.flex_template_gcs_path,
        "parameters": {
            "manifest": manifest_uri,
            "run_id": run_id,
            "source_type": cfg.src.source_type,
            "staging_table": bq_ref(cfg.target.staging_table),
            "reject_table": bq_ref(cfg.reject_table),
            "read_counts_table": bq_ref(cfg.read_counts_table),
            "kms_key_name": cfg.kms_key_name,
            "transform_version": str(TRANSFORM_VERSION),      # approved transformation code (prism_transform_code), chosen once per run
            "transform_sha": TRANSFORM_SHA,
        },
        "environment": cfg.dataflow_env,
    }}
    resp = df.projects().locations().flexTemplates().launch(
        projectId=PROJECT, location=LOCATION, body=body).execute()
    job_id = resp["job"]["id"]
    log.info("launched Dataflow job %s", job_id)
    return job_id


_DF = None


def _dataflow(fresh: bool = False):
    """One Dataflow API client for the whole run (building one per call re-does the credentials step every 10 s). `fresh` rebuilds it."""
    global _DF
    if _DF is None or fresh:
        _DF = build("dataflow", "v1b3", cache_discovery=False)
    return _DF


def get_job_state(job_id: str) -> str:
    for attempt in (0, 1):
        try:
            return _dataflow(fresh=attempt == 1).projects().locations().jobs().get(
                projectId=PROJECT, location=LOCATION, jobId=job_id).execute()["currentState"]
        except Exception:
            if attempt:                                  # a stale connection: one retry with a new client, then give up
                raise


def find_job_by_name(name: str):
    """A run can stop between 'job launched' and 'job id saved'. The job name is derived from the run id,
    so it can be found again among the most recent jobs."""
    df = _dataflow()
    resp = df.projects().locations().jobs().list(
        projectId=PROJECT, location=LOCATION, filter="ALL", pageSize=100).execute()
    for j in resp.get("jobs", []):
        if j.get("name") == name:
            return j["id"]
    return None


class Outcome:
    """Result of waiting for a job. Truthy = the data may be committed. early = the job was still cleaning up (not DONE yet)."""
    def __init__(self, ok: bool, early: bool = False, state: str = None):
        self.ok, self.early, self.state = ok, early, state

    def __bool__(self):
        return self.ok


def _check_due(state: str, now: float, t0: float, last_check: float) -> bool:
    """Is it time to look at the loaded data? While the job RUNs: from READY_AFTER_SECONDS after launch, every READY_EVERY_SECONDS.
    While it is cleaning up (if Dataflow reports that state): at every poll. Other states: never."""
    if state == CLEANING_UP:
        return True
    if state != "JOB_STATE_RUNNING" or now - t0 < READY_AFTER_SECONDS:
        return False
    return now - last_check >= (READY_EVERY_SECONDS if now - t0 < 900 else 60)


def _data_ready(ready, job_id: str, n: int) -> bool:
    """Runs the data check; an error or 'not yet' is False (keep waiting), never an exception."""
    try:
        done = bool(ready())
    except Exception:
        log.exception("job %s: data check #%d failed; waiting", job_id, n)
        return False
    log.info("job %s: data check #%d: %s", job_id, n, "every file is fully loaded" if done else "not complete yet")
    return done


def _note_state(job_id: str, state: str, last: str, t0: float) -> str:
    if state != last:
        log.info("job %s: %s (%.0f s after launch)", job_id, state, time.time() - t0)
    return state


def wait_for_job(tr: FileTracker, job_id: str, run_id: str, source_type: str, poll_s: int = None,
                 track_run: bool = False, also_beat: str = None, ready=None) -> Outcome:
    """Waits until the data can be committed: the job is DONE, or (only if `ready` is given) ready() confirms that every claimed file is fully
    in BigQuery while the job is still running its last steps (Dataflow takes ~2 min to stop the workers after the last write).
    ready() is never trusted blindly: anything else (not yet, an error) keeps waiting, so the worst case is the old behaviour: commit after DONE."""
    poll_s = poll_s or POLL_SECONDS
    t0 = time.time()
    deadline = t0 + MAX_JOB_WAIT_MIN * 60
    last_state, last_beat, last_check, n_checks = None, 0.0, 0.0, 0
    while time.time() < deadline:
        state = get_job_state(job_id)
        last_state = _note_state(job_id, state, last_state, t0)
        if state in TERMINAL:
            log.info("job %s finished: %s", job_id, state)
            return Outcome(state == "JOB_STATE_DONE", state=state)
        if ready is not None and _check_due(state, time.time(), t0, last_check):
            last_check, n_checks = time.time(), n_checks + 1
            if _data_ready(ready, job_id, n_checks):
                log.info("job %s is still %s but its data is complete: committing now (the job's own shutdown is not waited for)", job_id, state)
                return Outcome(True, early=True, state=state)
        if time.time() - last_beat >= HEARTBEAT_SECONDS:
            safe_heartbeat(tr, run_id, source_type, track_run, also_beat)   # keep leases alive while job runs
            last_beat = time.time()
        time.sleep(poll_s)
    log.error("job %s exceeded %s min", job_id, MAX_JOB_WAIT_MIN)
    return Outcome(False, state=last_state)


def finish_job(job_id: str, max_wait_s: int = 900):
    """After an early commit: wait for the job's final state so that it is logged. Never raises and never changes what was committed."""
    end = time.time() + max_wait_s
    try:
        while time.time() < end:
            state = get_job_state(job_id)
            if state in TERMINAL:
                if state == "JOB_STATE_DONE":
                    log.info("job %s ended: %s (after the commit)", job_id, state)
                else:
                    log.error("job %s ended %s AFTER its data was committed. The data was complete and checked; look at the job in the Dataflow console", job_id, state)
                return state
            time.sleep(15)
        log.warning("job %s is still cleaning up after %s s; not waiting any longer", job_id, max_wait_s)
    except Exception:
        log.exception("could not read the final state of job %s", job_id)
    return None


ENV_TO_FLAG = {"tempLocation": "--temp_location", "stagingLocation": "--staging_location",
               "serviceAccountEmail": "--service_account_email",
               "network": "--network", "subnetwork": "--subnetwork",
               "maxWorkers": "--max_num_workers", "kmsKeyName": "--dataflow_kms_key",
               "machineType": "--machine_type"}


def stage_worker_code(source_type: str) -> str:
    """Copies common/*.py + sources/<source>/*.py into one temp folder = what the prism-<source> image contains.
    The pipeline is started from there, and setup.py (from common/) packages that folder for the Dataflow workers."""
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    folders = [os.path.join(root, "common"), os.path.join(root, "sources", source_type.lower())]
    missing = [f for f in folders if not os.path.isdir(f)]
    if missing:
        raise FileNotFoundError(f"cannot stage worker code, folder not found: {missing}")
    stage = tempfile.mkdtemp(prefix="prism_stage_")
    for folder in folders:
        for f in glob.glob(os.path.join(folder, "*.py")):
            shutil.copy(f, stage)
    return stage


class PipelineHandle:
    """Result of starting the pipeline from this machine. Truthy = the data may be committed. If it was returned early (job cleaning up),
    the local process is still running: finish() waits for it, logs how it ended and removes the staged code. It never raises."""
    def __init__(self, ok: bool, early: bool = False, proc=None, here: str = None):
        self.ok, self.early, self._proc, self._here = ok, early, proc, here

    def __bool__(self):
        return self.ok

    def abandon(self):
        """Something failed after an early return: only remove the staged code (the job itself is not touched)."""
        if self._here:
            shutil.rmtree(self._here, ignore_errors=True)
            self._here = None

    def finish(self, max_wait_s: int = 900):
        try:
            if self._proc is not None:
                try:
                    code = self._proc.wait(timeout=max_wait_s)
                    (log.info if code == 0 else log.error)("pipeline process ended with code %s (after the commit)", code)
                except subprocess.TimeoutExpired:
                    log.warning("pipeline process still running after %s s; leaving it", max_wait_s)
        except Exception:
            log.exception("could not wait for the pipeline process")
        finally:
            if self._here:
                shutil.rmtree(self._here, ignore_errors=True)
                self._here = None


def run_pipeline_from_vm(tr: FileTracker, cfg: SourceSettings, manifest_uri: str, run_id: str, track_run: bool = False,
                         ready=None) -> PipelineHandle:
    """Run dataflow_pipeline.py on THIS machine with DataflowRunner (no Flex Template).
    Returns when the job is DONE (process exit code 0) or, if `ready` is given, when the job is cleaning up and ready() confirms the data
    is in BigQuery (early=True; call .finish()). Leases are extended while it runs."""
    here = stage_worker_code(cfg.src.source_type)
    try:
        handle = _run_pipeline_process(tr, cfg, manifest_uri, run_id, here, track_run, ready)
    except BaseException:
        shutil.rmtree(here, ignore_errors=True)
        raise
    if not handle.early:
        handle.finish()                                   # process already ended: only removes the staged code
    return handle


def _run_pipeline_process(tr: FileTracker, cfg: SourceSettings, manifest_uri: str, run_id: str, here: str, track_run: bool = False,
                          ready=None) -> PipelineHandle:
    cmd = [sys.executable, os.path.join(here, "dataflow_pipeline.py"),
           f"--manifest={manifest_uri}", f"--run_id={run_id}",
           f"--source_type={cfg.src.source_type}",
           f"--staging_table={bq_ref(cfg.target.staging_table)}",
           f"--reject_table={bq_ref(cfg.reject_table)}",
           f"--read_counts_table={bq_ref(cfg.read_counts_table)}",
           f"--kms_key_name={cfg.kms_key_name}",
           f"--transform_version={TRANSFORM_VERSION}", f"--transform_sha={TRANSFORM_SHA}",
           "--runner=DataflowRunner", f"--project={PROJECT}", f"--region={LOCATION}",
           f"--job_name={job_name(cfg, run_id)}",
           f"--setup_file={os.path.join(here, 'setup.py')}"]
    for key, flag in ENV_TO_FLAG.items():
        if key in cfg.dataflow_env:
            cmd.append(f"{flag}={cfg.dataflow_env[key]}")
    log.info("starting pipeline: %s", " ".join(cmd))
    proc = subprocess.Popen(cmd, cwd=here)
    t0 = time.time()
    deadline = t0 + MAX_JOB_WAIT_MIN * 60
    job_id, last_state, last_beat, last_check, n_checks = None, None, 0.0, 0.0, 0
    while proc.poll() is None:
        if time.time() > deadline:
            proc.kill()
            log.error("pipeline exceeded %s min, killed local process", MAX_JOB_WAIT_MIN)
            return PipelineHandle(False)
        if time.time() - last_beat >= HEARTBEAT_SECONDS:
            safe_heartbeat(tr, run_id, cfg.src.source_type, track_run)      # track_run: also keeps the prism_runs heartbeat alive
            last_beat = time.time()
        if ready is not None:                                              # look at the job itself, not only at our process
            try:
                job_id = job_id or find_job_by_name(job_name(cfg, run_id))
                if job_id:
                    state = get_job_state(job_id)
                    last_state = _note_state(job_id, state, last_state, t0)
                    if _check_due(state, time.time(), t0, last_check):
                        last_check, n_checks = time.time(), n_checks + 1
                        if _data_ready(ready, job_id, n_checks):
                            log.info("job %s is still %s but its data is complete: committing now (the job's own shutdown is not waited for)", job_id, state)
                            return PipelineHandle(True, early=True, proc=proc, here=here)
                    if state in TERMINAL:
                        ready = None                                       # the process is about to exit: nothing to gain
            except Exception:
                log.exception("could not look at the job state yet; waiting")
        time.sleep(POLL_SECONDS)
    log.info("pipeline process exited with code %s", proc.returncode)
    return PipelineHandle(proc.returncode == 0)


# ---------------------------------------------------------------------- after the job: check, commit, move
def finalise(tr: FileTracker, cfg: SourceSettings, run_id: str, by_id: dict, claimed: dict):
    """Per-file checks (a bad file fails alone), then ONE transaction for the files that passed,
    then registry, then move. Used by normal runs and by recovery of an orphaned run."""
    src, target = cfg.src, cfg.target
    counts = tr.collect_counts(target, claimed)
    ferrs = tr.file_errors(claimed)                       # decoder crashed on the whole file
    passed, failures = [], []
    for fid, rec in by_id.items():
        attempt = claimed[fid]
        read, loaded, rejected = counts.get(fid, (0, 0, 0))
        try:
            if fid in ferrs:
                raise ValueError(ferrs[fid])
            if read == 0 and not cfg.allow_empty_files:
                raise ValueError("no records read - file not read by Dataflow or empty")
            if read != loaded + rejected:
                raise ValueError(f"count mismatch: read={read} loaded={loaded} rejected={rejected}")
            if read and rejected / read > cfg.max_reject_ratio:
                raise ValueError(f"reject ratio {rejected}/{read} above {cfg.max_reject_ratio}")
            passed.append(CommitItem(rec, attempt, read, loaded, rejected))
        except Exception as e:
            failures.append((rec, attempt, f"{type(e).__name__}: {e}"))
            log.error("file %s failed checks: %s", rec.object_name, e)
    if failures:
        tr.mark_failed_batch(target, failures, run_id)

    done = 0
    if passed:
        try:
            committed = set(tr.commit_batch(target, run_id, passed))
        except Exception:
            err = traceback.format_exc()                  # rolled back: detail untouched, retry next run
            tr.mark_failed_batch(target, [(i.rec, i.attempt_no, err) for i in passed], run_id)
            raise
        done = tr.move_files([i.rec for i in passed if i.rec.file_id in committed], src.processed_prefix)

    tr.quarantine_exhausted(src, MAX_ATTEMPTS)
    log.info("run %s finished: committed+moved=%s failed=%s", run_id, done, len(failures))
    return done, len(failures)


# ---------------------------------------------------------------------- vm mode (testing): pipeline started from this machine, run recorded in prism_runs
def run_vm(source_type: str, cfg: SourceSettings, config_version: str = None):
    """Same steps as flex mode, but the Dataflow job is started from THIS machine. The run is recorded in prism_runs exactly like a flex run
    (STARTING > CLAIMED > LAUNCHED > FINALISING > DONE / FAILED), so VM tests show up in the run history and the dashboards, and a flex run of
    the same source stands down while a VM run is alive. If prism_runs cannot be written (table or column missing) the test still runs, without the row."""
    src, target = cfg.src, cfg.target
    run_id = f"{source_type}-{uuid.uuid4().hex[:12]}"
    tr = FileTracker(project=PROJECT, bucket=BUCKET, ctl_dataset=CTL_DATASET, location=LOCATION,
                     kms_key=cfg.kms_key_name)
    tracked = True
    if target.agg_table:
        tr.verify_agg_tables(target)                      # fail before anything is claimed

    def track(**kw):
        nonlocal tracked
        if not tracked:
            return
        try:
            tr.run_update(run_id, source_type, **kw)
        except Exception:
            tracked = False
            log.warning("prism_runs could not be updated; continuing without run tracking", exc_info=True)

    try:
        tr.run_register(run_id, source_type, config_version=config_version)
        tr.run_update(run_id, source_type, transform_version=TRANSFORM_VERSION, transform_sha=TRANSFORM_SHA)
    except Exception:
        tracked = False
        log.warning("prism_runs could not be written; continuing without run tracking", exc_info=True)

    if tracked and cfg.skip_if_running:
        earlier = tr.live_runs_before(source_type, run_id, cfg.orphan_after_min)
        if earlier:
            track(status="ABANDONED", finished=True, note=f"another run of this source is active: {earlier[0]}")
            log.info("run %s: %s is still active, standing down", run_id, earlier[0])
            return

    by_id, claimed, after_commit = {}, {}, None
    try:
        tr.discover(src)
        tr.quarantine_exhausted(src, MAX_ATTEMPTS)
        recs = tr.get_eligible(source_type, MAX_ATTEMPTS, limit=BATCH_FILES)
        claimed = tr.claim_batch(recs, run_id, MAX_ATTEMPTS, LEASE_MIN) if recs else {}      # {file_id: attempt_no}
        by_id = {r.file_id: r for r in recs if r.file_id in claimed}
        if not by_id:
            track(status="DONE", note="nothing to process", finished=True)
            log.info("nothing to process")
            return
        track(status="CLAIMED")
        log.info("run %s claimed %s files", run_id, len(by_id))

        # ---- Dataflow job (whole-job failure: every file goes back to FAILED, nothing in detail)
        manifest_uri = write_manifest(cfg, run_id, recs, claimed)
        track(status="LAUNCHED", manifest_uri=manifest_uri)
        ready = lambda: tr.counts_settled(target, claimed, cfg.allow_empty_files)     # noqa: E731  data complete in BigQuery?
        if cfg.launch_mode == "vm":
            outcome = run_pipeline_from_vm(tr, cfg, manifest_uri, run_id, track_run=tracked, ready=ready)
            if not outcome:
                raise RuntimeError("Dataflow pipeline (vm launch) did not finish successfully")
            if getattr(outcome, "early", False):
                after_commit = outcome.finish
        else:
            job_id = launch_dataflow(cfg, manifest_uri, run_id)
            track(job_id=job_id)
            outcome = wait_for_job(tr, job_id, run_id, cfg.src.source_type, track_run=tracked, ready=ready)
            if not outcome:
                raise RuntimeError(f"Dataflow job {job_id} did not finish successfully")
            if getattr(outcome, "early", False):
                after_commit = lambda: finish_job(job_id)                                # noqa: E731
    except Exception:
        err = traceback.format_exc()                      # whole job failed: nothing reached detail
        if by_id:
            tr.mark_failed_batch(target, [(rec, claimed[fid], err) for fid, rec in by_id.items()], run_id)
        track(status="FAILED", note=err[-500:], finished=True)
        raise
    track(status="FINALISING")
    try:
        finalise(tr, cfg, run_id, by_id, claimed)
    except BaseException:
        abandon = getattr(getattr(after_commit, "__self__", None), "abandon", None)    # an early pipeline handle: remove its staged code
        if abandon:
            abandon()
        raise
    track(status="DONE", finished=True)
    if after_commit:                                      # early commit: the data is in and the run is DONE; now only log how the job ends
        after_commit()


# ---------------------------------------------------------------------- flex mode (Cloud Run, no VM)
def recover_orphans(tr: FileTracker, cfg: SourceSettings, my_run_id: str):
    """Finish runs that stopped without finishing. Runs BEFORE this run claims anything, so their files
    (still leased to the old run id) are not taken by a new batch. One adopter per orphan (atomic)."""
    st = cfg.src.source_type
    for o in tr.find_orphan_runs(st, my_run_id, cfg.orphan_after_min):
        if not tr.claim_orphan(o.run_id, st, o.status, my_run_id):
            continue                                       # another run adopted it first
        log.warning("adopting orphaned run %s (status %s, job %s)", o.run_id, o.status, o.job_id)
        try:
            recs, claimed = tr.claimed_by_run(st, o.run_id)
            by_id = {r.file_id: r for r in recs}
            if not by_id:
                tr.run_update(o.run_id, st, status="DONE", note=f"adopted by {my_run_id}: no files left", finished=True)
                continue
            job_id = o.job_id or find_job_by_name(job_name(cfg, o.run_id))
            if not job_id:                                 # nothing was launched: give the files back
                n = tr.release_claims(st, o.run_id)
                tr.run_update(o.run_id, st, status="ABANDONED", finished=True,
                              note=f"no Dataflow job found; released {n} files (adopted by {my_run_id})")
                continue
            state = get_job_state(job_id)
            ok = (state == "JOB_STATE_DONE") if state in TERMINAL else \
                wait_for_job(tr, job_id, o.run_id, st, track_run=True, also_beat=my_run_id)
            if not ok:
                err = f"orphaned Dataflow job {job_id} did not finish successfully (state {state})"
                tr.mark_failed_batch(cfg.target, [(rec, claimed[fid], err) for fid, rec in by_id.items()], o.run_id)
                tr.run_update(o.run_id, st, status="FAILED", note=err, finished=True)
                continue
            tr.run_update(o.run_id, st, status="FINALISING")
            finalise(tr, cfg, o.run_id, by_id, claimed)
            tr.run_update(o.run_id, st, status="DONE", note=f"finished by {my_run_id}", finished=True)
        except Shutdown:
            tr.run_update(o.run_id, st, status="ORPHANED", note=f"adopter {my_run_id} shut down")
            raise
        except Exception:
            log.exception("recovery of %s failed", o.run_id)
            tr.run_update(o.run_id, st, status="FAILED", note=traceback.format_exc()[-500:], finished=True)


def run_flex(source_type: str, cfg: SourceSettings, config_version: str = None):
    src, target = cfg.src, cfg.target
    run_id = f"{source_type}-{uuid.uuid4().hex[:12]}"
    tr = FileTracker(project=PROJECT, bucket=BUCKET, ctl_dataset=CTL_DATASET, location=LOCATION,
                     kms_key=cfg.kms_key_name)
    signal.signal(signal.SIGTERM, _raise_shutdown)         # Cloud Run sends SIGTERM, then ~10 s to stop
    if target.agg_table:
        tr.verify_agg_tables(target)                      # fail before anything is claimed
    tr.run_register(run_id, source_type, config_version=config_version)
    tr.run_update(run_id, source_type, transform_version=TRANSFORM_VERSION, transform_sha=TRANSFORM_SHA)     # which logic this run uses
    by_id, claimed, committed, early_job = {}, {}, False, None
    try:
        if cfg.skip_if_running:
            earlier = tr.live_runs_before(source_type, run_id, cfg.orphan_after_min)
            if earlier:
                tr.run_update(run_id, source_type, status="ABANDONED", finished=True,
                              note=f"another run of this source is active: {earlier[0]}")
                log.info("run %s: %s is still active, standing down", run_id, earlier[0])
                return
        recover_orphans(tr, cfg, run_id)
        tr.discover(src)
        tr.run_update(run_id, source_type)                 # heartbeat: discovery can be slow
        tr.quarantine_exhausted(src, MAX_ATTEMPTS)
        recs = tr.get_eligible(source_type, MAX_ATTEMPTS, limit=BATCH_FILES)
        claimed = tr.claim_batch(recs, run_id, MAX_ATTEMPTS, LEASE_MIN) if recs else {}
        by_id = {r.file_id: r for r in recs if r.file_id in claimed}
        if not by_id:
            tr.run_update(run_id, source_type, status="DONE", note="nothing to process", finished=True)
            log.info("nothing to process")
            return
        tr.run_update(run_id, source_type, status="CLAIMED")
        log.info("run %s claimed %s files", run_id, len(by_id))

        manifest_uri = write_manifest(cfg, run_id, recs, claimed)
        job_id = launch_dataflow(cfg, manifest_uri, run_id)
        tr.run_update(run_id, source_type, status="LAUNCHED", job_id=job_id, manifest_uri=manifest_uri)
        outcome = wait_for_job(tr, job_id, run_id, source_type, track_run=True,
                               ready=lambda: tr.counts_settled(target, claimed, cfg.allow_empty_files))   # data complete in BigQuery?
        if not outcome:
            raise RuntimeError(f"Dataflow job {job_id} did not finish successfully")

        tr.run_update(run_id, source_type, status="FINALISING")
        finalise(tr, cfg, run_id, by_id, claimed)
        tr.run_update(run_id, source_type, status="DONE", finished=True)
        committed = True
        if getattr(outcome, "early", False):              # early commit: the run is DONE; now only log how the job ends
            finish_job(job_id)
    except Shutdown:
        if committed:                                     # everything is committed and recorded: a SIGTERM now changes nothing
            log.warning("SIGTERM after the commit: run %s is complete", run_id)
            return
        # Never mark files failed and never cancel the job. With claimed files the run becomes ORPHANED
        # at once (the next run decides: job found -> finish it, none -> release the files).
        log.warning("SIGTERM: run %s marked ORPHANED", run_id)
        try:
            if by_id:
                tr.run_update(run_id, source_type, status="ORPHANED",
                              note="shutdown (SIGTERM); the next run finishes it")
            else:
                tr.run_update(run_id, source_type, status="ABANDONED", note="shutdown before claiming", finished=True)
        except BaseException:
            log.exception("could not record shutdown; the run will be treated as orphaned after the heartbeat times out")
    except Exception:
        err = traceback.format_exc()
        if by_id:                                          # guarded by status/claimed_by: finished files are untouched
            tr.mark_failed_batch(target, [(rec, claimed[fid], err) for fid, rec in by_id.items()], run_id)
        tr.run_update(run_id, source_type, status="FAILED", note=err[-500:], finished=True)
        raise


def resolve_transform(source_type: str):
    """(version, sha256) of the CURRENT approved transformation code of this source (edited and approved in the GUI).
    Chosen once per run and passed to the job, so every worker of the job runs exactly this code."""
    row = TransformTable(SimpleBq(PROJECT, LOCATION, KMS_KEY), PROJECT, CTL_DATASET).require_current(source_type)
    log.info("transformation code %s v%s (sha %s), approved by %s", source_type, row["version"], row["code_sha256"][:12], row["approved_by"])
    return row["version"], row["code_sha256"]


def _resolve(source_type: str):
    """Current configuration of this source from the tables. No default values: an empty column stops the run.
    The table decides which sources exist; config.py SOURCES is not consulted."""
    store = cs.ConfigStore(cs.BqHelper(PROJECT, LOCATION, KMS_KEY), PROJECT, CTL_DATASET)
    return store.resolve(source_type, KMS_KEY)


def _resolve_agg(source_type: str):
    """The aggregation definition of this source (None = not aggregated)."""
    store = cs.ConfigStore(cs.BqHelper(PROJECT, LOCATION, KMS_KEY), PROJECT, CTL_DATASET)
    return store.latest_agg(source_type)


def with_aggregation(cfg: SourceSettings, source_type: str) -> SourceSettings:
    """Switches the aggregate update on in the commit when the source has an aggregation definition."""
    import agg_logic as al
    ag = _resolve_agg(source_type)
    if not ag:
        return cfg
    agg_t, ready_t = al.table_names(cfg.target.detail_table, source_type)
    log.info("aggregation on: %s (since %s)", agg_t, ag["active_from"])
    return dataclasses.replace(cfg, target=dataclasses.replace(cfg.target, agg=al.validate(ag["definition"]), agg_table=agg_t,
                                                               readiness_table=ready_t, agg_since=ag["active_from"]))


def run(source_type: str, launch_mode: str = "flex"):
    global MAX_ATTEMPTS, BATCH_FILES, LEASE_MIN, MAX_JOB_WAIT_MIN
    res = _resolve(source_type)
    if not res.enabled:
        log.warning("source %s is disabled in the configuration table; nothing to do", source_type)
        return
    g = res.globals
    MAX_ATTEMPTS, BATCH_FILES, LEASE_MIN, MAX_JOB_WAIT_MIN = (
        g["MAX_ATTEMPTS"], g["BATCH_FILES"], g["LEASE_MIN"], g["MAX_JOB_WAIT_MIN"])
    cfg = with_aggregation(dataclasses.replace(res.settings, launch_mode=launch_mode), source_type)
    log.info("configuration version %s, launch mode %s", res.version, launch_mode)
    global TRANSFORM_VERSION, TRANSFORM_SHA
    TRANSFORM_VERSION, TRANSFORM_SHA = resolve_transform(source_type)      # stops here, before anything is claimed, if no code is approved
    if launch_mode == "flex":
        run_flex(source_type, cfg, res.version)
    else:
        run_vm(source_type, cfg, res.version)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("source")
    ap.add_argument("--launch-mode", choices=["vm", "flex"], default="flex",
                    help="vm = pipeline as a local process (testing); flex = Flex Template (Cloud Run)")
    a = ap.parse_args()
    try:
        run(a.source, a.launch_mode)
    except cs.ConfigError as e:
        log.error("%s", e)
        sys.exit(2)
