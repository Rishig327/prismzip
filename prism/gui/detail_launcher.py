"""
detail_launcher.py - starts the Detail Recon worker when a request is queued, so nothing has to run (or be paid for) while nobody is using Detail Recon.

The GUI only QUEUES a request. This module is the `after_submit` hook: right after the QUEUED row is written it starts ONE short-lived worker
(`recon_runner.py detail-worker`), which claims the queued requests, runs them and exits when the queue is empty. Starting extra workers is harmless:
a request is claimed with one atomic UPDATE, so two workers never run the same request.

NOTHING NEEDS TO BE CONFIGURED: the mode is detected (Cloud Run -> job, anything else -> child process). PRISM_DETAIL_LAUNCH only overrides it
(auto = default, cloudrun, subprocess, off = never start one; a scheduled `detail-worker` must then do the work):
  cloudrun     execute a Cloud Run Job. PRISM_DETAIL_JOB = job name or full path projects/P/locations/L/jobs/NAME (the job's command:
               python orchestrator/recon_runner.py detail-worker). Needs run.jobs.run on that job for the GUI service account.
  subprocess   run `python orchestrator/recon_runner.py detail-worker` on the same machine (VM). PRISM_DETAIL_PYTHON / PRISM_DETAIL_RUNNER override
               the interpreter and script path. At most one such process per GUI process at a time.
A failure to start is logged and never shown as an error: the request stays QUEUED and is picked up by the next worker (or by the safety-net schedule).
"""
import logging
import os
import subprocess
import sys

log = logging.getLogger("prism.detail.launch")
RUN_URL = "https://run.googleapis.com/v2/{job}:run"


def _job_path(name: str, project: str, location: str) -> str:
    return name if name.startswith("projects/") else f"projects/{project}/locations/{location}/jobs/{name}"


def cloudrun_launcher(job: str, project: str, location: str, session=None, timeout: int = 10):
    path = _job_path(job, project, location)

    def launch():
        s = session
        if s is None:
            import google.auth
            from google.auth.transport.requests import AuthorizedSession
            creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
            s = AuthorizedSession(creds)
        r = s.post(RUN_URL.format(job=path), json={}, timeout=timeout)
        if r.status_code >= 300:
            raise RuntimeError(f"Cloud Run job start failed: HTTP {r.status_code} {r.text[:300]}")
        log.info("detail worker job started: %s", path)
    return launch


def subprocess_launcher(python: str = None, runner: str = None, popen=subprocess.Popen):
    here = os.path.dirname(os.path.abspath(__file__))
    python = python or sys.executable
    runner = runner or os.path.join(here, "..", "orchestrator", "recon_runner.py")
    state = {"p": None}

    def launch():
        p = state["p"]
        if p is not None and p.poll() is None:
            return                                           # one is already running; it will also pick up this request (it loops until the queue is empty)
        state["p"] = popen([python, runner, "detail-worker"], stdout=subprocess.DEVNULL, stderr=None, start_new_session=True)
        log.info("detail worker started (pid %s)", state["p"].pid)
    return launch


DEFAULT_JOB = "prism-detail-worker"


def detect_mode(env) -> str:
    """Where is the GUI running? Cloud Run sets K_SERVICE (and K_REVISION) in every container; anywhere else (VM, Cloud Shell, laptop) it is a plain process."""
    return "cloudrun" if env.get("K_SERVICE") else "subprocess"


def from_env(env=None, project: str = "", location: str = "europe-west2"):
    """The after_submit hook, wrapped so it can never raise; None when disabled. With nothing configured the mode is detected (see detect_mode):
    Cloud Run -> execute the job PRISM_DETAIL_JOB (default `prism-detail-worker`); otherwise -> start recon_runner.py detail-worker as a child process.
    PRISM_DETAIL_LAUNCH=off disables it (a scheduled worker then does the work); cloudrun / subprocess force a mode."""
    env = os.environ if env is None else env
    mode = (env.get("PRISM_DETAIL_LAUNCH") or "auto").strip().lower()
    if mode == "off":
        return None
    if mode == "auto":
        mode = detect_mode(env)
    if mode == "cloudrun":
        inner = cloudrun_launcher(env.get("PRISM_DETAIL_JOB") or DEFAULT_JOB, project, env.get("PRISM_LOCATION", location))
    elif mode == "subprocess":
        runner = env.get("PRISM_DETAIL_RUNNER") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "orchestrator", "recon_runner.py")
        if not os.path.exists(runner):
            log.warning("detail worker not started on demand: %s not found (set PRISM_DETAIL_RUNNER, or schedule detail-worker)", runner)
            return None
        inner = subprocess_launcher(env.get("PRISM_DETAIL_PYTHON"), runner)
    else:
        raise RuntimeError(f"PRISM_DETAIL_LAUNCH must be auto, cloudrun, subprocess or off, not {mode!r}")

    def safe():
        try:
            inner()
        except Exception:
            log.exception("could not start the detail worker; the request stays queued")
    return safe
