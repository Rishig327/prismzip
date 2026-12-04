# prism-orchestrator: orchestrator + recon + config_admin for Cloud Run jobs. Independent of the Dataflow images.
# No Apache Beam here: in flex mode this program only calls the Dataflow API.
# The image content is this folder plus ONE shared file, common/prism_settings.py (project, dataset, KMS key).
#   docker build -f orchestrator/Dockerfile -t <REPO>/prism-orchestrator:<TAG> .
FROM python:3.12-slim

WORKDIR /app
COPY orchestrator/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY orchestrator/*.py common/prism_settings.py common/transform_store.py ./

ENV PYTHONUNBUFFERED=1
# The job passes the program and its argument:  --args=run_prism_batch.py,PGW   or   --args=recon_runner.py,run
ENTRYPOINT ["python"]
CMD ["run_prism_batch.py"]
