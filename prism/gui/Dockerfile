# prism-gui: the PRISM web GUI (Flask + gunicorn) for Cloud Run. Independent of the Dataflow images.
# Image = gui/ + files shared with other images: orchestrator/config_store.py, orchestrator/recon_logic.py + detail_recon.py (reconciliation rules and the
# Detail Recon service, pure Python), common/prism_settings.py, common/transform_store.py and the
# detail-table schema of each source (sources/*/<source>_schema.py, read by the code validator)
#   docker build -f gui/Dockerfile -t <REPO>/prism-gui:<TAG> .
FROM python:3.12-slim

WORKDIR /app
COPY gui/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY gui/*.py orchestrator/config_store.py orchestrator/recon_logic.py orchestrator/detail_recon.py common/prism_settings.py common/transform_store.py ./
COPY sources/*/*_schema.py ./
COPY gui/templates ./templates
COPY gui/static ./static

RUN useradd --create-home prism && chown -R prism /app
USER prism
ENV PYTHONUNBUFFERED=1 PORT=8080
# PRISM_GUI_SECRET_KEY (>= 32 random characters) must come from Secret Manager, see docs/DEPLOY_GUI.md
CMD exec gunicorn --bind :$PORT --workers 2 --threads 4 --timeout 60 "app:create_production_app()"
