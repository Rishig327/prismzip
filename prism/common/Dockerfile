# prism-common: BASE image of every Dataflow source image (Flex Template launcher + shared worker code).
# The image content IS this folder: every common/*.py is copied. It contains NO source plugin, so it is not run on
# its own; each source image (sources/<source>/Dockerfile) is built FROM it and adds that source's folder.
#   build context = project root:   docker build -f common/Dockerfile -t <REPO>/prism-common:<TAG> .
FROM gcr.io/dataflow-templates-base/python3-template-launcher-base

WORKDIR /template
COPY common/requirements.txt /template/requirements.txt
COPY common/*.py /template/

ENV FLEX_TEMPLATE_PYTHON_PY_FILE=/template/dataflow_pipeline.py
ENV FLEX_TEMPLATE_PYTHON_SETUP_FILE=/template/setup.py
ENV FLEX_TEMPLATE_PYTHON_REQUIREMENTS_FILE=/template/requirements.txt

RUN pip install --no-cache-dir -r /template/requirements.txt
