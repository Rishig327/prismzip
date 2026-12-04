# prism-pgw: Flex Template image of the PGW source = prism-common + everything in sources/pgw/.
# setup.py (from prism-common) packages every module found in /template for the workers, so copying the PGW modules
# here is all that is needed.
#   docker build -f sources/pgw/Dockerfile --build-arg COMMON_IMAGE=<REPO>/prism-common:<TAG> -t <REPO>/prism-pgw:<TAG> .
ARG COMMON_IMAGE
FROM ${COMMON_IMAGE}

COPY sources/pgw/requirements.txt /template/requirements_pgw.txt
RUN pip install --no-cache-dir -r /template/requirements_pgw.txt

COPY sources/pgw/*.py /template/
