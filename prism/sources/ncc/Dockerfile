# prism-ncc: Flex Template image of the ncc source = prism-common + everything in sources/ncc/.
# setup.py (from prism-common) packages every module found in /template for the workers, so copying the ncc modules
# here is all that is needed.
#   docker build -f sources/ncc/Dockerfile --build-arg COMMON_IMAGE=<REPO>/prism-common:<TAG> -t <REPO>/prism-ncc:<TAG> .
ARG COMMON_IMAGE
FROM ${COMMON_IMAGE}

COPY sources/ncc/requirements.txt /template/requirements_ncc.txt
RUN pip install --no-cache-dir -r /template/requirements_ncc.txt

COPY sources/ncc/*.py /template/
