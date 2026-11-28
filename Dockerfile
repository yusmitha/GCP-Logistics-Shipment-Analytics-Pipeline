# Dataflow Flex Template launcher image for the batch pipeline.
# Built and registered by scripts/build_flex_template.ps1 (or the CI deploy job):
#   gcloud builds submit --tag us-central1-docker.pkg.dev/PROJECT/dataflow/shipments-batch:latest .
#   gcloud dataflow flex-template build gs://PROJECT-dataflow/templates/shipments_batch.json \
#       --image us-central1-docker.pkg.dev/PROJECT/dataflow/shipments-batch:latest \
#       --sdk-language PYTHON --metadata-file pipelines/batch/metadata.json
FROM gcr.io/dataflow-templates-base/python311-template-launcher-base

ARG WORKDIR=/template
WORKDIR ${WORKDIR}

COPY requirements.txt setup.py ./
COPY pipelines ./pipelines

ENV FLEX_TEMPLATE_PYTHON_PY_FILE="${WORKDIR}/pipelines/batch/shipments_batch_pipeline.py"
ENV FLEX_TEMPLATE_PYTHON_SETUP_FILE="${WORKDIR}/setup.py"

# Install once in the launcher so job submission is fast; workers install via setup.py.
RUN pip install --no-cache-dir --upgrade pip \
 && pip install --no-cache-dir -r requirements.txt \
 && pip install --no-cache-dir -e .
