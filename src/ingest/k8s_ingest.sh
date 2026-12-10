#!/usr/bin/env bash
# Runs the bronze ingestion as a Kubernetes Job (option B). Requires kubectl rights in the
# namespace (`kubectl auth can-i create jobs` must answer yes, as in the S3 lab).
# Idempotent: the previous Job, ConfigMap and Secret are deleted before being recreated.
set -euo pipefail
cd "$(dirname "$0")/../.."
source src/config.sh
is_s3 || { echo "ERROR: option B needs an s3:// DATA_ROOT" >&2; exit 1; }

S3_ENDPOINT_URL=$(aws configure get endpoint_url --profile "$AWS_PROFILE_NAME" || echo "https://$AWS_S3_ENDPOINT")
REGION=$(aws configure get region --profile "$AWS_PROFILE_NAME" || echo "us-east-1")

banner "k8s bronze ingestion Job"
kubectl delete job dvf-ingest-bronze --ignore-not-found
kubectl delete configmap dvf-ingest-config --ignore-not-found
kubectl delete secret s3-credentials-dvf --ignore-not-found

kubectl create configmap dvf-ingest-config \
  --from-literal=COMMUNE_INSEE="$COMMUNE_INSEE" \
  --from-literal=DEP="$DEP" \
  --from-literal=YEARS="$YEARS" \
  --from-literal=DVF_BASE_URL="$DVF_BASE_URL" \
  --from-literal=RAW_MIN_BYTES="$RAW_MIN_BYTES" \
  --from-literal=RAW_MAX_BYTES="$RAW_MAX_BYTES" \
  --from-literal=BRONZE_URI="$DATA_ROOT/bronze" \
  --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" \
  --from-literal=AWS_DEFAULT_REGION="$REGION"

# Temporary Onyxia credentials -> Secret, never printed (same pattern as the S3 lab)
aws configure export-credentials --profile "$AWS_PROFILE_NAME" --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > s3.env
kubectl create secret generic s3-credentials-dvf --from-env-file=s3.env
rm -f s3.env

kubectl apply -f k8s/job-ingest-bronze.yaml
if ! kubectl wait --for=condition=complete job/dvf-ingest-bronze --timeout=300s; then
  kubectl describe job dvf-ingest-bronze
  kubectl logs job/dvf-ingest-bronze --all-containers=true || true
  exit 1
fi

# Read the logs of the pod that succeeded: a Job can leave a second pod behind (e.g. still initializing),
# and `kubectl logs job/...` may pick that one and fail.
POD=$(kubectl get pods -l job-name=dvf-ingest-bronze --field-selector=status.phase=Succeeded -o name | head -1)
log "--- logs of initContainer download ($POD) ---"
kubectl logs "$POD" -c download || true
log "--- logs of container upload ($POD) ---"
kubectl logs "$POD" -c upload || true
kubectl get job,pods -l app=bigdata-project -o wide

# The credentials are temporary, the Secret is removed once the Job is done
kubectl delete secret s3-credentials-dvf
log "k8s ingestion done."
