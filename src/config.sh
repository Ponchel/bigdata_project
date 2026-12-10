#!/usr/bin/env bash
# Shared configuration for every script of the project.
# Usage: `source src/config.sh` from the repository root. Every value can be overridden
# by exporting the variable before sourcing, e.g. `YEARS="2022 2023 2024" source src/config.sh`.

# --- Dataset scope -----------------------------------------------------------------------
export COMMUNE_INSEE="${COMMUNE_INSEE:-94080}"          # INSEE code of the commune (94080 = Vincennes)
if [[ "$COMMUNE_INSEE" == 97* ]]; then                  # overseas departments use 3 characters
  export DEP="${DEP:-${COMMUNE_INSEE:0:3}}"
else
  export DEP="${DEP:-${COMMUNE_INSEE:0:2}}"
fi
export YEARS="${YEARS:-2021 2022 2023 2024 2025}"
export DVF_BASE_URL="${DVF_BASE_URL:-https://files.data.gouv.fr/geo-dvf/latest/csv}"

# Size guard required by the project rules: total raw size between 1 MiB and 5 MB
export RAW_MIN_BYTES="${RAW_MIN_BYTES:-1048576}"
export RAW_MAX_BYTES="${RAW_MAX_BYTES:-5000000}"

# --- Storage -------------------------------------------------------------------------------
# On Onyxia the personal bucket is named after the namespace (user-<username>).
export BUCKET="${BUCKET:-${KUBERNETES_NAMESPACE:-}}"
export PROJECT_PREFIX="${PROJECT_PREFIX:-bigdata_project}"
# DATA_ROOT can also be a local directory (used for offline tests), e.g. DATA_ROOT=/tmp/dvf
export DATA_ROOT="${DATA_ROOT:-s3://${BUCKET}/${PROJECT_PREFIX}}"
export AWS_PROFILE_NAME="${AWS_PROFILE_NAME:-default}"

# --- Local working directories (git-ignored) -------------------------------------------------
export LOCAL_RAW_DIR="${LOCAL_RAW_DIR:-data/raw}"
export OUT_DIR="${OUT_DIR:-out}"
export DBT_DUCKDB_PATH="${DBT_DUCKDB_PATH:-src/dbt_dvf/dvf.duckdb}"

# --- Helpers -------------------------------------------------------------------------------
log() {
  echo "[$(date '+%Y-%m-%d %H:%M:%S %Z')] [ns=${KUBERNETES_NAMESPACE:-local}] $*"
}

banner() {
  echo "=========================================================================="
  echo " STEP      : $1"
  echo " Namespace : ${KUBERNETES_NAMESPACE:-<not on Onyxia>}"
  echo " Date      : $(date '+%Y-%m-%d %H:%M:%S %Z')"
  echo " DATA_ROOT : ${DATA_ROOT}"
  echo "=========================================================================="
}

is_s3() { [[ "$DATA_ROOT" == s3://* ]]; }

if is_s3 && [[ -z "$BUCKET" ]]; then
  echo "ERROR: BUCKET is empty. On Onyxia KUBERNETES_NAMESPACE should be set; otherwise export BUCKET or DATA_ROOT." >&2
  return 1 2>/dev/null || exit 1
fi

# Onyxia can start a service without ~/.aws/config (seen after a pod restart): rebuild the profile
# from the temporary credentials the service exposes as environment variables, so that every
# `aws --profile "$AWS_PROFILE_NAME"` call keeps working. Nothing is printed, no secret is stored in git.
if is_s3 && command -v aws >/dev/null 2>&1 && [[ -n "${AWS_ACCESS_KEY_ID:-}" ]] \
   && ! aws configure list-profiles 2>/dev/null | grep -qx "$AWS_PROFILE_NAME"; then
  aws configure set aws_access_key_id "$AWS_ACCESS_KEY_ID" --profile "$AWS_PROFILE_NAME"
  aws configure set aws_secret_access_key "$AWS_SECRET_ACCESS_KEY" --profile "$AWS_PROFILE_NAME"
  if [[ -n "${AWS_SESSION_TOKEN:-}" ]]; then aws configure set aws_session_token "$AWS_SESSION_TOKEN" --profile "$AWS_PROFILE_NAME"; fi
  aws configure set region "${AWS_DEFAULT_REGION:-us-east-1}" --profile "$AWS_PROFILE_NAME"
  if [[ -n "${AWS_ENDPOINT_URL:-}" ]]; then aws configure set endpoint_url "$AWS_ENDPOINT_URL" --profile "$AWS_PROFILE_NAME"; fi
  aws configure set s3.addressing_style path --profile "$AWS_PROFILE_NAME"
  log "AWS profile '$AWS_PROFILE_NAME' was missing: rebuilt from the Onyxia environment variables"
fi
