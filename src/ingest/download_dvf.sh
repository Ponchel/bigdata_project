#!/usr/bin/env bash
# Bronze ingestion (option A, from the Onyxia VSCode service).
# Downloads the geo-DVF CSV files of one commune for several years, writes a manifest
# (URL, size, line count, sha256, download time), checks the 1-5 MB size rule, then uploads
# the files unchanged to the bronze layer: $DATA_ROOT/bronze/dvf/ and $DATA_ROOT/bronze/_manifest/.
# Idempotent: re-running replaces the bronze files (sync --delete on the dvf_*.csv keys only).
set -euo pipefail
cd "$(dirname "$0")/../.."
source src/config.sh

mkdir -p "$LOCAL_RAW_DIR"
rm -f "$LOCAL_RAW_DIR"/dvf_*.csv
manifest="$LOCAL_RAW_DIR/manifest.csv"
echo "file,url,bytes,data_lines,sha256,downloaded_utc" > "$manifest"

for year in $YEARS; do
  url="$DVF_BASE_URL/$year/communes/$DEP/$COMMUNE_INSEE.csv"
  file="dvf_${COMMUNE_INSEE}_${year}.csv"
  log "Downloading $url"
  if curl -fsSL --retry 3 --retry-delay 2 -o "$LOCAL_RAW_DIR/$file.part" "$url"; then
    mv "$LOCAL_RAW_DIR/$file.part" "$LOCAL_RAW_DIR/$file"
    bytes=$(wc -c < "$LOCAL_RAW_DIR/$file" | tr -d ' ')
    lines=$(( $(wc -l < "$LOCAL_RAW_DIR/$file") - 1 ))
    sha=$(sha256sum "$LOCAL_RAW_DIR/$file" | cut -d' ' -f1)
    echo "$file,$url,$bytes,$lines,$sha,$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$manifest"
    log "  -> $file: $bytes bytes, $lines data lines"
  else
    rm -f "$LOCAL_RAW_DIR/$file.part"
    log "  WARNING: $year not available at $url (skipped)"
  fi
done

column -s, -t < "$manifest" 2>/dev/null || cat "$manifest"
total=$(awk -F, 'NR>1 {s+=$3} END {print s+0}' "$manifest")
log "Total raw size: $total bytes ($(awk "BEGIN {printf \"%.2f\", $total/1000000}") MB)"

if (( total < RAW_MIN_BYTES || total > RAW_MAX_BYTES )); then
  if [[ "${FORCE:-0}" != "1" ]]; then
    log "ERROR: raw size outside [$RAW_MIN_BYTES, $RAW_MAX_BYTES] bytes."
    log "Adjust YEARS or COMMUNE_INSEE (see README), or set FORCE=1 to bypass."
    exit 1
  fi
  log "WARNING: size rule bypassed with FORCE=1"
fi

if is_s3; then
  log "Uploading to $DATA_ROOT/bronze/"
  aws s3 --profile "$AWS_PROFILE_NAME" sync "$LOCAL_RAW_DIR/" "$DATA_ROOT/bronze/dvf/" \
    --delete --exclude "*" --include "dvf_*.csv"
  aws s3 --profile "$AWS_PROFILE_NAME" cp "$manifest" "$DATA_ROOT/bronze/_manifest/manifest.csv"
  aws s3 --profile "$AWS_PROFILE_NAME" ls "$DATA_ROOT/bronze/" --recursive --human-readable --summarize
else
  log "Copying to local DATA_ROOT $DATA_ROOT/bronze/"
  mkdir -p "$DATA_ROOT/bronze/dvf" "$DATA_ROOT/bronze/_manifest"
  rm -f "$DATA_ROOT"/bronze/dvf/dvf_*.csv
  cp "$LOCAL_RAW_DIR"/dvf_*.csv "$DATA_ROOT/bronze/dvf/"
  cp "$manifest" "$DATA_ROOT/bronze/_manifest/manifest.csv"
  ls -l "$DATA_ROOT/bronze/dvf/"
fi
log "Bronze ingestion done."
