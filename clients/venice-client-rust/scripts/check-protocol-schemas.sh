#!/usr/bin/env bash
#
# Checks the Venice protocol schemas this crate embeds against the Java sources they copy: every
# file in resources/schema must be byte-identical to its source in this repository, and every file
# must have a listed source.

set -euo pipefail

crate_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
repo_root="$(cd "${crate_dir}/../.." && pwd)"
schema_dir="${crate_dir}/resources/schema"
common_avro="${repo_root}/internal/venice-common/src/main/resources/avro"
client_common_avro="${repo_root}/internal/venice-client-common/src/main/resources/avro"

# embedded file name -> source path
sources=(
  "MetadataResponseRecordV2.avsc=${common_avro}/MetadataResponseRecord/v2/MetadataResponseRecord.avsc"
  "MetadataResponseRecordV3.avsc=${common_avro}/MetadataResponseRecord/v3/MetadataResponseRecord.avsc"
  "MetadataResponseRecordV4.avsc=${common_avro}/MetadataResponseRecord/v4/MetadataResponseRecord.avsc"
  "MetadataResponseRecordV5.avsc=${common_avro}/MetadataResponseRecord/v5/MetadataResponseRecord.avsc"
  "MetadataResponseRecordV6.avsc=${common_avro}/MetadataResponseRecord/v6/MetadataResponseRecord.avsc"
  "MultiGetResponseRecordV1.avsc=${client_common_avro}/MultiGetResponseRecordV1.avsc"
  "MultiGetRouterRequestKeyV1.avsc=${client_common_avro}/MultiGetRouterRequestKeyV1.avsc"
  "ComputeRequestV3.avsc=${client_common_avro}/ComputeRequestV3.avsc"
  "ComputeResponseRecordV1.avsc=${client_common_avro}/ComputeResponseRecordV1.avsc"
  "ComputeRouterRequestKeyV1.avsc=${client_common_avro}/ComputeRouterRequestKeyV1.avsc"
  "StreamingFooterRecordV1.avsc=${client_common_avro}/StreamingFooterRecordV1.avsc"
)

status=0
listed=" "
for entry in "${sources[@]}"; do
  name="${entry%%=*}"
  source="${entry#*=}"
  listed="${listed}${name} "
  if [[ ! -f "${source}" ]]; then
    echo "ERROR: source of ${name} not found: ${source#"${repo_root}"/}"
    status=1
  elif ! cmp -s "${schema_dir}/${name}" "${source}"; then
    echo "ERROR: resources/schema/${name} differs from ${source#"${repo_root}"/}"
    status=1
  fi
done

for path in "${schema_dir}"/*.avsc; do
  name="$(basename "${path}")"
  if [[ "${listed}" != *" ${name} "* ]]; then
    echo "ERROR: resources/schema/${name} has no source listed in $(basename "$0")"
    status=1
  fi
done

if [[ "${status}" -eq 0 ]]; then
  echo "Protocol schemas match their sources."
fi
exit "${status}"
