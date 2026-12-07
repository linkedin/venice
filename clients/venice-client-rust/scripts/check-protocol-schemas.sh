#!/usr/bin/env bash
#
# Checks the Venice protocol schemas this crate embeds against the Java sources they copy.
#
# 1. Every file in resources/schema must be byte-identical to its source in this repository,
#    and every file must have a listed source.
# 2. The client decodes a MetadataResponseRecord newer than the newest one it embeds with that
#    newest schema. Avro binary carries no field tags, so this is only correct while every newer
#    version equals the embedded one plus fields appended at the end of the top-level record.
#    Fail if a newer version breaks that, so the protocol change and the client change land together.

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
  "MultiGetResponseRecordV1.avsc=${client_common_avro}/MultiGetResponseRecordV1.avsc"
  "MultiGetRouterRequestKeyV1.avsc=${client_common_avro}/MultiGetRouterRequestKeyV1.avsc"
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

python3 - "${schema_dir}" "${common_avro}/MetadataResponseRecord" <<'PY' || status=1
import json
import pathlib
import re
import sys

schema_dir, versions_dir = map(pathlib.Path, sys.argv[1:])

def strip_docs(node):
    if isinstance(node, dict):
        return {k: strip_docs(v) for k, v in node.items() if k != "doc"}
    if isinstance(node, list):
        return [strip_docs(v) for v in node]
    return node

embedded = {
    int(m.group(1)): p
    for p in schema_dir.glob("MetadataResponseRecordV*.avsc")
    if (m := re.fullmatch(r"MetadataResponseRecordV(\d+)\.avsc", p.name))
}
newest = max(embedded)
base = strip_docs(json.loads(embedded[newest].read_text()))
base_fields = base["fields"]

failed = False
for version_dir in sorted(versions_dir.glob("v*"), key=lambda p: int(p.name[1:])):
    version = int(version_dir.name[1:])
    if version <= newest:
        continue
    schema = strip_docs(json.loads((version_dir / "MetadataResponseRecord.avsc").read_text()))
    fields = schema["fields"]
    if fields[: len(base_fields)] != base_fields or {k: v for k, v in schema.items() if k != "fields"} != {
        k: v for k, v in base.items() if k != "fields"
    }:
        print(
            f"ERROR: MetadataResponseRecord v{version} is not v{newest} plus fields appended at the end "
            f"of the top-level record. The client reads v{version} responses with the embedded v{newest} "
            f"schema, which would misread them. Embed v{version} and select it by schema id."
        )
        failed = True
    else:
        added = [f["name"] for f in fields[len(base_fields):]]
        print(f"ok: MetadataResponseRecord v{version} = v{newest} + {added}")

sys.exit(1 if failed else 0)
PY

if [[ "${status}" -eq 0 ]]; then
  echo "Protocol schemas match their sources."
fi
exit "${status}"
