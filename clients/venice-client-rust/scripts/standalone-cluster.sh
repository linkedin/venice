#!/usr/bin/env bash
#
# Runs a single-node Venice cluster for the client's end-to-end tests: ZooKeeper, Kafka and
# venice-standalone (controller, router and server in one process) built from this repository.
# Routers and servers announce themselves in ZooKeeper D2, as in the quickstart.
#
#   scripts/standalone-cluster.sh start   build the jars if needed, start the cluster, push the test stores
#   scripts/standalone-cluster.sh stop    stop everything started by `start`
#
# `start` pushes two stores with the quickstart sample data (keys "1".."100", values "val1".."val100"):
# test-store (uncompressed) and zstd-store (ZSTD_WITH_DICT). It also pushes compute-store, with read compute
# enabled, holding the members scripts/ComputeStoreData.java writes. It writes the settings the tests read to
# $VENICE_E2E_DIR/env. Requires Java 17 (JAVA_HOME or java on PATH), python3 and curl.
#
# Environment:
#   VENICE_E2E_DIR         working directory (default: target/e2e under the crate)
#   VENICE_E2E_SKIP_BUILD  set to 1 to use jars that are already built

set -euo pipefail

crate_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
repo_root="$(cd "${crate_dir}/../.." && pwd)"
work_dir="${VENICE_E2E_DIR:-${crate_dir}/target/e2e}"

ZOOKEEPER_VERSION=3.9.7
KAFKA_VERSION=3.3.1
KAFKA_SCALA=2.13
HADOOP_VERSION=2.10.2
CLUSTER=venice-cluster0
CONTROLLER_URL=http://127.0.0.1:5555
ZK_ADDRESS=127.0.0.1:2181
STORES=(test-store zstd-store)
COMPUTE_STORE=compute-store

java_bin="${JAVA_HOME:+${JAVA_HOME}/bin/}java"
admin_tool_jar="${repo_root}/clients/venice-admin-tool/build/libs/venice-admin-tool-all.jar"
push_job_jar="${repo_root}/clients/venice-push-job/build/libs/venice-push-job-all.jar"
standalone_jar="${repo_root}/services/venice-standalone/build/libs/venice-standalone-all.jar"
sample_data="${repo_root}/docker/venice-client/sample-data"

log() { echo "[standalone-cluster] $*"; }

# download <url> <checksum url> <algorithm> <file>: download once and verify against the published checksum
download() {
  local url="$1" checksum_url="$2" algorithm="$3" file="$4"
  if [[ ! -f "${file}" ]]; then
    log "downloading ${url}"
    curl -fsSL -o "${file}.part" "${url}"
    curl -fsSL -o "${file}.${algorithm}" "${checksum_url}"
    python3 - "${file}.part" "${file}.${algorithm}" "${algorithm}" <<'PY'
import hashlib, re, sys
path, checksum_path, algorithm = sys.argv[1:]
text = open(checksum_path).read()
# Apache checksum files come as "<hex>  <name>" or "<name>: <HEX GROUPS>"; Maven .sha1 files are bare hex.
expected = re.sub(r"[^0-9a-f]", "", (text.split(":", 1)[1] if ":" in text else text.split()[0]).lower())
actual = hashlib.new(algorithm, open(path, "rb").read()).hexdigest()
if actual != expected:
    sys.exit(f"checksum mismatch for {path}: expected {expected}, got {actual}")
PY
    mv "${file}.part" "${file}"
  fi
}

wait_for_port() {
  local port="$1" name="$2" deadline=$((SECONDS + 180))
  until python3 -c "import socket,sys; socket.create_connection(('127.0.0.1', int(sys.argv[1])), 1)" "${port}" 2>/dev/null; do
    if ((SECONDS > deadline)); then
      log "${name} did not open port ${port}; see ${work_dir}/logs"
      exit 1
    fi
    sleep 1
  done
}

admin() {
  "${java_bin}" -jar "${admin_tool_jar}" "$@" --url "${CONTROLLER_URL}" --cluster "${CLUSTER}" 2>/dev/null
}

# create_and_push <store> <schema dir> <input path> <update-store option>...: create a store from the
# keySchema.avsc and valueSchema.avsc in <schema dir>, set the options, push <input path>, and check that the
# push produced version 1. Uses hadoop_classpath from start.
create_and_push() {
  local store="$1" schemas="$2" input="$3"
  shift 3
  admin --new-store --store "${store}" --key-schema-file "${schemas}/keySchema.avsc" \
    --value-schema-file "${schemas}/valueSchema.avsc" >/dev/null
  admin --update-store --store "${store}" --storage-quota -1 --storage-node-read-quota-enabled true "$@" >/dev/null
  local properties="${work_dir}/runtime/${store}-push.properties"
  cat >"${properties}" <<EOF
venice.discover.urls=${CONTROLLER_URL}
venice.store.name=${store}
input.path=${input}
controller.request.retry.attempts=5
venice.writer.close.timeout.ms=500
poll.job.status.interval.ms=1000
EOF
  # VenicePushJob exits non-zero even after a successful push, so check the store's version instead.
  "${java_bin}" -cp "${hadoop_classpath}${push_job_jar}" com.linkedin.venice.hadoop.VenicePushJob \
    "${properties}" >"${work_dir}/logs/push-${store}.log" 2>&1 || true
  if ! admin --describe-store --store "${store}" | grep -qE '"currentVersion" ?: ?1,'; then
    log "push to ${store} did not produce version 1; see ${work_dir}/logs/push-${store}.log"
    exit 1
  fi
}

start_background() {
  local name="$1"
  shift
  "$@" >"${work_dir}/logs/${name}.log" 2>&1 &
  echo "$!" >>"${work_dir}/pids"
}

# write_config <source> <target> <key=value>...: copy a properties file, replacing or appending keys
write_config() {
  python3 - "$@" <<'PY'
import sys
source, target, *overrides = sys.argv[1:]
values = dict(item.split("=", 1) for item in overrides)
lines = []
for line in open(source).read().splitlines():
    key = line.split("=", 1)[0].strip()
    if not line.startswith("#") and "=" in line and key in values:
        line = f"{key}={values.pop(key)}"
    lines.append(line.replace("localhost:2181", "127.0.0.1:2181").replace("localhost:9092", "127.0.0.1:9092"))
lines += [f"{key}={value}" for key, value in values.items()]
open(target, "w").write("\n".join(lines) + "\n")
PY
}

start() {
  if [[ -f "${work_dir}/pids" ]]; then
    log "a cluster from ${work_dir} is already running; run stop first"
    exit 1
  fi
  mkdir -p "${work_dir}/downloads" "${work_dir}/logs"

  if [[ "${VENICE_E2E_SKIP_BUILD:-0}" != 1 ]]; then
    log "building venice-standalone, venice-admin-tool and venice-push-job"
    (cd "${repo_root}" && ./gradlew --no-daemon -q :services:venice-standalone:shadowJar \
      :clients:venice-admin-tool:shadowJar :clients:venice-push-job:shadowJar -x test)
  fi

  local downloads="${work_dir}/downloads"
  local zk_name="apache-zookeeper-${ZOOKEEPER_VERSION}-bin"
  local kafka_name="kafka_${KAFKA_SCALA}-${KAFKA_VERSION}"
  download "https://archive.apache.org/dist/zookeeper/zookeeper-${ZOOKEEPER_VERSION}/${zk_name}.tar.gz" \
    "https://archive.apache.org/dist/zookeeper/zookeeper-${ZOOKEEPER_VERSION}/${zk_name}.tar.gz.sha512" \
    sha512 "${downloads}/${zk_name}.tar.gz"
  download "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/${kafka_name}.tgz" \
    "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/${kafka_name}.tgz.sha512" \
    sha512 "${downloads}/${kafka_name}.tgz"
  local hadoop_classpath=""
  for artifact in hadoop-common hadoop-mapreduce-client-core hadoop-mapreduce-client-common; do
    local url="https://repo1.maven.org/maven2/org/apache/hadoop/${artifact}/${HADOOP_VERSION}/${artifact}-${HADOOP_VERSION}.jar"
    download "${url}" "${url}.sha1" sha1 "${downloads}/${artifact}.jar"
    hadoop_classpath="${hadoop_classpath}${downloads}/${artifact}.jar:"
  done

  local runtime="${work_dir}/runtime"
  rm -rf "${runtime}"
  mkdir -p "${runtime}/zookeeper-data" "${runtime}/kafka-logs" "${runtime}/rocksdb" "${runtime}/venice-config"
  tar -xzf "${downloads}/${zk_name}.tar.gz" -C "${runtime}"
  tar -xzf "${downloads}/${kafka_name}.tgz" -C "${runtime}"
  : >"${work_dir}/pids"

  mkdir -p "${runtime}/zookeeper-conf"
  cat >"${runtime}/zookeeper-conf/zoo.cfg" <<EOF
tickTime=2000
dataDir=${runtime}/zookeeper-data
clientPort=2181
clientPortAddress=127.0.0.1
admin.enableServer=false
maxClientCnxns=0
EOF
  # Both start scripts exec java in the foreground, so the recorded pid is the server's.
  start_background zookeeper "${runtime}/${zk_name}/bin/zkServer.sh" --config "${runtime}/zookeeper-conf" \
    start-foreground
  wait_for_port 2181 ZooKeeper

  write_config "${runtime}/${kafka_name}/config/server.properties" "${runtime}/kafka.properties" \
    "log.dirs=${runtime}/kafka-logs" "zookeeper.connect=${ZK_ADDRESS}" \
    "listeners=PLAINTEXT://127.0.0.1:9092" "advertised.listeners=PLAINTEXT://127.0.0.1:9092"
  start_background kafka "${runtime}/${kafka_name}/bin/kafka-server-start.sh" "${runtime}/kafka.properties"
  wait_for_port 9092 Kafka

  # venice-standalone's own config, plus D2 announcements as in docker/*/single-dc-configs. The shipped
  # child.cluster.allowlist=false would make the controller assume a multi-region setup. Routers and the
  # server advertise 127.0.0.1 rather than the machine's hostname, which can resolve to a VPN or other
  # non-loopback address, so every connection the client makes stays on this machine.
  local config_source="${repo_root}/services/venice-standalone/config" config="${runtime}/venice-config"
  local discovery="cluster.to.d2=${CLUSTER}:venice-router-cluster0-d2"
  local server_d2="cluster.to.server.d2=${CLUSTER}:venice-server-cluster0-d2"
  write_config "${config_source}/cluster.properties" "${config}/cluster.properties"
  write_config "${config_source}/controller.properties" "${config}/controller.properties" \
    "${discovery}" "${server_d2}" "child.cluster.allowlist=" "multi.region=false"
  write_config "${config_source}/router.properties" "${config}/router.properties" \
    "${discovery}" "${server_d2}" "router.enable.ssl=false" \
    "listener.hostname=127.0.0.1" "router.d2.announce.enabled=true" "router.d2.announce.host=127.0.0.1"
  write_config "${config_source}/server.properties" "${config}/server.properties" \
    "data.base.path=${runtime}/rocksdb" "listener.hostname=127.0.0.1" \
    "server.d2.announce.enabled=true" "server.d2.announce.host=127.0.0.1" \
    "server.d2.service.name=venice-server-cluster0-d2"
  start_background venice "${java_bin}" -Djava.net.preferIPv4Stack=true -Xmx2g -jar "${standalone_jar}" "${config}"
  wait_for_port 5555 controller
  wait_for_port 7777 router
  wait_for_port 54093 server

  local compression
  for store in "${STORES[@]}"; do
    compression=NO_OP
    [[ "${store}" == zstd-store ]] && compression=ZSTD_WITH_DICT
    log "creating ${store} (${compression}) and pushing the sample data"
    create_and_push "${store}" "${sample_data}/schema" "${sample_data}/batch-push-data" \
      --compression-strategy "${compression}"
  done

  # The members read compute runs on. ComputeStoreData.java writes their schemas and push data with the
  # push job's Avro.
  local compute_data="${runtime}/${COMPUTE_STORE}"
  log "creating ${COMPUTE_STORE} (read compute enabled) and pushing its members"
  "${java_bin}" -cp "${push_job_jar}" "${crate_dir}/scripts/ComputeStoreData.java" "${compute_data}" \
    >"${work_dir}/logs/${COMPUTE_STORE}-data.log" 2>&1
  create_and_push "${COMPUTE_STORE}" "${compute_data}" "${compute_data}/data" --read-computation-enabled true

  cat >"${work_dir}/env" <<EOF
export VENICE_TEST_E2E_ZOOKEEPER=${ZK_ADDRESS}
export VENICE_TEST_E2E_STORES=$(IFS=,; echo "${STORES[*]}")
export VENICE_TEST_E2E_COMPUTE_STORE=${COMPUTE_STORE}
EOF
  log "cluster is up; settings for the tests are in ${work_dir}/env"
}

stop() {
  if [[ ! -f "${work_dir}/pids" ]]; then
    log "nothing to stop in ${work_dir}"
    return
  fi
  local pid
  # Stop in reverse start order: Venice, then Kafka, then ZooKeeper.
  for pid in $(tail -r "${work_dir}/pids" 2>/dev/null || tac "${work_dir}/pids"); do
    if kill "${pid}" 2>/dev/null; then
      for _ in $(seq 1 30); do
        kill -0 "${pid}" 2>/dev/null || break
        sleep 1
      done
      kill -9 "${pid}" 2>/dev/null || true
    fi
  done
  rm -f "${work_dir}/pids"
  log "stopped"
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  *)
    echo "usage: $0 start|stop" >&2
    exit 2
    ;;
esac
