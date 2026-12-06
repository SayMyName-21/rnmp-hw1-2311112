#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OFFSET="${1:-earliest}"
WATERMARK_SEC="${2:-60}"
shift $(( $# > 2 ? 2 : $# )) || true
if [ -z "${JAVA_HOME:-}" ]; then
  for d in "$HOME"/.jdks/*17* "$HOME"/.jdks/*21* /usr/lib/jvm/*17* /usr/lib/jvm/*21*; do
    [ -x "$d/bin/javac" ] || [ -x "$d/bin/javac.exe" ] && { export JAVA_HOME="$d"; break; }
  done
fi
(cd "$ROOT/flink-job" && ./mvnw -q -B -DskipTests package)
docker compose -f "$ROOT/flink-cluster/docker-compose.yml" up -d --wait
MSYS_NO_PATHCONV=1 docker exec flink-jobmanager ./bin/flink run -d /opt/jobs/sensor-stream-job-1.0.0.jar \
  --offset "$OFFSET" --bootstrap kafka:9093 --watermark-sec "$WATERMARK_SEC" --parallelism 4 "$@"
echo "Flink UI: http://localhost:8081"
