#!/usr/bin/env bash
# ========================================================================
# FraudStream - khởi động toàn bộ hệ thống từ đầu đến cuối
#
# Dùng:
#   bash run.sh                  # chạy đầy đủ: test, hạ tầng, batch, speed,
#                                # dashboard, monitoring, port-forward, demo
#   bash run.sh --skip-tests     # bỏ pytest (nhanh hơn)
#   bash run.sh --skip-smoke     # bỏ smoke test và verify hạ tầng
#   bash run.sh --no-demo        # không bơm dữ liệu demo vào Kafka
#   bash run.sh --spark-stream   # thêm speed layer Spark Structured Streaming (JDK 17)
#   bash run.sh --stop           # dừng các port-forward do script này mở
#
# Script idempotent: chạy lại an toàn. Cluster đã có sẽ được tái sử dụng,
# các lệnh apply và bootstrap đều được thiết kế để chạy lại.
#
# Yêu cầu: Docker Desktop đang chạy, kind, kubectl, python3 (đã pip install
# -r requirements.txt). Spark cần JDK 17 (script tự tìm ở đường dẫn Homebrew).
# ========================================================================
set -euo pipefail

cd "$(dirname "$0")"

NAMESPACE="fraudstream"
KIND_CLUSTER="fraudstream-cluster"
RUN_DIR="out/run"
PID_FILE="${RUN_DIR}/port-forward.pids"
BATCH_ID="${BATCH_ID:-batch_fixture_v1}"
JDK17_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"

SKIP_TESTS=0
SKIP_SMOKE=0
RUN_DEMO=1
SPARK_STREAM=0
STOP_ONLY=0

# ------------------------------------------------------------------------
# Tham số
# ------------------------------------------------------------------------
for arg in "$@"; do
  case "$arg" in
    --skip-tests)   SKIP_TESTS=1 ;;
    --skip-smoke)   SKIP_SMOKE=1 ;;
    --no-demo)      RUN_DEMO=0 ;;
    --spark-stream) SPARK_STREAM=1 ;;
    --stop)         STOP_ONLY=1 ;;
    -h|--help)
      sed -n '2,18p' "$0" | sed 's/^# \{0,1\}//'
      exit 0 ;;
    *) echo "Tham số không hợp lệ: $arg (xem bash run.sh --help)" >&2; exit 2 ;;
  esac
done

# ------------------------------------------------------------------------
# Tiện ích
# ------------------------------------------------------------------------
CURRENT_STEP="khởi động"
step() {
  CURRENT_STEP="$1"
  echo ""
  echo "=============================================================="
  echo " [$(date '+%H:%M:%S')] $1"
  echo "=============================================================="
}

info() { echo "       $1"; }

on_error() {
  echo "" >&2
  echo "FAIL: dừng ở bước: ${CURRENT_STEP}" >&2
  echo "      Các port-forward đang chạy (nếu có) vẫn còn. Dừng bằng: bash run.sh --stop" >&2
  exit 1
}
trap on_error ERR

stop_port_forwards() {
  if [[ -f "$PID_FILE" ]]; then
    while read -r pid; do
      if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null || true
      fi
    done < "$PID_FILE"
    rm -f "$PID_FILE"
    echo "PASS: đã dừng các port-forward."
  else
    echo "Không có port-forward nào do script này mở."
  fi
}

if [[ "$STOP_ONLY" == "1" ]]; then
  stop_port_forwards
  exit 0
fi

# Chờ một điều kiện tối đa N giây (lệnh đưa vào $2...)
wait_for() {
  local desc="$1" timeout="$2"; shift 2
  local waited=0
  until "$@" >/dev/null 2>&1; do
    if (( waited >= timeout )); then
      echo "FAIL: hết thời gian chờ: ${desc}" >&2
      return 1
    fi
    sleep 3
    waited=$((waited + 3))
  done
  info "PASS: ${desc} (sau ${waited}s)"
}

port_open() { nc -z 127.0.0.1 "$1" >/dev/null 2>&1; }

start_port_forward() {
  # $1: tên hiển thị, $2: resource (svc/...), $3: cổng local:remote
  local name="$1" target="$2" ports="$3"
  local local_port="${ports%%:*}"
  if port_open "$local_port"; then
    info "Cổng ${local_port} đã mở (có thể là port-forward cũ), bỏ qua mở mới cho ${name}."
    return 0
  fi
  mkdir -p "$RUN_DIR"
  nohup kubectl -n "$NAMESPACE" port-forward "$target" "$ports" \
    > "${RUN_DIR}/pf-${name}.log" 2>&1 &
  echo $! >> "$PID_FILE"
  wait_for "port-forward ${name} lắng nghe ở localhost:${local_port}" 30 port_open "$local_port"
}

# ------------------------------------------------------------------------
# 0. Kiểm tra môi trường
# ------------------------------------------------------------------------
step "0. Kiểm tra công cụ và Docker"
for tool in docker kind kubectl python3 nc curl; do
  command -v "$tool" >/dev/null || { echo "FAIL: thiếu công cụ '$tool'" >&2; exit 1; }
done
docker info >/dev/null 2>&1 || { echo "FAIL: Docker daemon chưa chạy. Mở Docker Desktop rồi thử lại." >&2; exit 1; }
python3 -c "import kafka, cassandra, pyspark, sklearn" 2>/dev/null \
  || { echo "FAIL: thiếu thư viện Python. Chạy: python3 -m pip install -r requirements.txt" >&2; exit 1; }
info "PASS: Docker, kind, kubectl, Python và thư viện đã sẵn sàng."

mkdir -p "$RUN_DIR" out
# Nếu đã có port-forward từ lần chạy trước thì dừng trước khi mở mới
stop_port_forwards >/dev/null 2>&1 || true

# ------------------------------------------------------------------------
# 1. Test mã và các thành phần offline
# ------------------------------------------------------------------------
if [[ "$SKIP_TESTS" == "0" ]]; then
  step "1. Kiểm thử mã (pytest)"
  python3 -m pytest tests -q
else
  step "1. Kiểm thử mã (bỏ qua theo --skip-tests)"
fi

step "2. Simulator: sinh dữ liệu và kiểm tra độ hợp lý"
python3 data-generator/producer.py --scenario normal --output out/normal.jsonl
python3 data-generator/producer.py --scenario velocity_fraud --output out/velocity_fraud.jsonl
python3 scripts/check_simulator_plausibility.py --file out/normal.jsonl --expect normal >/dev/null
python3 scripts/check_simulator_plausibility.py --file out/velocity_fraud.jsonl --expect velocity_fraud >/dev/null
info "PASS: simulator tạo dữ liệu đúng contract."

step "3. Batch layer bản Python (fixture v1)"
python3 spark-batch/batch_job.py --batch-id "local_${BATCH_ID}" \
  --input-path tests/fixtures/batch/v1/transactions.jsonl \
  --output-root out/batch_output --reference-time 2026-10-04T10:00:00Z

# ------------------------------------------------------------------------
# 4. Kubernetes: cluster, namespace, quota, preflight
# ------------------------------------------------------------------------
step "4. Kind cluster, namespace, quota và preflight"
if kind get clusters 2>/dev/null | grep -Fxq "$KIND_CLUSTER"; then
  info "Cluster ${KIND_CLUSTER} đã tồn tại, tái sử dụng."
else
  kind create cluster --config infra/kind/kind-cluster.yaml --wait 5m
fi
kubectl cluster-info --context "kind-${KIND_CLUSTER}" >/dev/null
kubectl apply -f infra/platform/00-namespace.yaml
kubectl apply -f infra/platform/01-resource-quota.yaml
bash infra/scripts/check_preflight.sh

# ------------------------------------------------------------------------
# 5. Lưu trữ và truyền tin: Cassandra, Kafka, HDFS
# ------------------------------------------------------------------------
step "5. Deploy Cassandra, Kafka, HDFS"
kubectl apply -f infra/cassandra/cassandra-config.yaml \
              -f infra/cassandra/cassandra-service.yaml \
              -f infra/cassandra/cassandra-statefulset.yaml
kubectl apply -f infra/kafka/kafka.yaml
kubectl apply -f infra/hdfs/hdfs-namenode.yaml -f infra/hdfs/hdfs-datanode.yaml

kubectl rollout status statefulset/cassandra -n "$NAMESPACE" --timeout=300s
kubectl rollout status statefulset/kafka -n "$NAMESPACE" --timeout=300s
kubectl rollout status statefulset/hdfs-namenode -n "$NAMESPACE" --timeout=300s
kubectl rollout status statefulset/hdfs-datanode -n "$NAMESPACE" --timeout=300s

# ------------------------------------------------------------------------
# 6. Khởi tạo dữ liệu nền
# ------------------------------------------------------------------------
step "6. Topic Kafka, thư mục data lake HDFS, schema Cassandra"
bash infra/kafka/bootstrap_topics.sh
bash infra/hdfs/setup_datalake.sh
bash infra/cassandra/smoke_test.sh

# ------------------------------------------------------------------------
# 7. Smoke test và verify hạ tầng
# ------------------------------------------------------------------------
if [[ "$SKIP_SMOKE" == "0" ]]; then
  step "7. Smoke test và verify hạ tầng"
  bash infra/hdfs/smoke_test.sh
  python3 infra/kafka/smoke_test.py
  bash infra/scripts/verify_infra.sh
  python3 infra/scripts/integration_smoke.py
else
  step "7. Smoke test (bỏ qua theo --skip-smoke)"
fi

# ------------------------------------------------------------------------
# 8. Batch layer trên cluster
# ------------------------------------------------------------------------
step "8. Batch layer trên cluster (batch_id=${BATCH_ID})"
python3 scripts/submit_batch.py --batch-id "$BATCH_ID"
python3 scripts/verify_batch.py --batch-id "$BATCH_ID"

# ------------------------------------------------------------------------
# 9. Speed layer và serving: build image, deploy worker và dashboard
# ------------------------------------------------------------------------
step "9. Build image scoring và dashboard, nạp vào Kind"
docker build -t fraudstream-scoring:dev -f streaming/Dockerfile .
kind load docker-image fraudstream-scoring:dev --name "$KIND_CLUSTER"
docker build -t fraudstream-dashboard:dev dashboard
kind load docker-image fraudstream-dashboard:dev --name "$KIND_CLUSTER"

step "10. Deploy speed worker, dashboard, monitoring"
kubectl apply -f infra/streaming/streaming-worker.yaml
kubectl apply -f infra/dashboard/dashboard.yaml
kubectl apply -f infra/monitoring/kube-state-metrics.yaml
kubectl apply -f infra/monitoring/prometheus.yaml
kubectl apply -f infra/monitoring/grafana.yaml

kubectl rollout status deployment/fraudstream-scoring -n "$NAMESPACE" --timeout=180s
kubectl rollout status deployment/fraudstream-dashboard -n "$NAMESPACE" --timeout=180s
kubectl rollout status deployment/kube-state-metrics -n "$NAMESPACE" --timeout=180s
kubectl rollout status deployment/prometheus -n "$NAMESPACE" --timeout=180s
kubectl rollout status deployment/grafana -n "$NAMESPACE" --timeout=180s

# ------------------------------------------------------------------------
# 11. Port-forward ra máy host
# ------------------------------------------------------------------------
step "11. Mở port-forward ra máy host"
: > "$PID_FILE"
start_port_forward dashboard svc/fraudstream-dashboard 8080:8080
start_port_forward prometheus svc/prometheus 9090:9090
start_port_forward grafana svc/grafana 3000:3000
start_port_forward kafka svc/kafka 19092:9094

wait_for "Dashboard /healthz trả về ok" 60 \
  curl -fsS http://localhost:8080/healthz

# ------------------------------------------------------------------------
# 12. Speed layer bằng Spark Structured Streaming (tùy chọn)
# ------------------------------------------------------------------------
if [[ "$SPARK_STREAM" == "1" ]]; then
  step "12. Speed layer bằng Spark Structured Streaming (tùy chọn)"
  if [[ ! -d "$JDK17_HOME" ]]; then
    echo "FAIL: không tìm thấy JDK 17 tại $JDK17_HOME" >&2
    exit 1
  fi
  export JAVA_HOME="$JDK17_HOME"
  export PATH="$JAVA_HOME/bin:$PATH"
  command -v spark-submit >/dev/null \
    || { echo "FAIL: không có spark-submit trong PATH (cài pyspark hoặc Spark)." >&2; exit 1; }
  mkdir -p out/speed_ckpt out/speed_scored
  nohup spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
    streaming/spark_structured_job.py \
    --bootstrap-server localhost:19092 \
    --input-topic transactions_raw \
    --alert-topic fraud_alerts \
    --checkpoint-path out/speed_ckpt \
    --output-path out/speed_scored \
    --trigger-seconds 10 > "${RUN_DIR}/spark-stream.log" 2>&1 &
  echo $! >> "$PID_FILE"
  info "Spark streaming chạy nền, log: ${RUN_DIR}/spark-stream.log"
  info "Job đọc từ offset latest, nên phải khởi động trước khi bơm dữ liệu."
  sleep 30
fi

# ------------------------------------------------------------------------
# 13. Demo: bơm dữ liệu gian lận và kiểm tra kết quả
# ------------------------------------------------------------------------
if [[ "$RUN_DEMO" == "1" ]]; then
  step "13. Demo: khởi động lại worker để xóa state cũ, rồi bơm dữ liệu"
  # Worker giữ state trong RAM. Restart để tránh demo trước bị coi là duplicate.
  kubectl -n "$NAMESPACE" rollout restart deployment/fraudstream-scoring
  kubectl -n "$NAMESPACE" rollout status deployment/fraudstream-scoring --timeout=180s
  info "Chờ worker kết nối Kafka consumer group..."
  sleep 20

  python3 data-generator/producer.py --scenario velocity_fraud --rate 8 --duration 1 \
    --seed 42 --bootstrap-server localhost:19092 --topic transactions_raw \
    --output out/demo_velocity.jsonl
  info "Chờ worker xử lý..."
  sleep 15

  step "14. Kiểm tra kết quả"
  echo "--- Quyết định mới nhất trong Cassandra:"
  kubectl -n "$NAMESPACE" exec cassandra-0 -- cqlsh -e \
    "SELECT transaction_id, decision, risk_score FROM fraudstream.dashboard_recent_decision WHERE feed='recent' LIMIT 10;" || true
  echo "--- Tóm tắt từ dashboard API:"
  curl -fsS http://localhost:8080/api/summary || true
  echo ""
fi

# ------------------------------------------------------------------------
# Kết thúc
# ------------------------------------------------------------------------
step "HOÀN TẤT: hệ thống đang chạy"
cat <<EOF
  Dashboard:          http://localhost:8080
  Dashboard API:      http://localhost:8080/api/summary
  Prometheus targets: http://localhost:9090/targets
  Grafana:            http://localhost:3000/d/fraudstream-overview/fraudstream-overview
  Kafka (host):       localhost:19092

  Xem log worker:     kubectl -n ${NAMESPACE} logs deployment/fraudstream-scoring -f
  Trạng thái pod:     kubectl -n ${NAMESPACE} get pods,pvc -o wide
  Dừng port-forward:  bash run.sh --stop
  Xóa toàn bộ:        make destroy CONFIRM=1
EOF
