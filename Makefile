SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c

KIND ?= kind
KUBECTL ?= kubectl
PYTHON ?= python3
KIND_CLUSTER ?= fraudstream-cluster
NAMESPACE ?= fraudstream

.PHONY: help check-tools cluster platform deploy bootstrap smoke persistence verify integration status test spark-test spark-ml-test spark-optimization-test benchmark load-test train-baseline monitoring dashboard-image scoring-image reproduce destroy batch-submit batch-verify

help:
	@echo "FraudStream W2 reproducibility commands"
	@echo "  make reproduce     Create/reuse Kind, deploy W2, verify and run integration smoke"
	@echo "  make persistence   Run Kafka, Cassandra and HDFS persistence checks"
	@echo "  make verify        Run full Bash infrastructure verifier"
	@echo "  make integration   Run simulator -> Kafka -> HDFS raw smoke"
	@echo "  make status        Show workload and PVC status"
	@echo "  make test          Run repository Python tests"
	@echo "  make spark-test    Run the real local PySpark batch smoke test"
	@echo "  make spark-ml-test Train and evaluate the Spark MLlib baseline"
	@echo "  make spark-optimization-test  Run UDF/join/pruning/cache/plan evidence"
	@echo "  make benchmark      Measure scoring throughput and latency"
	@echo "  make load-test      Run automated load test (Option 1 & Option 2)"
	@echo "  make monitoring    Build/load dashboard and deploy dashboard, Prometheus, Grafana"
	@echo "  make destroy CONFIRM=1  Delete the whole Kind cluster and its local data"

check-tools:
	@command -v "$(KIND)" >/dev/null || { echo "ERROR: kind is required."; exit 1; }
	@command -v "$(KUBECTL)" >/dev/null || { echo "ERROR: kubectl is required."; exit 1; }
	@command -v "$(PYTHON)" >/dev/null || { echo "ERROR: python3 is required."; exit 1; }
	@docker info >/dev/null || { echo "ERROR: Docker daemon is not running."; exit 1; }
	@echo "PASS: Docker, kind, kubectl and Python are available."

cluster: check-tools
	@if $(KIND) get clusters | grep -Fxq "$(KIND_CLUSTER)"; then \
		echo "PASS: Kind cluster $(KIND_CLUSTER) already exists."; \
	else \
		$(KIND) create cluster --config infra/kind/kind-cluster.yaml --wait 5m; \
	fi
	@$(KUBECTL) cluster-info --context "kind-$(KIND_CLUSTER)" >/dev/null
	@$(KUBECTL) get nodes

platform: cluster
	@$(KUBECTL) apply -f infra/platform/00-namespace.yaml
	@$(KUBECTL) apply -f infra/platform/01-resource-quota.yaml
	@bash infra/scripts/check_preflight.sh

deploy: platform
	@$(KUBECTL) apply -f infra/cassandra/cassandra-config.yaml -f infra/cassandra/cassandra-service.yaml -f infra/cassandra/cassandra-statefulset.yaml
	@$(KUBECTL) apply -f infra/kafka/kafka.yaml
	@$(KUBECTL) apply -f infra/hdfs/hdfs-namenode.yaml -f infra/hdfs/hdfs-datanode.yaml
	@$(KUBECTL) rollout status statefulset/cassandra -n "$(NAMESPACE)" --timeout=300s
	@$(KUBECTL) rollout status statefulset/kafka -n "$(NAMESPACE)" --timeout=300s
	@$(KUBECTL) rollout status statefulset/hdfs-namenode -n "$(NAMESPACE)" --timeout=300s
	@$(KUBECTL) rollout status statefulset/hdfs-datanode -n "$(NAMESPACE)" --timeout=300s

bootstrap: deploy
	@bash infra/kafka/bootstrap_topics.sh
	@bash infra/hdfs/setup_datalake.sh
	@bash infra/cassandra/smoke_test.sh

smoke: bootstrap
	@bash infra/hdfs/smoke_test.sh
	@$(PYTHON) infra/kafka/smoke_test.py

persistence: bootstrap
	@bash infra/cassandra/smoke_test.sh --test-persistence
	@$(PYTHON) infra/kafka/smoke_test.py --test-persistence
	@bash infra/hdfs/smoke_test.sh --test-persistence

verify: bootstrap
	@bash infra/scripts/verify_infra.sh

integration: bootstrap
	@$(PYTHON) infra/scripts/integration_smoke.py

status:
	@$(KUBECTL) get pods,pvc -n "$(NAMESPACE)" -o wide

test:
	@$(PYTHON) -m pytest tests -q

spark-test:
	@test -n "$$JAVA_HOME" || { echo "ERROR: Set JAVA_HOME to JDK 17+ before running Spark."; exit 1; }
	@tmp_dir=$$(mktemp -d /tmp/fraudstream-spark-XXXXXX) && \
	$(PYTHON) spark-batch/spark_job.py --input-path tests/fixtures/batch/v1/transactions.jsonl --output-root "$$tmp_dir" --batch-id spark_smoke --reference-time 2026-10-04T10:00:00Z && \
	test -n "$$(find "$$tmp_dir" -name '*.parquet' -print -quit)" && \
	echo "PASS: PySpark batch wrote Parquet output."

train-baseline:
	@$(PYTHON) ml/baseline.py --serving-output streaming/models/logistic-synthetic-v2.json

spark-ml-test:
	@test -n "$$JAVA_HOME" || { echo "ERROR: Set JAVA_HOME to JDK 17+ before running Spark."; exit 1; }
	@$(PYTHON) ml/spark_mllib_train.py --output out/models/spark-mllib-v1

spark-optimization-test:
	@test -n "$$JAVA_HOME" || { echo "ERROR: Set JAVA_HOME to JDK 17+ before running Spark."; exit 1; }
	@$(PYTHON) spark-batch/optimization_job.py --output out/spark-optimization

benchmark:
	@$(PYTHON) scripts/benchmark_streaming.py --events 1000 --output out/benchmarks/streaming.json

load-test:
	@$(PYTHON) scripts/run_automated_load_test.py

dashboard-image: check-tools
	@docker build -t fraudstream-dashboard:dev dashboard
	@$(KIND) load docker-image fraudstream-dashboard:dev --name "$(KIND_CLUSTER)"

scoring-image: check-tools
	@docker build -t fraudstream-scoring:dev -f streaming/Dockerfile .
	@$(KIND) load docker-image fraudstream-scoring:dev --name "$(KIND_CLUSTER)"

monitoring: dashboard-image scoring-image
	@$(KUBECTL) apply -f infra/dashboard/dashboard.yaml -f infra/streaming/streaming-worker.yaml -f infra/monitoring/kube-state-metrics.yaml -f infra/monitoring/prometheus.yaml -f infra/monitoring/grafana.yaml
	@$(KUBECTL) rollout restart deployment/fraudstream-dashboard deployment/fraudstream-scoring deployment/prometheus deployment/grafana -n "$(NAMESPACE)"
	@$(KUBECTL) rollout status deployment/fraudstream-dashboard -n "$(NAMESPACE)" --timeout=180s
	@$(KUBECTL) rollout status deployment/fraudstream-scoring -n "$(NAMESPACE)" --timeout=180s
	@$(KUBECTL) rollout status deployment/prometheus -n "$(NAMESPACE)" --timeout=180s
	@$(KUBECTL) rollout status deployment/grafana -n "$(NAMESPACE)" --timeout=180s

BATCH_ID ?= batch_fixture_v1

batch-submit:
	@$(PYTHON) scripts/submit_batch.py --batch-id "$(BATCH_ID)"

batch-verify:
	@$(PYTHON) scripts/verify_batch.py --batch-id "$(BATCH_ID)"

reproduce: bootstrap verify integration
	@echo "PASS: W2 reproducibility flow completed. Run 'make persistence' for restart tests."

destroy:
	@if [[ "$(CONFIRM)" != "1" ]]; then \
		echo "Refusing destructive operation. Run: make destroy CONFIRM=1"; \
		exit 2; \
	fi
	@$(KIND) delete cluster --name "$(KIND_CLUSTER)"
