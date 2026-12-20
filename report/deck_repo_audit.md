# Audit deck FraudStream v4 với repo local

> **Snapshot lịch sử:** Audit này được thực hiện trước khi đồng bộ `main` với remote, trên commit `7eb9121` cùng các thay đổi local lúc đó. Sau đó `main` được fast-forward tới `f59a268`, commit này đưa mô hình Logistic Regression vào đường scoring đang deploy. Các kết luận trong báo cáo về đường scoring và trạng thái `HEAD` chỉ áp dụng cho snapshot `7eb9121`; cần audit lại deck nếu dùng báo cáo để mô tả `main` mới.

## Tóm tắt

Đã kiểm **85 nhóm claim trên đủ 30/30 slide**: **45 MATCH, 4 MISMATCH, 19 NOT FOUND, 17 UNVERIFIED**. Hai lệch quan trọng nhất là cách deck mô tả Spark Structured Streaming như workload đang chạy trên Kind và mối liên hệ giữa MLlib với curated batch. `feature_v2` có trong **sửa đổi local chưa commit** của `spark_job.py`, còn commit `HEAD` và MLlib vẫn là `feature_v1`. Các bộ số lớn của batch, optimization và Kind burst chưa có artifact gốc dưới tên được ghi ở footer.

## Phạm vi và cách đọc kết quả

- Deck kiểm tra: `/Users/hieunguyen/Downloads/FraudStream_Final_Report_v4.pptx`, SHA-256 `26e5306e7b3891f7a524156fd649b75ede198e85d5a3a2015a96dfad9c2442b3`, 30 slide. Đây **không** phải `docs/FraudStream_Final_Report.pptx` (SHA-256 `1965075f24352e294c832e688d36be0453d9f6df1d703fd72bef15a606b3c93d`). Repo kiểm tra: `BigData_Project`, nhánh `main`, `HEAD=7eb9121` (2026-12-13); cây làm việc có sửa cục bộ ở nhiều file, gồm `spark-batch/spark_job.py`, và có `tests/test_dirty_feed.py` chưa theo dõi. Kết luận về code mặc định dựa trên **cây làm việc hiện tại**; chỗ khác `HEAD` được nêu riêng.
- Đã trích text, bảng, notes và alt text bằng `python-pptx`; không render hoặc đọc nội dung thị giác của ảnh. Vì vậy nội dung số liệu chỉ có trong hình mà không có trong notes/text là **UNVERIFIED**. Footer ở đây là dòng nguồn trong từng slide, không tính footer môn học lặp lại.
- `MATCH`: được code/JSON hoặc test hiện tại xác nhận; `MISMATCH`: trái code/JSON; `NOT FOUND`: không tìm thấy artifact hoặc nguồn được nêu; `UNVERIFIED`: có code, mô tả lịch sử hoặc ảnh nhưng thiếu kết quả gốc/quan sát hiện tại để xác nhận phép đo. Tài liệu nghiệm thu lịch sử được dẫn rõ là tài liệu, không được coi là kết quả live của lần audit này.
- Không chạy Spark, Kind, stress test. Chỉ chạy `PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -q -p no:cacheprovider --basetemp <thư mục /tmp mới> tests`: **38 passed, 1 warning**. `Makefile:81-82` là lệnh test chuẩn; số test hiện tại được ghi từ terminal audit này.

## Kết luận `feature_v2`

Phát biểu trong yêu cầu rằng repo *không có* `feature_v2` đúng với **commit `HEAD`**, nhưng không đúng với **cây làm việc hiện tại**. Bản commit `HEAD:spark-batch/spark_job.py:83` gán `feature_contract_version="feature_v1"` và chỉ có cửa sổ hành vi v1. Bản đang nằm trên đĩa có `feature_contract_version="feature_v2"` tại `spark-batch/spark_job.py:161`, sáu FX tại `:21-28`, Z-score/winsor tại `:59-76`, bảy window tại `:78-85`, chín cột hành vi được tạo tại `:87-100`, pivot/`stack()` tại `:107-125`. Đây là **sửa đổi chưa commit**, không phải artifact `feature_v2` đã chạy hoặc model v2 đã phát hành. README và checklist nghiệm thu vẫn ghi `feature_v1` (`README.md:19`, `docs/checkpoints/final_acceptance.md:28`); MLlib cũng ghi `feature_v1` (`ml/spark_mllib_train.py:51`). Tên đúng của job: `spark-batch/spark_job.py`, hàm `run_spark_batch()` và `write_curated_features()`; không có file/job tên `feature_v2` riêng. `make spark-test` dùng fixture `batch_id=spark_smoke` (`Makefile:84-89`), không phải `dirty_v2_final`.

Các vị trí liên quan trong deck: slide 8 footer `batch_id=dirty_v2_final`, alt `diag_dirty_pipeline_v2.png`; slide 11 footer `feature_v2`; slide 6 notes `v2 analysis`; slide 9 notes `Other v2 examples`; slide 13 notes `V2 included`; slide 17 notes `V2 reported`; slide 18 notes `V2 measured`; slide 22 notes `v2 deck`; slide 28 notes `V2 projected`. Không thấy `feature_v2` ở title hoặc notes khác, và không thấy tên ảnh chứa đúng chuỗi `feature_v2`. Alt slide 13 là `diag_lambda_v3.png`; tên này chỉ là mô tả ảnh, không xác nhận sơ đồ bên trong. Đề xuất với bản repo **đã commit**: footer slide 11 đổi thành `spark-batch/spark_job.py · feature_v1` **và** bỏ/đánh dấu chưa triển khai các mô tả FX, thống kê outlier, pivot; nếu định dùng cây làm việc hiện tại thì cần commit, chạy và lưu manifest/Parquet v2 trước khi giữ nhãn `feature_v2`. Các notes “V2” nên gắn artifact và run ID cụ thể hoặc bỏ nhãn phiên bản cũ.

## Artifact kết quả được yêu cầu tìm

Tìm theo đúng tên trong toàn bộ checkout `BigData_Project` (không kể `report/`; gồm cả thư mục ẩn). `NOT FOUND` nghĩa là không có file dưới đúng tên, không phủ nhận khả năng dữ liệu từng nằm trong HDFS, Kind hoặc máy khác. Đường dẫn dự kiến chỉ là nơi code **sẽ** ghi nếu chạy lệnh.

| File | Đường dẫn hiện có / mốc sửa gần nhất | Nguồn sinh hoặc đối chiếu |
|---|---|---|
| `spark_batch_manifest.json` | **NOT FOUND** | `spark-batch/spark_job.py:143-165` ghi manifest bằng Spark text vào `<output-root>/manifests/batch_id=<id>/`, không có tên file này. `spark-batch/batch_job.py:250-280` dùng `run_manifest.json` cho đường Python khác. |
| `execution_plans.json` | **NOT FOUND** | `spark-batch/optimization_job.py:102-107` sẽ ghi `<output>/execution_plans.json`; `Makefile:98-100` dùng `out/spark-optimization`. |
| `spark_ml_metrics.json` | **NOT FOUND** | `ml/spark_mllib_train.py:51-53` sẽ ghi `<output>/metrics.json`; `Makefile:94-96` dùng `out/models/spark-mllib-v1`. |
| `local_stress_test.json` | **NOT FOUND** | `scripts/benchmark_streaming.py:8-16` chỉ có benchmark sạch theo đối số và mặc định `out/benchmarks/streaming.json`; không sinh tên file deck nêu. |
| `cluster_e2e_stress.json` | **NOT FOUND** | Không có file tương ứng trong checkout. `Makefile:105-106` có entry point load test, nhưng không xác nhận bộ số của deck. |
| `scoring_metrics_raw.txt` | **NOT FOUND** | `streaming/metrics.py:3-6` định nghĩa metric, không lưu snapshot thô dưới tên deck nêu. |
| `eda_stats.json` | `docs/week_1/eda/eda_stats.json`, mtime `2026-12-14 10:02:14 +07` | Các key `ulb.n_rows`, `ulb.n_fraud`, `ulb.fraud_rate`, `ulb.amount_all`, `ulb.amount_bins`; xem `docs/week_1/eda/eda_stats.json:11-109`. Hai bản khác dưới `.pytest_tmp/` là đầu ra test cũ (mtime `2026-12-14 10:44:27/28 +07`), không dùng làm nguồn deck. |

## Đối chiếu từng slide

Mỗi hàng là một nhóm claim có cùng bằng chứng và trạng thái. “Đề xuất” `—` nghĩa là không cần sửa theo repo hiện tại. Với `NOT FOUND`, câu thay thế chủ ý bỏ số chưa có artifact. Các đường dẫn là tương đối từ gốc repo.

| Slide | Vị trí | Nội dung trên slide / claim | Bằng chứng trong repo | Trạng thái | Đề xuất sửa |
|---:|---|---|---|---|---|
| 1 | title/body | FraudStream dùng Kafka, HDFS, Cassandra, PySpark/K8s cho dữ liệu bẩn và scoring | `README.md:15-21`; `Makefile:49-60,84-100` | MATCH | — |
| 2 | body | Tên và mã sinh viên năm thành viên | Không có nguồn danh sách nhân sự độc lập trong repo được kiểm | UNVERIFIED | — |
| 3 | body | Mục lục trỏ các phần ở 04, 07, 12, 19, 25 | Tiêu đề phần thực tế ở slide 4, 7, 12, 19, 25 | MATCH | — |
| 4 | title/body | Trang phân phần “Problem & Data Sources” | Nội dung phân phần, không có claim kỹ thuật độc lập | MATCH | — |
| 5 | body/notes | Kafka nhận payment, key `card_id_hash`; event contract 12 trường | `data-generator/schema.py:12-25`; `data-generator/producer.py` (producer gửi key theo card); `infra/kafka/bootstrap_topics.sh:41-45` | MATCH | — |
| 5 | body/notes | Normalize rồi loại invalid/duplicate/late; quyết định APPROVE/REVIEW/BLOCK ghi Cassandra | `data-generator/schema.py:292-320`; `streaming/engine.py:23-41`; `streaming/cassandra_sink.py:6-19` | MATCH | — |
| 6 | body/notes | ULB 284,807 hàng, 492 fraud, 0.173%, zero missing, V1–V28 | `docs/week_1/eda/eda_stats.json:11-19`; `scripts/eda_ulb.py:484` | MATCH | — |
| 6 | body/notes | Simulator có 5 fraud patterns | `data-generator/scenarios.py:12-13,83-116` | MATCH | — |
| 6 | notes Q&A | “12 gateway fault profiles” | `data-generator/producer.py` có dirty feed nhưng không có artifact thống kê 12 profile dưới đúng thuật ngữ này | UNVERIFIED | Ghi “dirty feed với các fault có cấu hình” hoặc dẫn danh sách 12 profile cụ thể. |
| 6 | notes Q&A | Median €22, max €25,691, dải €0–1 và €500–1,000 có fraud rate cao hơn | `docs/week_1/eda/eda_stats.json:26-37,67-109` (`0–1`: 0.005936; `500–1000`: 0.004192; overall 0.001727 tại `:16`) | MATCH | Bỏ chữ “v2 analysis”; dẫn `eda_stats.json`. |
| 6 | alt | `fig1_class_distribution.png` | Ảnh nhúng trong deck, không có file hình tên này trong repo | UNVERIFIED | — |
| 7 | title/body | Trang phân phần Data Quality & Batch Processing | Không có claim định lượng độc lập | MATCH | — |
| 8 | footer | `spark_batch_manifest.json · batch_id=dirty_v2_final` | File **NOT FOUND**; job dùng `batch_id` tham số, `Makefile:84-89` dùng `spark_smoke`; `spark-batch/spark_job.py:143-165` | NOT FOUND | `spark-batch/spark_job.py · manifest theo batch_id` (hoặc dẫn đúng artifact sau khi lưu). |
| 8 | notes | Thứ tự normalize → validate → duplicate → late → feature; manifest đối soát | `data-generator/schema.py:292-320`; `spark-batch/batch_job.py:126-160`; `spark-batch/spark_job.py:152-165` | MATCH | — |
| 8 | notes Q&A | Late simulator được đặt trễ 25–180 phút | `data-generator/producer.py:109-112` lấy `randint(25, 180)` và lùi `event_time` | MATCH | — |
| 8 | alt | `diag_dirty_pipeline_v2.png` | Chỉ có alt của ảnh nhúng; không có file hình độc lập tên này trong repo | UNVERIFIED | Nếu hình mô tả kết quả v2, bỏ số khi chưa có run artifact. |
| 9 | footer/body | `normalize_event_detailed()` đổi `VND 185,000.50`, `IOS_MOBILE`, `Vietnam` thành 185000.50/mobile/VN, hợp lệ | `data-generator/schema.py:87-90,150-160,177-241`; test cụ thể `tests/test_dirty_feed.py:46-72` | MATCH | — |
| 9 | table/notes | Retry khác dạng timestamp nhưng cùng `transaction_id` bị route duplicate sau normalize | `data-generator/schema.py:302-313`; `tests/test_dirty_feed.py:34-40` | MATCH | — |
| 9 | table/notes | `12,34` bị reject | `data-generator/schema.py:90,150-160,261-263`; `tests/test_dirty_feed.py:34-43` | MATCH | — |
| 9 | notes Q&A | Epoch ms, timezone offset, bare hash, invisible chars, overflow, raw card number | `data-generator/schema.py:117-147,163-174,261-282`; `tests/test_dirty_feed.py:46-72` | MATCH | Bỏ chữ “v2 examples” hoặc thay bằng “gateway examples”. |
| 10 | footer/body | Manifest bất biến cho batch 12,124 input, 6,803 curated | `spark_batch_manifest.json` **NOT FOUND**; `spark-batch/batch_job.py:126-160` chỉ là cấu trúc metric, không là run này | NOT FOUND | “Batch manifest ghi các route và số curated; bổ sung run ID và artifact trước khi nêu tổng.” |
| 10 | notes Q&A | 2,246 invalid, 780 duplicate, 2,295 late; 127 JSON, 810 amount, 264 overflow | Không có manifest/run 12,124 hàng; key tương ứng được tính tại `spark-batch/batch_job.py:126-149` | NOT FOUND | Bỏ các số này tới khi có manifest của cùng batch. |
| 10 | notes Q&A | 62.6% = 3,446/5,505; 56% curated | Công thức có tại `spark-batch/batch_job.py:113-149`, nhưng các toán hạng của run **NOT FOUND** | NOT FOUND | “Tỷ lệ phục hồi và curated được tính từ manifest từng batch.” |
| 11 | footer | `spark-batch/spark_job.py · feature_v2` | Cây làm việc `spark-batch/spark_job.py:161` có `feature_v2`; `HEAD:spark-batch/spark_job.py:83` là `feature_v1`; `README.md:19` vẫn v1 | UNVERIFIED | Nếu trình bày code đã commit: `spark-batch/spark_job.py · feature_v1`. Nếu trình bày code local: ghi rõ “feature_v2 (chưa commit, chưa có run artifact)”. |
| 11 | body/notes | Broadcast FX 6 currency, VND, `log1p` | `spark-batch/spark_job.py:21-28,52-57` (chỉ cây làm việc) | MATCH | — |
| 11 | body/notes | Z-score theo channel, |z| ≥ 3, winsor p01/p99 | `spark-batch/spark_job.py:59-76` (chỉ cây làm việc) | MATCH | — |
| 11 | notes Q&A | 114 outlier | `spark-batch/spark_job.py:103-105,123` tính metric, nhưng manifest của run lớn **NOT FOUND** | NOT FOUND | “Số outlier được lưu theo batch trong manifest.” |
| 11 | body/notes | 7 `rangeBetween(-W,-1)` window, 9 feature hành vi, không dùng `rowsBetween` | `spark-batch/spark_job.py:78-100` (7 window; 9 cột hành vi mới, một số cột trung gian bị drop) | MATCH | — |
| 11 | body/notes | Pivot status theo channel, unpivot bằng `stack()` và đối soát tổng | `spark-batch/spark_job.py:107-125,157-160` (chỉ cây làm việc) | MATCH | — |
| 11 | notes Q&A | API 2,250; mobile 2,261; web 2,292; stack tổng 6,803 | Run manifest và output 6,803 **NOT FOUND**; code chỉ lưu `channel_status_pivot` và boolean reconciled tại `spark-batch/spark_job.py:157-160` | NOT FOUND | “Pivot/unpivot đối soát với số curated của batch.” |
| 11 | notes Q&A | Immutable commit marker chặn ghi trùng batch ID | `spark-batch/spark_job.py:143-149,165` kiểm tra thư mục manifest trước khi ghi | MATCH | Gọi chính xác “thư mục manifest `batch_id=...` là commit marker”. |
| 12 | title/body | Trang phân phần kiến trúc, Kafka/HDFS/Cassandra/Spark SQL | `Makefile:49-60,84-100`; `infra/` | MATCH | — |
| 13 | title/footer | Kind cluster tên `fraudstream-cluster`; Python worker là đường live | `infra/kind/kind-cluster.yaml:1-13`; `infra/streaming/streaming-worker.yaml:14-19` | MATCH | — |
| 13 | notes | “Spark Structured Streaming also reads Kafka and runs as a separate checkpointed query” trên kiến trúc Kind | Có entry point `streaming/spark_structured_job.py:64-76`, nhưng `Makefile:116-122` và `infra/streaming/streaming-worker.yaml:14-19` chỉ deploy Python worker; không có manifest Spark pod trong `infra/` | MISMATCH | “Spark Structured Streaming là entry point riêng, chưa nằm trong deployment Kind được kiểm.” |
| 13 | notes Q&A | V2 local p50 0.015 ms, Cassandra synchronous 4.3 ms | `local_stress_test.json` **NOT FOUND**; `streaming/cassandra_sink.py:6-19` có ghi đồng bộ nhưng không có phép đo 4.3 ms | NOT FOUND | Bỏ hai latency hoặc gắn artifact và phương pháp đo cụ thể. |
| 13 | alt/notes | Ảnh mới `diag_lambda_v3.png` khớp chữ/notes | Alt đọc được; theo yêu cầu không render/đọc hình nên không thể xác nhận các nhãn trong ảnh | UNVERIFIED | Đối chiếu thủ công chữ trong ảnh với câu Spark ở notes; không sửa ảnh. |
| 14 | body/notes | Kind v1.34.11, quota CPU/RAM, Kafka/HDFS/Cassandra stateful, UI/scoring/monitoring deployment | `infra/kind/kind-cluster.yaml:9-13`; `infra/platform/01-resource-quota.yaml`; `Makefile:49-56,116-122` | MATCH | — |
| 14 | body/notes | 4 PVC, 5+5+8+5=23 GiB | `infra/kafka/kafka.yaml` PVC; `infra/hdfs/hdfs-namenode.yaml:256`; `infra/hdfs/hdfs-datanode.yaml:173`; `infra/cassandra/cassandra-statefulset.yaml:89`; lịch sử Bound `docs/checkpoints/checkpoint_1.md:379-383` | MATCH | — |
| 14 | body | “9 / 9 Running, Verified via kubectl and KSM” | `docs/checkpoints/final_acceptance.md:86` nêu lịch sử chín workload Ready; không chạy `kubectl` trong audit này | UNVERIFIED | “Lần nghiệm thu 03/11: 9 workload Running/Ready.” |
| 15 | body/notes | Topic 3/3/1/1 partition, retention 7/7/3/30 ngày; KRaft Kafka 3.9.1, PVC 5 GiB | `infra/kafka/bootstrap_topics.sh:41-45`; `infra/kafka/kafka.yaml` image/PVC; `docs/week_2/week_2_test_evidence.md:25-26` | MATCH | — |
| 15 | body/notes | Card key giữ thứ tự theo partition | `data-generator/producer.py` dùng key `card_id_hash`; Kafka bảo đảm thứ tự trong partition; repo cấu hình ở `infra/kafka/bootstrap_topics.sh:41-45` | MATCH | — |
| 15 | notes Q&A | 100 event còn sau broker recreate | Bằng chứng lịch sử `docs/week_2/week_2_test_evidence.md:246-247,308-311`; không kiểm cluster hiện tại | MATCH | Có thể thêm “trong smoke test lịch sử”. |
| 16 | body/notes | HDFS NameNode/DataNode, PVC 5/8 GiB, raw JSONL | `infra/hdfs/hdfs-namenode.yaml:133,256`; `infra/hdfs/hdfs-datanode.yaml:62,173`; `infra/hdfs/setup_datalake.sh` | MATCH | — |
| 16 | body/notes | Curated Parquet date/hour, Snappy | `spark-batch/spark_job.py:103-105` partition date/hour; `.parquet()` không chỉ rõ `compression=snappy` trong code; nghiệm thu lịch sử ghi Snappy tại `docs/checkpoints/final_acceptance.md:18` | UNVERIFIED | “Curated Parquet partition theo ngày/giờ; Snappy theo cấu hình Spark của lần chạy.” |
| 16 | body/notes Q&A | SHA-256 readback khớp; 1 live DataNode, không corrupt | Lịch sử `docs/week_2/week_2_test_evidence.md:293-299`; `infra/hdfs/smoke_test.sh:223-239` có phép kiểm | MATCH | Ghi “đã kiểm trong smoke test lịch sử”. |
| 16 | notes Q&A | Raw file 6.11 MB | `docs/week_2/week_2_test_evidence.md:302-306` chỉ nêu 52,465 bytes của integration run; không tìm thấy nguồn 6.11 MB | NOT FOUND | Bỏ kích thước hoặc dùng “52,465 bytes trong integration run được ghi lại”. |
| 17 | body/notes | PK card cho risk/alert, DESC theo thời gian; read model `feed='recent'`, LIMIT 50 | `infra/cassandra/cql/01-bootstrap.cql:42-43,64-65,72-82`; `dashboard/app.py:548-559` | MATCH | — |
| 17 | notes Q&A | V2 có 35,278 risk, 8,890 alert, 35,276 recent rows | Không có snapshot/CQL count trong checkout; `docs/checkpoints/final_acceptance.md:86-88` chỉ nêu workload/UI, không có ba count | NOT FOUND | “Các bảng risk, alert và recent feed đã được kiểm bằng smoke test; bổ sung snapshot nếu nêu row count.” |
| 17 | notes Q&A | Cassandra PVC 5 GiB | `infra/cassandra/cassandra-statefulset.yaml:89` | MATCH | — |
| 18 | subtitle/body | Optimization workload 6,000 hàng, 12 partition; **là dữ liệu tự sinh**, không phải output job feature | `spark-batch/optimization_job.py:16,31-54,109-112`; `Makefile:98-100` | MATCH | Ghi rõ “6,000-row generated Parquet workload” nếu liên hệ với batch feature ở phần trước. |
| 18 | body/notes | Pruning 4.56×, warm cache 7.30×, broadcast+UDF 3.09× | `execution_plans.json`/`summary.json` **NOT FOUND**; code chỉ đo và ghi thời gian tại `spark-batch/optimization_job.py:58-129` | NOT FOUND | “Code đo pruning, cache và join; bổ sung summary của cùng run trước khi nêu speedup.” |
| 18 | notes Q&A | Plan có PartitionFilters, BroadcastHashJoin, SortMergeJoin | Code dự kiến trích plan `spark-batch/optimization_job.py:102-116`; file `execution_plans.json` **NOT FOUND** trong checkout; checklist lịch sử `docs/checkpoints/final_acceptance.md:84` nói ba kiểm tra `true` | UNVERIFIED | “Lần nghiệm thu ghi các plan flag `true`; đính kèm execution_plans.json để kiểm trực tiếp.” |
| 19 | title/notes | Spark streaming query và offline model thuộc phần live | `streaming/spark_structured_job.py:21-96`; `ml/spark_mllib_train.py:29-54`; deployment chỉ Python worker `infra/streaming/streaming-worker.yaml:14-19` | UNVERIFIED | “Online rules, Spark Structured Streaming entry point, offline MLlib và UI.” |
| 20 | table/notes | 5m/card ≥5; 10m/card failures ≥3; 1h/device distinct cards ≥3; 0/1/2 rules → APPROVE/REVIEW/BLOCK | `streaming/engine.py:31-41` | MATCH | — |
| 20 | notes Q&A | Risk score 0.02/0.60/0.75 | `streaming/engine.py:40-41` | MATCH | — |
| 20 | body/notes | Batch 7 window và online 5m/10m/1h là cùng định nghĩa | Batch loại chính event `rangeBetween(...,-1)` (`spark-batch/spark_job.py:78-99`); online thêm event trước tính và cắt deque (`streaming/engine.py:31-35`); amount_sum_1h không do engine trả | MISMATCH | “Batch dùng lịch sử trước event; online dùng event hiện tại trong deque 5m/10m/1h.” |
| 21 | body/notes | Spark job đọc Kafka, watermark 10 phút, dedup ID, HDFS checkpoint, `foreachBatch` alert + scored JSON, trigger 10s | `streaming/spark_structured_job.py:44-86` | MATCH | — |
| 21 | subtitle/notes | Query Spark chạy alongside Python worker trên Kind | Chỉ `streaming/stream_job.py` được deploy: `infra/streaming/streaming-worker.yaml:14-19`; `Makefile:116-122` không deploy Spark | MISMATCH | “Spark query là entry point riêng; Kind benchmark dùng Python scoring worker.” |
| 21 | notes Q&A | Query progress listener báo input/processing rate, duration, state rows | `streaming/spark_structured_job.py:33-42`; `streaming/metrics.py:7-10` | MATCH | Chỉ mô tả khả năng code, không gọi số đo live. |
| 22 | body/notes | MLlib so LR/RF theo validation PR-AUC, live dùng rule engine | `ml/spark_mllib_train.py:40-51`; `infra/streaming/streaming-worker.yaml:14-19` | MATCH | — |
| 22 | notes Q&A | Split 60/20/20, `feature_v1` 4 feature | `ml/spark_mllib_train.py:17,36-39,51`; split thực tế `randomSplit`, không bảo đảm đúng số hàng tuyệt đối | MATCH | Ghi “tỷ lệ mục tiêu 60/20/20, randomSplit”. |
| 22 | body/notes | Selected LogReg; validation PR-AUC 0.7707, test PR-AUC 0.8445 → 0.845 | `docs/checkpoints/final_acceptance.md:81-84`; `docs/checkpoints/final_system_report.md:90`; `spark_ml_metrics.json` **NOT FOUND**. Là số nghiệm thu lịch sử, không kiểm được JSON gốc | UNVERIFIED | “Nghiệm thu 03/11: LogReg, test PR-AUC 0.8445 (làm tròn 0.845).” |
| 22 | notes Q&A | test F1 0.7480 | `ml/spark_mllib_train.py:51` có key `test_f1`; JSON kết quả **NOT FOUND**, tài liệu nghiệm thu không nêu 0.7480 | NOT FOUND | Bỏ F1 hoặc đính kèm `metrics.json`. |
| 22 | notes/body | MLlib dùng output của job feature batch | `ml/spark_mllib_train.py:19-27,36-39`: tự sinh scenario rồi chạy `StreamingEngine`; `amount_sum_1h` bị gán bằng `event.amount` ở `:26`; không đọc curated Parquet | MISMATCH | “MLlib học từ feature do simulator và online engine tạo; không đọc curated batch.” |
| 22 | notes Q&A | scikit-learn F1 0.046 từ v2 deck | `docs/checkpoints/final_system_report.md:89` có baseline F1 `0.0458` (làm tròn `0.046`), synthetic only; `ml/baseline.py` | MATCH | “Baseline scikit-learn F1 0.0458 (≈0.046), khác workflow.” |
| 23 | body/notes | UI filter BLOCK, search TX/rule, tối đa 50 recent, refresh 5s | `dashboard/app.py:349-391,515-558`; alert reason từ `streaming/engine.py:36-41` | MATCH | — |
| 23 | notes Q&A | Capture có 20 APPROVE/21 REVIEW/9 BLOCK, BLOCK score 0.75 | Ảnh nhúng `ui_dashboard_alerts.png` không được render; code cho score 0.75 (`streaming/engine.py:41`), nhưng không có snapshot count trong repo | UNVERIFIED | Gắn số “trong ảnh chụp” và lưu nguồn capture nếu cần đối soát. |
| 24 | body/notes | 3 target Prometheus, scrape 15s; dashboard Grafana 9 panel | `infra/monitoring/prometheus.yaml:5-13`; `infra/monitoring/grafana.yaml:29-39` | MATCH | — |
| 24 | body/notes Q&A | 3 target healthy, lag về 0, scrape 5–7 ms, peak chart 94/24 events/s | Ảnh nhúng nhưng không render; tài liệu lịch sử chỉ có 3 target `up` (`docs/checkpoints/final_acceptance.md:88`); không có snapshot time series/scrape | UNVERIFIED | “Ảnh chụp giám sát cho thấy ba target up; số peak cần kèm Prometheus snapshot.” |
| 25 | title/notes | Trang phân phần kết quả, verification và roadmap | Không có claim định lượng độc lập | MATCH | — |
| 26 | body/notes | 10,145 incoming; 7,138 scored; 3,007 quarantine =29.6% | `scoring_metrics_raw.txt` **NOT FOUND**; `streaming/metrics.py:3-4` chỉ định nghĩa counter, không là snapshot burst | NOT FOUND | “Route counts được lấy từ counter của một run; bổ sung snapshot có thời điểm bắt đầu/kết thúc.” |
| 26 | notes Q&A | 1,765 invalid/696 duplicate/546 late; 7,038/82/18 decision | Cùng file `scoring_metrics_raw.txt` **NOT FOUND**; phép cộng nội bộ đúng nhưng không xác nhận run | NOT FOUND | Bỏ số chi tiết tới khi có snapshot metric cùng run. |
| 26 | body/notes | Tỉ lệ quyết định 98.6%/1.15%/0.25% | Các mẫu số 7,138/decision count chỉ nằm trong deck; raw snapshot **NOT FOUND** | NOT FOUND | “Decision mix của scored events trong run đã lưu.” |
| 27 | body/notes | 100,000 dirty, 58.3k/s, p95 0.019 ms; clean 49,974/s | `local_stress_test.json` **NOT FOUND**; `scripts/benchmark_streaming.py:8-16` chỉ sinh clean normal và p50/p95, không hỗ trợ dirty profile này | NOT FOUND | “In-process scoring benchmark; bổ sung local_stress_test.json và lệnh sinh dirty feed.” |
| 27 | notes Q&A | p50 0.015, p99 0.027; 1K/10K/50K rate và latency chi tiết | `local_stress_test.json` **NOT FOUND**; benchmark repo không tính p99 (`scripts/benchmark_streaming.py:13`) | NOT FOUND | Bỏ các percentile/rate không có artifact. |
| 28 | body/notes | Kind 10,145 dirty; Kafka peak 3,065/s; end-to-end peak 232/s; lag 0 | `cluster_e2e_stress.json` **NOT FOUND**; `streaming/stream_job.py:34-43` có metric lag nhưng không có kết quả run | NOT FOUND | “Kind burst dùng một scoring worker; bổ sung cluster_e2e_stress.json trước khi nêu tốc độ.” |
| 28 | notes Q&A | 3 stages 1,053/3,083/6,009; 90/191/232/s; 670/1,918/3,065/s; 11.7/16.2/25.9 s; 24/32/44 alert | `cluster_e2e_stress.json` **NOT FOUND**; không có per-stage log trong checkout | NOT FOUND | Bỏ bảng số stage tới khi có run artifact. |
| 28 | notes | “Synchronous Cassandra writes are the main bottleneck” | Có ghi đồng bộ `streaming/stream_job.py:34-38`, `streaming/cassandra_sink.py:6-19`; không có profiling so sánh stage hoặc thử nghiệm async | UNVERIFIED | “Cassandra writes đang đồng bộ; cần profile để xác định nút thắt chính.” |
| 28 | notes Q&A | V2 dự phóng ≥1,850 events/s sau scale/batch writes | Không có mô hình dự phóng hoặc benchmark scale trong repo | NOT FOUND | “Scale workers và batch writes là hướng cần thử nghiệm.” |
| 28 | notes | Counter Prometheus là số của riêng burst | `streaming/metrics.py:3-4` dùng `Counter` (tích lũy theo process); không thấy baseline/reset/run ID trong snapshot **NOT FOUND** | UNVERIFIED | “Dùng chênh lệch counter theo mốc run; ghi rõ reset/restart khi đối soát.” |
| 29 | table/notes | “38 / 38 pytest passed” | Đã chạy một lần trong audit này: `38 passed`; `Makefile:81-82` | MATCH | — |
| 29 | table/notes | Batch ETL, Spark SQL, MLlib, HDFS, Kind, UI/monitoring đều PASS cho deck v4 | Lịch sử có `docs/checkpoints/final_acceptance.md:77-88`, nhưng ghi batch fixture 4 dòng, 35 test ở 03/11; không có artifact các run lớn của slide 10/18/22/28 | UNVERIFIED | “Các hạng mục đã qua nghiệm thu lịch sử theo fixture/cluster local; số của deck v4 cần artifact run tương ứng.” |
| 29 | table/notes | Spark Structured Streaming được verify trong Kind scorecard | Checklist nêu Structured Kafka smoke `docs/checkpoints/final_acceptance.md:20,33`; không có Spark deployment manifest/pod trong `infra/streaming/`; `Makefile:116-122` deploy worker Python | UNVERIFIED | “Spark Structured Streaming có entry point/checklist riêng; chưa có pod Kind trong deployment hiện tại.” |
| 29 | body | Single-replica storage; production HA/security cần verify riêng | `infra/streaming/streaming-worker.yaml:7`; `infra/cassandra/cassandra-statefulset.yaml:12`; `infra/hdfs/hdfs-namenode.yaml:133`; `infra/hdfs/hdfs-datanode.yaml:62` | MATCH | — |
| 30 | body/notes | Cleaning, PySpark features, Kafka/HDFS/Cassandra, rule decisions có trace | `data-generator/schema.py:177-320`; `spark-batch/spark_job.py:31-126`; `streaming/engine.py:36-41`; `streaming/cassandra_sink.py:6-19` | MATCH | — |
| 30 | body/notes | Scale worker, Cassandra async batch, shadow-test ML là roadmap | Current worker 1 replica `infra/streaming/streaming-worker.yaml:7`; writes đồng bộ `streaming/cassandra_sink.py:6-19`; MLlib offline `ml/spark_mllib_train.py:29-54` | MATCH | Gọi rõ là “priorities to test”, chưa là kết quả đạt được. |

## Ưu tiên sửa

1. **Kiến trúc và nguồn feature:** slide 13 và 21 đang diễn đạt Spark Structured Streaming như một query chạy trong Kind, trong khi manifest deploy Python worker. Slide 22 dễ khiến người nghe hiểu MLlib ăn curated batch v2, nhưng trainer tự sinh scenario và dùng `feature_v1`. Slide 20 cần tách định nghĩa window batch (loại event hiện tại) và online (gồm event hiện tại). Xem các dòng chứng cứ trong bảng.
2. **Số liệu batch và burst không có artifact:** slide 8, 10, 11 (114/outcome 6,803), 18 (các speedup), 22 (F1 0.7480), 26–28. Đặc biệt footer của deck nêu các tên file không có trong checkout. Giữ cấu trúc code/logic; tạm bỏ số run tới khi có manifest, metrics, logs có run ID và thời điểm.
3. **`feature_v2` chỉ có trong sửa đổi cục bộ:** slide 11 cần nói rõ version đã commit hay working tree. Nếu nộp từ `HEAD`, các mô tả FX/Z-score/pivot là vượt quá code đã commit. `README.md:19`, `docs/checkpoints/final_acceptance.md:28`, `ml/spark_mllib_train.py:51` vẫn là v1.
4. **Notes cũ “V2”:** slide 13 (4.3 ms), 17 (Cassandra counts), 18 (speedups), 28 (1,850/s) thiếu nguồn; slide 6 EDA và slide 22 F1 baseline có nguồn khác trong repo nên chỉ cần đổi cách dẫn. Slide 9 ví dụ normalize có test hiện tại.
5. **Nguồn hình và môi trường:** slide 13 ảnh mới không được đối chiếu thị giác theo phạm vi audit; slide 14 “9/9” và slide 24 target/lag là kết quả lịch sử hoặc ảnh chụp, không phải quan sát cluster hiện tại. Slide 16 “6.11 MB” không có nguồn tương ứng trong checkout.

## Footer nguồn không tồn tại / tên không chính xác

| Slide | Footer deck | Kết quả tìm | Thay thế phù hợp |
|---:|---|---|---|
| 8 | `spark_batch_manifest.json` | **NOT FOUND** | `spark-batch/spark_job.py` hoặc đường dẫn manifest thật của batch đã lưu. |
| 10 | `spark_batch_manifest.json` | **NOT FOUND** | Như slide 8. |
| 14 | `01-resource-quota.yaml` | Có tại `infra/platform/01-resource-quota.yaml` | Ghi đường dẫn đầy đủ. |
| 15 | `bootstrap_topics.sh` | Có tại `infra/kafka/bootstrap_topics.sh` | Ghi đường dẫn đầy đủ. |
| 16 | `hdfs-datanode.yaml` | Có tại `infra/hdfs/hdfs-datanode.yaml` | Ghi đường dẫn đầy đủ. |
| 17 | `statefulset.yaml` | **NOT FOUND** dưới tên đó; file thật `infra/cassandra/cassandra-statefulset.yaml` | Dùng tên file thật. |
| 18 | `execution_plans.json` | **NOT FOUND**; code dự kiến sinh ở `out/spark-optimization/execution_plans.json` | Dẫn code hoặc lưu artifact. |
| 22 | `spark_ml_metrics.json` | **NOT FOUND**; trainer ghi `out/models/spark-mllib-v1/metrics.json` nếu chạy | Dẫn đúng tên file và lưu artifact. |
| 26 | `scoring_metrics_raw.txt` | **NOT FOUND** | Dẫn snapshot Prometheus có run ID. |
| 27 | `local_stress_test.json` | **NOT FOUND** | Dẫn benchmark artifact thật sau khi lưu. |
| 28 | `cluster_e2e_stress.json` | **NOT FOUND** | Dẫn cluster run artifact thật sau khi lưu. |

Các footer còn lại là tên file tồn tại, nhãn mô tả chung (ví dụ “Live captures”, “Final Report”) hoặc nhãn môn học. Footer slide 11 trỏ file có thật nhưng version `feature_v2` chỉ có trong working tree. Tên alt của ảnh nhúng là metadata trong PPTX, không phải đường dẫn file nguồn trong repo.
