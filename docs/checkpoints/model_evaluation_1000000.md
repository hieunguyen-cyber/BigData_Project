# FraudStream — Kết quả kiểm thử Logistic Regression trên 1.000.000 event

**Model** `logistic-synthetic-v2` · **Seed** `20261221` · **Topic Kafka** `fraudstream-model-eval-1408029c30`.

## Phạm vi và cách đo

- Dữ liệu giao dịch **giả lập có nhãn**; nhãn được xác định từ kịch bản và vị trí event, độc lập với điểm model.
- Chạy qua Kafka thật trên Kind, 8 partition và cùng image/model của worker deploy. Consumer test dùng đúng `StreamingEngine`, đối chiếu offset và transaction ID. Topic test riêng; phép đo 1 triệu event kết thúc ở bước chấm điểm.
- Dashboard, Prometheus và Grafana được mở và kiểm tra HTTP 200. Worker Cassandra phục vụ dashboard được xác minh riêng; thời gian dưới đây đo Kafka → chấm điểm trong benchmark.
- Average precision (AP) và ROC-AUC tính từ toàn bộ điểm, gom các điểm bằng nhau. Accuracy, precision, recall và F1 tính theo ngưỡng quyết định của model deploy.

## Dữ liệu và đối soát

- Đã gửi **1,000,000**, nhận và chấm điểm **1,000,000**, bao phủ **100,00%**.
- Nhãn gian lận **32,625 (3.26%)**; nhãn bình thường **967,375 (96.74%)**.
- Không có event vào các nhánh invalid, duplicate hoặc late. Baseline luôn dự đoán bình thường có accuracy **96.74%**, recall **0,00%**, AP tương ứng tỷ lệ lớp dương **3.26%**.

## Chất lượng phân loại

Ngưỡng REVIEW: 0.969214. Ngưỡng BLOCK: 0.969969.

| Chỉ số | REVIEW hoặc BLOCK | Chỉ BLOCK |
|---|---:|---:|
| Accuracy | 77.26% | 82.89% |
| Precision | 12.55% | 16.01% |
| Recall | 100.00% | 100.00% |
| F1 | 22.30% | 27.61% |
| Specificity | 76.50% | 82.31% |
| False positive rate | 23.50% | 17.69% |
| Balanced accuracy | 88.25% | 91.16% |
| TP | 32,625 | 32,625 |
| FP | 227,375 | 171,119 |
| TN | 740,000 | 796,256 |
| FN | 0 | 0 |

- **Average precision (PR-AUC dạng AP)** 0.336745. **ROC-AUC** 0.963592.

| Nhãn | APPROVE | REVIEW | BLOCK |
|---|---:|---:|---:|
| Bình thường | 740,000 | 56,256 | 171,119 |
| Gian lận | 0 | 0 | 32,625 |

## Kết quả theo kịch bản

| Kịch bản | Tổng | Gian lận | TP | FP | TN | FN | Recall | FPR |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Số tiền tăng đột biến | 10,000 | 1,250 | 1,250 | 7,500 | 1,250 | 0 | 100.00% | 85.71% |
| Card testing | 13,000 | 9,750 | 9,750 | 1,625 | 1,625 | 0 | 100.00% | 50.00% |
| Gian lận dùng chung thiết bị | 12,000 | 6,000 | 6,000 | 4,500 | 1,500 | 0 | 100.00% | 75.00% |
| Bình thường, nhiều thẻ | 820,000 | 0 | 0 | 102,500 | 717,500 | 0 | — | 12.50% |
| Bình thường, thanh toán lại | 30,000 | 0 | 0 | 26,250 | 3,750 | 0 | — | 87.50% |
| Bình thường, giao dịch lặp | 70,000 | 0 | 0 | 61,250 | 8,750 | 0 | — | 87.50% |
| Bình thường, dùng chung thiết bị | 20,000 | 0 | 0 | 17,500 | 2,500 | 0 | — | 87.50% |
| Gian lận velocity | 25,000 | 15,625 | 15,625 | 6,250 | 3,125 | 0 | 100.00% | 66.67% |

## Hiệu năng Kafka → chấm điểm

| Chỉ số | Kết quả |
|---|---:|
| Gửi vào Kafka | 125.19 s · 7,988 event/s |
| Từ khi producer bắt đầu đến khi chấm xong event cuối | 125.20 s · 7,987 event/s |
| Thời gian engine p50 / p95 / p99 | 21 / 64 / 120 µs |
| Từ timestamp gửi Kafka đến khi chấm xong p50 / p95 / p99 | 104 / 221 / 550 ms |

## Kết luận đưa vào slide

- Chấm đủ **1.000.000/1.000.000** event qua Kafka trên Kind. Gắn cờ được **100.00%** giao dịch gian lận giả lập, với **12.55%** precision và **23.50%** FPR.
- Có **171,119** giao dịch bình thường bị BLOCK. Quy mô báo động nhầm là chỉ số quan trọng để đánh giá ngưỡng quyết định và sự khác biệt giữa dữ liệu train giả lập đơn giản với các kịch bản lành tính khó hơn trong bài kiểm thử.
- Kết quả phản ánh hệ thống chạy thật trên Kind với dữ liệu được kiểm soát, và cần dữ liệu giao dịch gắn nhãn từ thực tế để kết luận về hiệu quả sản xuất.

[Số liệu gốc của benchmark](model_evaluation_1000000.json).
