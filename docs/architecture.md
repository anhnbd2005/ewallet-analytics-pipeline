# Architecture Overview

## 1. Kiến trúc triển khai hiện tại

Hệ thống được chia thành hai luồng chính:

- **Control plane:** Airflow lập lịch và kích hoạt producer hằng ngày.
- **Data plane:** dữ liệu đi từ Producer qua Kafka, Spark,
  ClickHouse và được trực quan hóa trên Metabase.

```text
                       Airflow
                          |
                   lịch chạy hằng ngày
                          v
Python Producer -> Kafka -> Spark Structured Streaming
                                  |
                                  v
                              ClickHouse
                    +-------------+-------------+
                    |                           |
        fact_wallet_transaction    rejected_wallet_transaction
                    |                           |
                    +-------------+-------------+
                                  |
                                  v
                               Metabase
```

## 2. Luồng xử lý dữ liệu

Airflow kích hoạt producer theo lịch hằng ngày.
Producer sinh dữ liệu giao dịch và gửi JSON vào Kafka.
Spark Structured Streaming đọc message mới từ Kafka.
Spark phân tích, chuẩn hóa và kiểm tra chất lượng dữ liệu.
Giao dịch hợp lệ được ghi vào `fact_wallet_transaction`.
Bản ghi không hợp lệ được ghi vào `rejected_wallet_transaction`.
Metabase truy vấn ClickHouse để hiển thị dashboard.

## 3. Nguồn dữ liệu của dashboard

Các card nghiệp vụ truy vấn trực tiếp:

- `fact_wallet_transaction`

Hai card chất lượng dữ liệu truy vấn:

- `vw_data_quality_events`

Airflow không nằm trên đường truyền dữ liệu sau ClickHouse.
Airflow chỉ đóng vai trò điều phối lịch chạy producer.