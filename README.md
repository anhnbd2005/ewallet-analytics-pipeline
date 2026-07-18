# E-Wallet Analytics Pipeline

A simulated real-time e-wallet transaction analytics pipeline built with Kafka,
Spark Structured Streaming, ClickHouse, Airflow, Metabase, and Docker.

## 1. Tên và mô tả đề tài

**E-Wallet Analytics Pipeline** xây dựng một pipeline dữ liệu chạy
trên Docker local để mô phỏng giao dịch ví điện tử, xử lý dữ liệu theo thời
gian thực, kiểm tra chất lượng dữ liệu và trực quan hóa các chỉ số nghiệp vụ.

## 2. Kiến trúc

```text
Airflow -> Python Producer -> Kafka
                              |
                              v
                    Spark Structured Streaming
                       |                 |
                       v                 v
             Valid transactions   Rejected transactions
                       |                 |
                       v                 v
                    ClickHouse tables/views
                              |
                              v
                           Metabase
```

Vai trò các công nghệ:

- **Airflow:** lập lịch và kích hoạt producer hằng ngày.
- **Python Producer:** sinh giao dịch ví điện tử giả lập và gửi JSON vào Kafka.
- **Kafka:** nhận và lưu dòng sự kiện giao dịch.
- **Spark Structured Streaming:** đọc Kafka, chuẩn hóa dữ liệu, kiểm tra chất
  lượng và tách bản ghi hợp lệ/bị loại.
- **ClickHouse:** lưu dữ liệu phân tích trong các bảng và view.
- **Metabase:** trực quan hóa dashboard nghiệp vụ và chất lượng dữ liệu.

## 3. Chức năng chính

- Sinh giao dịch ví điện tử giả lập.
- Gửi dữ liệu JSON vào Kafka.
- Spark đọc và chuẩn hóa dữ liệu.
- Kiểm tra chất lượng dữ liệu.
- Tách dữ liệu hợp lệ và dữ liệu bị loại.
- Tự bổ sung `ingested_at` nếu bị thiếu.
- Lưu dữ liệu trong ClickHouse.
- Lập lịch producer bằng Airflow.
- Trực quan hóa bằng Metabase.

## 4. Quy tắc chất lượng dữ liệu

| Vấn đề | Cách xử lý |
| --- | --- |
| Thiếu `transaction_id` | Reject |
| Thiếu `wallet_id` | Reject |
| Thiếu hoặc sai `amount` | Reject |
| `amount <= 0` | Reject |
| Sai `transaction_type` | Reject |
| Sai `status` | Reject |
| Sai `created_at` | Reject |
| Thiếu `ingested_at` | Spark bổ sung bằng thời gian xử lý |

`missing_ingested_at` là lỗi có thể phục hồi trong pipeline. Khi trường này
không có trong message Kafka, Spark tự gán thời điểm xử lý hiện tại thay vì
đưa bản ghi vào bảng reject.

## 5. Cấu trúc thư mục

```text
├── dags/
├── docs/
│   └── metabase/
├── scripts/
├── sql/
│   ├── checks/
│   ├── ddl/
│   ├── queries/
│   └── views/
├── src/
│   ├── producers/
│   └── streaming/
├── .env.example
├── docker-compose.yml
└── README.md
```

## 6. Hướng dẫn chạy

Tạo file `.env` từ file mẫu:

```powershell
Copy-Item .env.example .env
```

Khởi động dịch vụ:

```powershell
docker compose up -d
```

Kiểm tra container:

```powershell
docker compose ps
```

Khởi tạo ClickHouse:

```powershell
.\scripts\init_clickhouse.ps1
```

Kafka topic được service `kafka-init` tạo tự động khi chạy Docker Compose, nên
thông thường không cần chạy script Kafka thủ công. Nếu cần tạo lại topic thủ
công, có thể chạy:

```powershell
.\scripts\init_kafka.ps1
```

## 7. Địa chỉ giao diện

- Airflow: <http://localhost:8080>
- Metabase: <http://localhost:3000>

Tài khoản mặc định được cấu hình trong `.env.example`. Không commit file `.env`
cá nhân lên GitHub vì file này có thể chứa mật khẩu thật.

## 8. Cách trigger producer

Trigger producer qua Airflow UI hoặc PowerShell:

```powershell
docker exec ewallet_airflow_scheduler `
  airflow dags trigger `
  daily_wallet_transaction_producer
```

Backfill producer:

```powershell
docker exec ewallet_airflow_scheduler `
  airflow dags backfill `
  --start-date 2026-07-04 `
  --end-date 2026-07-10 `
  daily_wallet_transaction_producer
```

## 9. Truy vấn dữ liệu

Xem 20 giao dịch hợp lệ mới nhất:

```sql
SELECT *
FROM fact_wallet_transaction
ORDER BY created_at DESC
LIMIT 20;
```

Xem 20 bản ghi bị reject mới nhất:

```sql
SELECT *
FROM rejected_wallet_transaction
ORDER BY rejected_at DESC
LIMIT 20;
```

Có thể chạy query bằng script:

```powershell
.\scripts\run_query.ps1 .\sql\queries\01_explore_transactions.sql
```

## 10. Các dashboard

Tài liệu dashboard và file PDF export được đặt trong
[docs/metabase/](./docs/metabase/).

- Tổng số giao dịch.
- Tổng giá trị giao dịch thành công.
- Phân bố trạng thái.
- Giao dịch theo loại.
- Biến động giao dịch theo ngày.
- Hoạt động theo ví.
- Số bản ghi bị reject theo nguyên nhân.
