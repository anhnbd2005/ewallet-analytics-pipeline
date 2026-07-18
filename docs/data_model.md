# Data Model

## 1. Mô hình dữ liệu đang sử dụng

Phiên bản hiện tại của pipeline sử dụng hai bảng lưu trữ chính trong
ClickHouse:

- `fact_wallet_transaction`
- `rejected_wallet_transaction`

Ngoài ra, hệ thống sử dụng view `vw_data_quality_events` để phục vụ
bộ lọc thời gian và các chỉ số chất lượng dữ liệu trên Metabase.

## 2. Bảng `fact_wallet_transaction`

Bảng lưu các giao dịch đã vượt qua bước kiểm tra của Spark Structured
Streaming.

Grain của bảng là một dòng cho một giao dịch hợp lệ.

Các dashboard card về tổng số giao dịch, tổng giá trị thành công,
tỷ lệ thất bại, xu hướng theo ngày, trạng thái, loại giao dịch và hoạt
động của ví truy vấn trực tiếp bảng này.

## 3. Bảng `rejected_wallet_transaction`

Bảng lưu các message không đáp ứng quy tắc kiểm tra chất lượng dữ liệu.

Ngoài các trường nghiệp vụ có thể phân tích được, bảng còn lưu:

- payload JSON gốc;
- nguyên nhân lỗi;
- Kafka partition;
- Kafka offset;
- Kafka timestamp;
- thời điểm bản ghi bị loại.

Grain của bảng là một dòng cho một message bị từ chối.

## 4. View `vw_data_quality_events`

Đây là view đang được sử dụng trực tiếp trong dashboard.

View hợp nhất dữ liệu hợp lệ và dữ liệu bị loại thành các trường:

- `quality_date`
- `record_result`
- `error_reason`

Hai card sử dụng view này gồm:

- `KPI - Rejected Rate`
- `Rejected Transactions by Error Reason`

View giúp hai card chất lượng dữ liệu sử dụng chung bộ lọc Date Range
với các card nghiệp vụ.

## 5. Các view hỗ trợ

Source code còn định nghĩa một số logical view tổng hợp:

- `vw_daily_transaction_summary`
- `vw_monthly_transaction_summary`
- `vw_transaction_type_summary`
- `vw_status_summary`
- `vw_wallet_activity_summary`
- `vw_data_quality_summary`
- `vw_data_quality_rate`

Các view này được giữ để hỗ trợ truy vấn kiểm tra, phân tích nhanh và
mở rộng hệ thống. Trong phiên bản hiện tại, chúng không phải là nguồn
trực tiếp của dashboard chính.

## 6. Phạm vi schema hiện tại

Pipeline hiện chỉ khởi tạo các bảng đang được sử dụng trực tiếp:

- `fact_wallet_transaction`
- `rejected_wallet_transaction`

Các bảng dimension, bảng aggregate vật lý và seed dữ liệu mẫu thuộc thiết kế
ban đầu đã được loại khỏi source code để tránh nhầm lẫn với luồng dữ liệu
Kafka đang chạy.
