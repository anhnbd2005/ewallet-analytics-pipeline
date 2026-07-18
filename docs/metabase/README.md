# Metabase Dashboard

Thư mục này chứa tài liệu và file export liên quan đến dashboard Metabase của
project.

## File dashboard

- [ewallet_realtime_analytics_dashboard.pdf](./ewallet_realtime_analytics_dashboard.pdf):
  bản PDF export của dashboard **E-Wallet Realtime Analytics**.

## Nhóm biểu đồ đề xuất

| Biểu đồ | Nguồn dữ liệu | Kiểu hiển thị |
| --- | --- | --- |
| Tổng số giao dịch | `fact_wallet_transaction` | Number |
| Tổng giá trị giao dịch thành công | `fact_wallet_transaction` | Number |
| Phân bố trạng thái | `vw_status_summary` | Bar hoặc pie chart |
| Giao dịch theo loại | `vw_transaction_type_summary` | Bar chart |
| Biến động giao dịch theo ngày | `vw_daily_transaction_summary` | Line chart |
| Hoạt động theo ví | `vw_wallet_activity_summary` | Bar chart hoặc table |
| Số bản ghi bị reject theo nguyên nhân | `vw_data_quality_events` hoặc `vw_data_quality_summary` | Bar chart |

## Gợi ý bố cục

Đặt các KPI tổng quan ở hàng đầu tiên để người xem nắm nhanh tình trạng hệ
thống. Các biểu đồ xu hướng và phân loại nên nằm ở giữa dashboard. Nhóm chất
lượng dữ liệu, gồm rejected rate và rejected reason, nên đặt ở cuối hoặc một
khu vực riêng để tách khỏi chỉ số nghiệp vụ.
