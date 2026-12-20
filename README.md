# Đề tài 01: Hệ thống xử lý đơn hàng và thông báo trạng thái phân tán

Kho lưu trữ nộp bài thực hành môn **Phát triển ứng dụng phân tán** (năm 3 CNTT), xây dựng bằng **.NET 9 (`.slnx`)**, **PostgreSQL**, **RabbitMQ (MassTransit)** và **SignalR**, kèm báo cáo Word chi tiết.

## Kiến trúc và cấu trúc thư mục

- `DistributedOrderProcessing.slnx`: File solution quản lý 5 project `.NET 9`.
- `docker-compose.yml`: Khởi chạy PostgreSQL (`5432`) và RabbitMQ (`5672`, management UI `15672`).
- `src/OrderSystem.Contracts`: Enum `OrderStatus` (`Pending`, `Processing`, `Completed`, `Failed`), DTO và các event (`OrderCreatedEvent`, `OrderStatusChangedEvent`).
- `src/OrderSystem.OrderApi`: REST API (`POST /orders`, `GET /orders`, `GET /orders/{id}`) tích hợp EF Core Outbox/Inbox của MassTransit.
- `src/OrderSystem.OrderWorker`: Worker xử lý bất đồng bộ theo sự kiện `OrderCreatedEvent`, có kiểm tra idempotency và phát `OrderStatusChangedEvent`.
- `src/OrderSystem.NotificationService`: SignalR Hub (`/hubs/orders`) phân nhóm theo `customerId` và đẩy sự kiện `OrderStatusUpdated`.
- `src/OrderSystem.ClientDemo`: Client console minh họa kết nối SignalR, join group và gửi đơn hàng.
- `Bao_cao_De_tai_01_He_thong_xu_ly_don_hang_phan_tan.docx`: Báo cáo cơ sở lý thuyết, dẫn chứng kỹ thuật, luồng trạng thái và kịch bản kiểm thử.

## Hướng dẫn chạy thực hành

1. Khởi động hạ tầng PostgreSQL và RabbitMQ:

```bash
docker compose up -d
