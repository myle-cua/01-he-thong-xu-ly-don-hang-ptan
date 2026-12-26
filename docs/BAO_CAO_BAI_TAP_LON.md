# BÁO CÁO BÀI TẬP LỚN
**Học phần:** Phát triển ứng dụng phân tán  
**Đề tài 01:** Hệ thống xử lý đơn hàng và thông báo trạng thái phân tán

---

## 1. Giới thiệu bài toán
Trong các hệ thống thương mại điện tử hoặc quản lý đơn hàng hiện đại, việc xử lý đơn hàng (kiểm tra tồn kho, xác thực thanh toán, đóng gói) thường tốn thời gian và không nên chặn (block) luồng phản hồi HTTP của người dùng. Nếu thực hiện đồng bộ trong một tiến trình duy nhất, hệ thống dễ bị nghẽn cổ chai, khó mở rộng và mất khả năng phản hồi khi một thành phần gặp sự cố.

Bài tập lớn xây dựng một **Hệ thống xử lý đơn hàng và thông báo trạng thái phân tán** đáp ứng:
- Tiếp nhận đơn hàng nhanh qua REST Minimal API và phản hồi ngay trạng thái `Pending`.
- Đẩy yêu cầu xử lý qua hàng đợi **RabbitMQ** để **OrderWorker** xử lý bất đồng bộ độc lập.
- Lưu trữ bền vững dữ liệu đơn hàng, chi tiết sản phẩm, lịch sử trạng thái và Outbox trên **PostgreSQL**.
- Phát sự kiện thay đổi trạng thái qua RabbitMQ tới **NotificationService** để đẩy thông báo thời gian thực (realtime) đến Client bằng **SignalR**.

---

## 2. Phân tích yêu cầu

### 2.1. Yêu cầu chức năng
1. Tạo đơn hàng mới từ Client gồm: thông tin khách hàng, danh sách sản phẩm, số lượng, đơn giá, ghi chú và tùy chọn mô phỏng lỗi.
2. Lưu thông tin đơn hàng vào PostgreSQL ở trạng thái khởi tạo `Pending` kèm thời điểm tạo đơn.
3. Đưa yêu cầu xử lý đơn hàng vào RabbitMQ (`order.created` -> `order.processing`).
4. `OrderWorker` nhận message và xử lý bất đồng bộ, cập nhật luồng trạng thái:
   - `Pending -> Processing -> Completed` (khi đơn hàng hợp lệ).
   - `Pending -> Processing -> Failed` (khi lỗi mô phỏng `SimulateFailure = true`, số lượng vượt giới hạn tồn kho `> 100`, hoặc sản phẩm hết hàng).
5. Phát sự kiện thay đổi trạng thái (`order.status.changed`) lên RabbitMQ mỗi khi chuyển trạng thái.
6. `NotificationService` tiêu thụ sự kiện trạng thái và gửi thông báo realtime đến Client qua SignalR (`OrderStatusChanged`, `OrderUpdated`).
7. Tra cứu danh sách đơn hàng (`GET /orders` hỗ trợ lọc theo trạng thái, tìm kiếm theo khách hàng/mã đơn) và tra cứu chi tiết (`GET /orders/{id}` theo UUID hoặc `OrderCode`).

### 2.2. Yêu cầu kỹ thuật & phi chức năng
- **Ngôn ngữ & nền tảng:** C#, `.NET 10`, ASP.NET Core Minimal API.
- **Đóng gói & điều phối:** Mỗi service .NET có `Dockerfile` riêng, chạy toàn hệ thống bằng `docker-compose.yml` trên Docker bridge network (`order-network`), giao tiếp qua service name (`postgres`, `rabbitmq`, `order-api`, `order-worker`, `notification-service`, `order-web`).
- **Tách cấu hình môi trường:** Connection string, thông số RabbitMQ, URL service và port được cấu hình qua biến môi trường / `.env` / `appsettings.json`.
- **Khả năng phục hồi & mở rộng:** Retry + backoff, Transactional Outbox, Idempotent consumer, Dead-Letter Queue (DLQ), Correlation ID (`X-Correlation-Id`), Health check (`/health`), lịch sử chuyển trạng thái (`order_status_history`).

---

## 3. Kiến trúc hệ thống

```mermaid
flowchart LR
    Client["OrderWebClient (Web UI / SignalR Client)"]
    API["OrderApi (.NET 10 Minimal API)"]
    DB[("PostgreSQL (orders, items, history, outbox)")]
    RMQ["RabbitMQ (orders.events / orders.dlx)"]
    Worker["OrderWorker (.NET 10 Worker)"]
    Notif["NotificationService (ASP.NET Core + SignalR)"]

    Client -- "REST (POST/GET /orders)" --> API
    API -- "EF Core + Outbox" --> DB
    API -- "Publish order.created" --> RMQ
    RMQ -- "Consume order.processing" --> Worker
    Worker -- "Update Status & Outbox" --> DB
    Worker -- "Publish order.status.changed" --> RMQ
    RMQ -- "Consume notification.order.status" --> Notif
    Notif -- "SignalR Push (OrderStatusChanged)" --> Client
```

### Bảng các thành phần triển khai
| Thành phần | Project | Cổng (Docker Host -> Container) | Vai trò |
|---|---|---|---|
| **OrderApi** | `src/OrderApi` | `5001 -> 8080` | Minimal API tiếp nhận, tra cứu đơn hàng, ghi DB & Outbox |
| **OrderWorker** | `src/OrderWorker` | Worker nền | Tiêu thụ `order.processing`, xử lý bất đồng bộ, cập nhật trạng thái |
| **NotificationService** | `src/NotificationService` | `5002 -> 8080` | Tiêu thụ `notification.order.status`, SignalR Hub `/hubs/orders` |
| **OrderWebClient** | `src/OrderWebClient` | `5000 -> 8080` | Web App giao diện tạo/tra cứu đơn và nhận SignalR realtime |
| **PostgreSQL** | `postgres:17-alpine` | `5432 -> 5432` | CSDL lưu `orders`, `order_items`, `order_status_history`, `outbox_messages` |
| **RabbitMQ** | `rabbitmq:4-management-alpine` | `5672`, `15672` | Message Broker điều phối các hàng đợi và DLQ |

---

## 4. Thiết kế dữ liệu & Cơ chế giao tiếp phân tán

### 4.1. Mô hình dữ liệu PostgreSQL (`OrderData`)
- `orders`: `Id` (UUID), `OrderCode` (unique), `CustomerName`, `CustomerEmail`, `Status` (`Pending` | `Processing` | `Completed` | `Failed`), `FailureReason`, `Notes`, `SimulateFailure`, `TotalQuantity`, `TotalAmount`, `CreatedAt`, `UpdatedAt`, `CompletedAt`, `CorrelationId`, `DispatchStatus`.
- `order_items`: `Id`, `OrderId` (FK), `ProductName`, `Quantity`, `UnitPrice`.
- `order_status_history`: Lưu vết đầy đủ mọi chuyển đổi trạng thái (`FromStatus`, `ToStatus`, `Reason`, `CorrelationId`, `ChangedAt`).
- `outbox_messages`: Đảm bảo mẫu **Transactional Outbox** khi RabbitMQ tạm thời gián đoạn.

### 4.2. Topology RabbitMQ (`RabbitMqTopology`)
- **Exchange chính:** `orders.events` (`topic`, `durable = true`).
- **Dead-Letter Exchange:** `orders.dlx` (`direct`, `durable = true`).
- **Queue xử lý đơn:** `order.processing` (routing key `order.created`), gắn DLQ `order.processing.dlq`.
- **Queue thông báo:** `notification.order.status` (routing key `order.status.changed`), gắn DLQ `notification.order.status.dlq`.

### 4.3. Giao tiếp thời gian thực SignalR (`OrderNotificationHub`)
- Endpoint Hub: `/hubs/orders`.
- Sự kiện đẩy xuống Client:
  - `OrderStatusChanged` tới tất cả client để cập nhật bảng đơn hàng và feed sự kiện realtime.
  - `OrderUpdated` tới nhóm `order:{orderId}` cho client đăng ký theo dõi từng đơn cụ thể qua `SubscribeOrder` / `UnsubscribeOrder`.

---

## 5. Cơ chế chịu lỗi, phục hồi & tính năng mở rộng
1. **Transactional Outbox (`OrderOutboxDispatcher` & `OutboxRelayBackgroundService`):** Nếu RabbitMQ ngừng hoạt động khi `POST /orders` được gọi, đơn hàng vẫn được lưu an toàn vào PostgreSQL và tự động gửi bù lên RabbitMQ ngay khi broker hoạt động trở lại.
2. **Idempotent Consumer:** `OrderWorker` kiểm tra trạng thái đơn hàng trước khi xử lý; các message trùng lặp đối với đơn đã ở trạng thái kết thúc (`Completed` hoặc `Failed`) được bỏ qua an toàn và `ACK`. Nếu Worker dừng giữa chừng ở trạng thái `Processing`, khi khởi động lại hệ thống tiếp tục hoàn tất từ `Processing` mà không tạo bản ghi lịch sử trùng.
3. **Dead-Letter Queue (DLQ):** Message lỗi JSON hoặc tham chiếu `OrderId` không tồn tại được `BasicNack(requeue: false)` để chuyển vào hàng đợi DLQ phục vụ kiểm tra.
4. **PostgreSQL Advisory Lock:** Khi `OrderApi` và `OrderWorker` khởi động song song trên CSDL trống, `pg_advisory_lock` đảm bảo việc khởi tạo schema `EnsureCreatedAsync` diễn ra tuần tự không xung đột.
5. **Correlation ID & Structured Logging:** Middleware tạo/lan truyền `X-Correlation-Id` từ REST API qua header RabbitMQ (`CorrelationId`) tới Worker và NotificationService để dễ dàng truy vết luồng xử lý.

---

## 6. Triển khai, kiểm thử và đánh giá

### 6.1. Triển khai bằng Docker Compose
Khởi chạy toàn bộ 6 container bằng lệnh:
```bash
docker compose up --build
```
Truy cập Web Client tại `http://localhost:5000`, RabbitMQ Management tại `http://localhost:15672`.

### 6.2. Kiểm thử tự động
Dự án `tests/DistributedOrderSystem.Tests` (xUnit + EF Core InMemory) kiểm thử các kịch bản:
- Validation đầu vào `POST /orders`, tạo đơn thành công (`201 Created`), lưu lịch sử và outbox.
- Khả năng chịu lỗi khi RabbitMQ ngắt kết nối (`PendingOutboxRetry`) và gửi bù qua `OutboxRelay`.
- Tra cứu danh sách `GET /orders` (lọc `status`, `customer`) và chi tiết `GET /orders/{id}` (theo UUID và `OrderCode`).
- `OrderProcessor` xử lý luồng `Pending -> Processing -> Completed` và các nhánh `Failed` (`SimulateFailure`, `Quantity > MaxItemQuantity`, sản phẩm hết hàng).
- Idempotency, xử lý lại đơn bị gián đoạn ở `Processing` và điều hướng đơn không tồn tại sang DLQ.

### 6.3. Đánh giá
Hệ thống đã đáp ứng đầy đủ các yêu cầu bắt buộc của **Hướng dẫn chung** và **Đề tài 01**, đồng thời tích hợp hoàn chỉnh các cơ chế mở rộng quan trọng của kiến trúc hướng sự kiện (Outbox, DLQ, Idempotency, Correlation ID, Health check).
