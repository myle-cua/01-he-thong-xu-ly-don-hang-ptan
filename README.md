# Đề tài 01 — Hệ thống Xử lý Đơn hàng và Thông báo Trạng thái Phân tán

Hệ thống xử lý đơn hàng theo kiến trúc phân tán trên nền tảng **.NET 10**, sử dụng **ASP.NET Core Minimal API**, **RabbitMQ**, **PostgreSQL (EF Core)**, **Worker Service** và **SignalR** để xử lý đơn hàng bất đồng bộ và đẩy thông báo trạng thái thời gian thực đến Client.

## 1. Kiến trúc hệ thống

```text
OrderWebClient (Web App) ──REST──► OrderApi (.NET 10 Minimal API) ──► RabbitMQ (orders.events / order.created)
         ▲                                    │                                       │
         │                                    ▼                                       ▼
     SignalR                             PostgreSQL ◄────────────────────── OrderWorker (.NET Worker)
         │                                                                            │
         └─────────────── NotificationService ◄── RabbitMQ (order.status.changed) ────┘
```

### Các thành phần chính
- **`src/OrderContracts`**: Chứa API DTO (`CreateOrderRequest`, `OrderDto`, `OrderStatuses`), Integration Events (`OrderCreatedEvent`, `OrderStatusChangedEvent`), cấu hình topology RabbitMQ (`RabbitMqTopology`) với Exchange `orders.events`, Dead-Letter Exchange `orders.dlx` và `RabbitMqConnectionManager` tự kết nối lại.
- **`src/OrderData`**: `OrderDbContext` (EF Core + Npgsql PostgreSQL), các entity (`OrderEntity`, `OrderItemEntity`, `OrderStatusHistoryEntity`, `OutboxMessageEntity`), khởi tạo schema an toàn giữa nhiều service đồng thời bằng PostgreSQL advisory lock (`DatabaseExtensions`), và `OrderOutboxDispatcher` / `OutboxRelayBackgroundService`.
- **`src/OrderApi`**: ASP.NET Core Minimal API (.NET 10) cung cấp `POST /orders`, `GET /orders`, `GET /orders/stats`, `GET /orders/{id}`, `POST /orders/{id}/retry`, `GET /health`. Lưu đơn hàng trạng thái `Pending`, ghi nhận Outbox trong cùng transaction và đẩy yêu cầu vào RabbitMQ. Hỗ trợ `X-Correlation-Id` xuyên suốt request.
- **`src/OrderWorker`**: Worker Service lắng nghe queue `order.processing`, xử lý bất đồng bộ theo luồng `Pending -> Processing -> Completed / Failed`, lưu lịch sử chuyển trạng thái và phát sự kiện `order.status.changed` qua Outbox/RabbitMQ. Hỗ trợ idempotency và chuyển message không hợp lệ sang DLQ (`order.processing.dlq`).
- **`src/NotificationService`**: ASP.NET Core + SignalR Hub (`/hubs/orders`), tiêu thụ sự kiện từ queue `notification.order.status` và đẩy thông báo realtime (`OrderStatusChanged`, `OrderUpdated`) đến các client đang kết nối.
- **`src/OrderWebClient`**: Web App giao diện trực quan cho phép tạo đơn hàng (nhiều sản phẩm, số lượng, đơn giá, tùy chọn mô phỏng lỗi), tra cứu danh sách/lọc trạng thái, xem chi tiết & timeline trạng thái đơn hàng và theo dõi luồng thông báo SignalR realtime.
- **`legacy/`**: Lưu trữ phiên bản prototype ban đầu (.NET 9) và bản nháp báo cáo `.docx` để tham khảo; không nằm trong solution chính hay `docker-compose.yml`.

## 2. API tối thiểu & mở rộng

| Method | Endpoint | Mô tả |
|---|---|---|
| `POST` | `/orders` | Tạo đơn hàng mới (`Pending`), lưu DB và đưa yêu cầu vào RabbitMQ (`201 Created`) |
| `GET` | `/orders` | Tra cứu danh sách đơn hàng (hỗ trợ `?status=`, `?customer=`, `?limit=`) |
| `GET` | `/orders/stats` | Thống kê tổng số đơn theo trạng thái, doanh thu đơn `Completed` và số outbox đang chờ |
| `GET` | `/orders/{id}` | Tra cứu chi tiết đơn hàng theo `Guid` hoặc `OrderCode`, kèm sản phẩm và lịch sử trạng thái |
| `POST` | `/orders/{id}/retry` | Đưa đơn hàng ở trạng thái `Failed` trở lại `Pending` và phát lại vào RabbitMQ (`202 Accepted`) |
| `GET` | `/health` | Kiểm tra tình trạng service, kết nối PostgreSQL và số lượng message outbox đang chờ |

### Quy tắc chuyển trạng thái trong `OrderWorker`
- `Pending -> Processing`: Ngay khi Worker nhận được message từ queue `order.processing`.
- `Processing -> Failed`: Khi `simulateFailure = true`, hoặc có sản phẩm có `quantity > 100` (vượt tồn kho cấu hình `Worker:MaxItemQuantity`), hoặc tên sản phẩm chứa `fail` / `out-of-stock` / `hết hàng`.
- `Processing -> Completed`: Các đơn hàng hợp lệ còn lại sau khi hoàn tất thời gian xử lý bất đồng bộ (`Worker:ProcessingDelayMs`).

## 3. Yêu cầu môi trường

- **Docker Desktop** & **Docker Compose** (khuyến nghị để chạy toàn bộ hệ thống).
- Hoặc **.NET SDK 10.0+** (để build/chạy unit test trực tiếp trên máy).

## 4. Hướng dẫn cài đặt, build và chạy với Docker Compose

1. (Tùy chọn) Sao chép file cấu hình mẫu nếu muốn đổi port hoặc tài khoản mặc định:
   ```bash
   cp .env.example .env
   ```

2. Build và khởi chạy toàn bộ hệ thống:
   ```bash
   docker compose up --build
   ```

3. Truy cập các thành phần sau khi hệ thống sẵn sàng:
   - **Order Web Client (Realtime UI):** http://localhost:5000
   - **Order API:** http://localhost:5001 (ví dụ: `GET http://localhost:5001/orders`)
   - **Notification Service (SignalR Hub):** http://localhost:5002/hubs/orders
   - **RabbitMQ Management UI:** http://localhost:15672 (mặc định: `order_mq` / `order_mq_password_123`)
   - **PostgreSQL:** `localhost:5432` (database `order_system`, user `order_user`)

4. Dừng hệ thống:
   ```bash
   docker compose down
   ```
   (Thêm `-v` nếu muốn xóa volume dữ liệu PostgreSQL và RabbitMQ.)

## 5. Minh họa khả năng chịu lỗi & phục hồi (Demo bảo vệ)

1. **Tạm dừng `order-worker`:**
   ```bash
   docker compose stop order-worker
   ```
   - Vẫn tạo đơn mới qua Web Client hoặc `POST /orders`: đơn được lưu ở trạng thái `Pending` và message nằm bền vững trong queue `order.processing` trên RabbitMQ.
   - Chạy lại Worker:
     ```bash
     docker compose start order-worker
     ```
     Worker lập tức xử lý toàn bộ đơn đang chờ (`Pending -> Processing -> Completed/Failed`) và thông báo bù qua SignalR.

2. **Tạm dừng `notification-service`:**
   ```bash
   docker compose stop notification-service
   ```
   - `OrderApi` và `OrderWorker` vẫn nhận và xử lý đơn hàng bình thường; sự kiện được giữ trong queue `notification.order.status`.
   - Giao diện Web báo trạng thái mất kết nối SignalR và tự động reconnect. Khi chạy lại `notification-service`:
     ```bash
     docker compose start notification-service
     ```
     Client tự kết nối lại, đồng bộ danh sách đơn hàng và tiếp nhận thông báo realtime.

3. **Tạm dừng `rabbitmq`:**
   ```bash
   docker compose stop rabbitmq
   ```
   - Nhờ **Transactional Outbox** (`outbox_messages`), `OrderApi` vẫn nhận đơn `POST /orders` và lưu ở trạng thái `Pending` (`dispatchStatus = PendingOutboxRetry`).
   - Khi chạy lại `docker compose start rabbitmq`, `OutboxRelayBackgroundService` tự động gửi bù toàn bộ đơn chưa phát đi để `OrderWorker` xử lý tiếp mà không mất đơn nào.

## 6. Kiểm thử (Unit Tests) & CI

Chạy toàn bộ unit tests:
```bash
dotnet test DistributedOrderSystem.slnx
```

Workflow GitHub Actions tại `.github/workflows/ci.yml` tự động restore, build (Release) và chạy unit tests mỗi khi push hoặc tạo pull request vào nhánh `main`.

## 7. Kiểm tra nhanh API bằng `curl` hoặc `.http`

Bạn có thể chạy trực tiếp các request mẫu trong [`requests/orders.http`](requests/orders.http) (hỗ trợ VS Code REST Client / Visual Studio / Rider) hoặc dùng `curl`:

```bash
# 1. Tạo đơn hàng hợp lệ
curl -X POST http://localhost:5001/orders \
  -H "Content-Type: application/json" \
  -d "{\"customerName\":\"Nguyễn Văn An\",\"customerEmail\":\"an@example.com\",\"items\":[{\"productName\":\"Laptop Dell XPS 13\",\"quantity\":1,\"unitPrice\":28500000},{\"productName\":\"Chuột không dây\",\"quantity\":2,\"unitPrice\":650000}]}"

# 2. Tạo đơn hàng mô phỏng lỗi (Failed)
curl -X POST http://localhost:5001/orders \
  -H "Content-Type: application/json" \
  -d "{\"customerName\":\"Lê Hoàng Nam\",\"items\":[{\"productName\":\"GPU RTX 5090\",\"quantity\":1,\"unitPrice\":45000000}],\"simulateFailure\":true}"

# 3. Tra cứu danh sách đơn hàng
curl http://localhost:5001/orders

# 4. Tra cứu theo trạng thái
curl "http://localhost:5001/orders?status=Completed"

# 5. Xem thống kê đơn hàng theo trạng thái & doanh thu
curl http://localhost:5001/orders/stats

# 6. Tra cứu chi tiết đơn hàng (thay {id} bằng Guid hoặc OrderCode)
curl http://localhost:5001/orders/{id}

# 7. Thử xử lý lại đơn hàng đang ở trạng thái Failed
curl -X POST http://localhost:5001/orders/{id}/retry
```
