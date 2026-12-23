# Đề tài 01: Hệ thống xử lý đơn hàng và thông báo trạng thái phân tán

Kho lưu trữ nộp bài thực hành môn **Phát triển ứng dụng phân tán**.

## Mô tả đề tài
*Xây dựng một hệ thống xử lý đơn hàng theo kiến trúc phân tán. Người dùng có thể tạo đơn hàng và theo dõi trạng thái xử lý. Yêu cầu xử lý đơn hàng được đưa vào hàng đợi để Worker xử lý bất đồng bộ. Khi trạng thái đơn hàng thay đổi, hệ thống phát sự kiện và gửi thông báo thời gian thực đến client.
Kiến trúc tối thiểu của hệ thống:
Client -> Order API -> RabbitMQ -> Order Worker -> RabbitMQ -> Notification Service -> Client
              |                        |
              +------> Database <------+
Các service phải chạy độc lập và giao tiếp với nhau qua các cơ chế phù hợp.

*Chức năng chính
Hệ thống cần thực hiện được các chức năng sau:
Tạo đơn hàng mới từ client.
Lưu thông tin đơn hàng và trạng thái hiện tại.
Đưa yêu cầu xử lý đơn hàng vào RabbitMQ.
Worker nhận và xử lý đơn hàng bất đồng bộ.
Cập nhật trạng thái đơn hàng theo luồng tối thiểu:
Pending -> Processing -> Completed
                      -> Failed
Phát sự kiện khi trạng thái đơn hàng thay đổi.
Notification Service nhận sự kiện và gửi thông báo đến client bằng SignalR.
Tra cứu danh sách, chi tiết và trạng thái đơn hàng.

*API tối thiểu
Hệ thống phải cung cấp tối thiểu các endpoint:
POST /orders
GET  /orders
GET  /orders/{id}
Dữ liệu đơn hàng tối thiểu gồm khách hàng, danh sách sản phẩm, số lượng và thời điểm tạo đơn.

## Mục tiêu và tư duy phân tán
Hệ thống tách rời quá trình tiếp nhận đơn hàng khỏi xử lý nền bất đồng bộ và đẩy trạng thái thời gian thực tới client, tập trung giải quyết 3 bài toán cốt lõi:
1. **Dual-Write / Tính nhất quán DB & Broker:** Sử dụng Transactional Outbox/Inbox của MassTransit với EF Core trên PostgreSQL để sự kiện chỉ được phát đi khi giao dịch cơ sở dữ liệu commit thành công.
2. **At-Least-Once Delivery & Idempotency:** Consumer kiểm tra trạng thái hiện tại của đơn hàng trước khi chuyển trạng thái nhằm chống xử lý trùng lặp khi broker gửi lại bản tin.
3. **Thông báo thời gian thực (Push vs Polling):** SignalR Hub (`/hubs/orders`) phân nhóm theo `customerId` để đẩy `OrderStatusUpdated` đúng đối tượng thay vì bắt client polling liên tục.

## Cấu trúc giải pháp (`.slnx`)
01-he-thong-xu-ly-don-hang-ptan/
├── DistributedOrderProcessing.slnx
├── docker-compose.yml
├── README.md
├── Bao_cao_De_tai_01_He_thong_xu_ly_don_hang_phan_tan.docx
└── src/
    ├── OrderSystem.Contracts/          # Enum OrderStatus, DTO, Event contracts
    ├── OrderSystem.OrderApi/           # REST API + EF Core Outbox/Inbox
    ├── OrderSystem.OrderWorker/        # Consumer xử lý bất đồng bộ + idempotency
    ├── OrderSystem.NotificationService/# SignalR Hub (/hubs/orders) + push event
    └── OrderSystem.ClientDemo/         # Console client kết nối SignalR & tạo đơn

## Yêu cầu môi trường
- **.NET SDK 9.0** (`dotnet --info` để kiểm tra).
- **Docker Desktop** (để chạy PostgreSQL và RabbitMQ theo `docker-compose.yml`).
- **Git** (để clone và quản lý mã nguồn).

## Hướng dẫn chạy thực hành trên Windows
### Bước 1: Clone kho lưu trữ về máy
Mở PowerShell hoặc Windows Terminal:
git clone https://github.com/myle-cua/01-he-thong-xu-ly-don-hang-ptan.git
cd 01-he-thong-xu-ly-don-hang-ptan

### Bước 2: Khởi động PostgreSQL và RabbitMQ
Đảm bảo Docker Desktop đã bật, sau đó chạy tại thư mục gốc chứa `DistributedOrderProcessing.slnx`:
```powershell
docker compose up -d
docker compose ps
```

- PostgreSQL: `localhost:5432`
- RabbitMQ AMQP: `localhost:5672`
- RabbitMQ Management UI: `http://localhost:15672`

### Bước 3: Mở 4 cửa sổ / tab terminal và chạy lần lượt
Mỗi lệnh `dotnet run` giữ tiến trình ở foreground nên cần mở **4 cửa sổ/tab riêng** (từ File Explorer tại thư mục gốc, nhấn thanh địa chỉ → gõ `powershell` → Enter, hoặc mở 4 tab trong Windows Terminal):
1. **Cửa sổ 1 — Order API:**
   ```powershell
   dotnet run --project src/OrderSystem.OrderApi --urls http://localhost:5001
   ```
2. **Cửa sổ 2 — Order Worker:**
   ```powershell
   dotnet run --project src/OrderSystem.OrderWorker
   ```
3. **Cửa sổ 3 — Notification Service (SignalR Hub):**
   ```powershell
   dotnet run --project src/OrderSystem.NotificationService --urls http://localhost:5003
   ```
4. **Cửa sổ 4 — Client Demo:**
   ```powershell
   dotnet run --project src/OrderSystem.ClientDemo
   ```

## Luồng trạng thái và API chính
- **Luồng trạng thái:** `Pending` -> `Processing` -> `Completed` hoặc `Failed`.
- `POST /orders`: Kiểm tra danh sách sản phẩm, tính `TotalAmount`, lưu đơn hàng + Outbox (`OrderCreatedEvent`), trả về `202 Accepted`.
- `GET /orders`: Danh sách đơn hàng kèm `Items`, sắp xếp giảm dần theo `CreatedAt`.
- `GET /orders/{id}`: Chi tiết và trạng thái hiện tại của đơn hàng theo `Guid`.
- **SignalR Hub:** `/hubs/orders` (hỗ trợ tham gia nhóm theo `customerId`, phát `OrderStatusUpdated`).

## Kịch bản kiểm thử đề xuất
1. Khởi chạy đủ `OrderApi`, `OrderWorker`, `NotificationService`, sau đó chạy `ClientDemo` để xác nhận kết nối SignalR và join group khách hàng (`CUST-001`).
2. Gửi đơn có `TotalAmount <= 50000` và quan sát chuyển trạng thái `Pending` -> `Processing` -> `Completed`.
3. Gửi đơn có `TotalAmount > 50000` để kiểm chứng nhánh nghiệp vụ chuyển sang `Failed`.
4. Tạm dừng `OrderWorker`, tạo đơn mới, sau đó bật lại `OrderWorker` để kiểm chứng tính bền vững của queue và idempotency.

## Khắc phục sự cố thường gặp
- **Không nhận lệnh `dotnet` hoặc thiếu `net9.0`:** Cài đặt .NET 9 SDK và mở lại terminal.
- **Lỗi kết nối PostgreSQL / RabbitMQ:** Kiểm tra Docker Desktop đang chạy và xem log bằng `docker compose logs -f`.
- **Xung đột cổng `5001` hoặc `5003`:** Đổi tham số `--urls` sang cổng trống khác.
- **Tránh commit rác khi sửa code:** Thêm file `.gitignore` chuẩn cho `.NET` ở thư mục gốc để không đẩy `bin/`, `obj/`.

## Hạn chế và hướng mở rộng
- Bản thực hành dùng chung bảng dữ liệu giữa API và Worker để thuận tiện chạy local; khi lên production nên áp dụng **Database-per-Service**.
- Bổ sung **Saga / State Machine**, **Dead-Letter Queue (DLQ)**, xác thực Hub SignalR và **OpenTelemetry** distributed tracing.

## Tài liệu tham khảo
- MassTransit RabbitMQ Transport: https://masstransit.io/documentation/transports/rabbitmq
- RabbitMQ Documentation: https://www.rabbitmq.com/docs
- Microservices Patterns — Transactional Outbox: https://microservices.io/patterns/data/transactional-outbox.html
- ASP.NET Core SignalR Overview: https://learn.microsoft.com/aspnet/core/signalr/introduction
