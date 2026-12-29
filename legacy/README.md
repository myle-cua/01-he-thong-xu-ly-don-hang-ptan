# Legacy prototype

Thư mục này lưu lại **phiên bản prototype ban đầu** của đề tài (trước khi được tái cấu trúc thành hệ thống hiện tại trong `src/`).

| Nội dung | Mô tả |
|---|---|
| `DistributedOrderProcessing.slnx` | Solution của prototype (.NET 9) |
| `src/OrderSystem.*` | Các project prototype: Contracts, OrderApi, OrderWorker, NotificationService, ClientDemo |
| `Bao_cao_De_tai_01_He_thong_xu_ly_don_hang_phan_tan.docx` | Báo cáo bản đầu (Word) |

> Prototype không còn được build trong CI và không nằm trong `docker-compose.yml`.
> Phiên bản chính thức xem tại [`../src`](../src), solution [`../DistributedOrderSystem.slnx`](../DistributedOrderSystem.slnx)
> và báo cáo [`../docs/BAO_CAO_BAI_TAP_LON.md`](../docs/BAO_CAO_BAI_TAP_LON.md).

Build riêng prototype (yêu cầu .NET SDK 9.0+):

```bash
dotnet build legacy/DistributedOrderProcessing.slnx
```
