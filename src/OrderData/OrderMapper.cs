using OrderContracts.Contracts;

namespace OrderData;

public static class OrderMapper
{
    public static OrderDto ToOrderDto(OrderEntity entity) =>
        new(
            Id: entity.Id,
            OrderCode: entity.OrderCode,
            CustomerName: entity.CustomerName,
            CustomerEmail: entity.CustomerEmail,
            Status: entity.Status,
            FailureReason: entity.FailureReason,
            Notes: entity.Notes,
            TotalQuantity: entity.TotalQuantity,
            TotalAmount: entity.TotalAmount,
            CreatedAt: entity.CreatedAt,
            UpdatedAt: entity.UpdatedAt,
            CompletedAt: entity.CompletedAt,
            CorrelationId: entity.CorrelationId,
            DispatchStatus: entity.DispatchStatus,
            Items: entity.Items
                .OrderBy(i => i.ProductName, StringComparer.OrdinalIgnoreCase)
                .Select(i => new OrderItemDto(
                    i.Id,
                    i.ProductName,
                    i.Quantity,
                    i.UnitPrice,
                    i.Quantity * i.UnitPrice))
                .ToList(),
            StatusHistory: entity.StatusHistory
                .OrderBy(h => h.ChangedAt)
                .Select(h => new OrderStatusHistoryDto(
                    h.Id,
                    h.FromStatus,
                    h.ToStatus,
                    h.Reason,
                    h.CorrelationId,
                    h.ChangedAt))
                .ToList());
}
