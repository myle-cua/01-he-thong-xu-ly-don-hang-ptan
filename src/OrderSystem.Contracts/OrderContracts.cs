namespace OrderSystem.Contracts;

public enum OrderStatus
{
    Pending = 0,
    Processing = 1,
    Completed = 2,
    Failed = 3
}

public record OrderItemDto(string ProductId, string ProductName, int Quantity, decimal UnitPrice);

public record CreateOrderRequest(
    string CustomerId,
    string CustomerName,
    List<OrderItemDto> Items
);

public record OrderResponse(
    Guid OrderId,
    string CustomerId,
    string CustomerName,
    OrderStatus Status,
    decimal TotalAmount,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt,
    List<OrderItemDto> Items
);

public record OrderCreatedEvent(
    Guid OrderId,
    string CustomerId,
    DateTimeOffset CreatedAt
);

public record OrderStatusChangedEvent(
    Guid OrderId,
    string CustomerId,
    OrderStatus PreviousStatus,
    OrderStatus NewStatus,
    string? Reason,
    DateTimeOffset ChangedAt
);
