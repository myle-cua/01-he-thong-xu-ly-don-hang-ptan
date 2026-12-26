using OrderContracts.Contracts;

namespace OrderData;

public sealed class OrderEntity
{
    public Guid Id { get; set; }
    public string OrderCode { get; set; } = string.Empty;
    public string CustomerName { get; set; } = string.Empty;
    public string? CustomerEmail { get; set; }
    public string Status { get; set; } = OrderStatuses.Pending;
    public string? FailureReason { get; set; }
    public string? Notes { get; set; }
    public bool SimulateFailure { get; set; }
    public int TotalQuantity { get; set; }
    public decimal TotalAmount { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
    public DateTimeOffset? CompletedAt { get; set; }
    public string CorrelationId { get; set; } = string.Empty;
    public string DispatchStatus { get; set; } = OrderDispatchStatuses.PendingOutboxRetry;

    public List<OrderItemEntity> Items { get; set; } = [];
    public List<OrderStatusHistoryEntity> StatusHistory { get; set; } = [];
}

public sealed class OrderItemEntity
{
    public Guid Id { get; set; }
    public Guid OrderId { get; set; }
    public string ProductName { get; set; } = string.Empty;
    public int Quantity { get; set; }
    public decimal UnitPrice { get; set; }

    public OrderEntity? Order { get; set; }
}

public sealed class OrderStatusHistoryEntity
{
    public Guid Id { get; set; }
    public Guid OrderId { get; set; }
    public string? FromStatus { get; set; }
    public string ToStatus { get; set; } = string.Empty;
    public string Reason { get; set; } = string.Empty;
    public string CorrelationId { get; set; } = string.Empty;
    public DateTimeOffset ChangedAt { get; set; }

    public OrderEntity? Order { get; set; }
}

public sealed class OutboxMessageEntity
{
    public Guid Id { get; set; }
    public Guid OrderId { get; set; }
    public string SourceService { get; set; } = string.Empty;
    public string Exchange { get; set; } = string.Empty;
    public string RoutingKey { get; set; } = string.Empty;
    public string MessageId { get; set; } = string.Empty;
    public string CorrelationId { get; set; } = string.Empty;
    public string PayloadJson { get; set; } = string.Empty;
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset? PublishedAt { get; set; }
    public int Attempts { get; set; }
    public string? LastError { get; set; }
}
