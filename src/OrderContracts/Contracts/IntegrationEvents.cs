namespace OrderContracts.Contracts;

public sealed record OrderCreatedEvent(
    Guid EventId,
    Guid OrderId,
    string OrderCode,
    string CustomerName,
    int TotalQuantity,
    decimal TotalAmount,
    bool SimulateFailure,
    DateTimeOffset CreatedAt,
    string CorrelationId);

public sealed record OrderStatusChangedEvent(
    Guid EventId,
    Guid OrderId,
    string OrderCode,
    string CustomerName,
    string? PreviousStatus,
    string NewStatus,
    string Reason,
    string? FailureReason,
    int TotalQuantity,
    decimal TotalAmount,
    DateTimeOffset ChangedAt,
    string CorrelationId);
