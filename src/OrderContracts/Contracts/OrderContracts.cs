namespace OrderContracts.Contracts;

public static class OrderStatuses
{
    public const string Pending = "Pending";
    public const string Processing = "Processing";
    public const string Completed = "Completed";
    public const string Failed = "Failed";

    public static readonly IReadOnlySet<string> ValidStatuses = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
    {
        Pending,
        Processing,
        Completed,
        Failed
    };

    public static bool IsTerminal(string status) =>
        string.Equals(status, Completed, StringComparison.OrdinalIgnoreCase) ||
        string.Equals(status, Failed, StringComparison.OrdinalIgnoreCase);

    public static string? Normalize(string? status)
    {
        if (string.IsNullOrWhiteSpace(status))
        {
            return null;
        }

        return ValidStatuses.FirstOrDefault(s => s.Equals(status.Trim(), StringComparison.OrdinalIgnoreCase));
    }
}

public static class OrderDispatchStatuses
{
    public const string Queued = "Queued";
    public const string PendingOutboxRetry = "PendingOutboxRetry";
}

public sealed record CreateOrderItemRequest(
    string ProductName,
    int Quantity,
    decimal UnitPrice = 0m);

public sealed record CreateOrderRequest(
    string CustomerName,
    string? CustomerEmail,
    IReadOnlyList<CreateOrderItemRequest> Items,
    bool SimulateFailure = false,
    string? Notes = null);

public sealed record OrderItemDto(
    Guid Id,
    string ProductName,
    int Quantity,
    decimal UnitPrice,
    decimal LineTotal);

public sealed record OrderStatusHistoryDto(
    Guid Id,
    string? FromStatus,
    string ToStatus,
    string Reason,
    string CorrelationId,
    DateTimeOffset ChangedAt);

public sealed record OrderDto(
    Guid Id,
    string OrderCode,
    string CustomerName,
    string? CustomerEmail,
    string Status,
    string? FailureReason,
    string? Notes,
    int TotalQuantity,
    decimal TotalAmount,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt,
    DateTimeOffset? CompletedAt,
    string CorrelationId,
    string DispatchStatus,
    IReadOnlyList<OrderItemDto> Items,
    IReadOnlyList<OrderStatusHistoryDto> StatusHistory);

public sealed record OrderStatsDto(
    int TotalOrders,
    int PendingCount,
    int ProcessingCount,
    int CompletedCount,
    int FailedCount,
    decimal CompletedRevenue,
    int PendingOutboxMessages,
    DateTimeOffset GeneratedAt);
