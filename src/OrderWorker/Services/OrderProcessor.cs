using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using OrderContracts.Contracts;
using OrderContracts.Messaging;
using OrderData;
using OrderWorker.Options;

namespace OrderWorker.Services;

public enum OrderProcessOutcome
{
    Completed,
    Failed,
    DuplicateSkipped,
    NotFound
}

public interface IOrderProcessor
{
    Task<OrderProcessOutcome> ProcessAsync(OrderCreatedEvent orderEvent, CancellationToken cancellationToken = default);
}

public sealed class OrderProcessor : IOrderProcessor
{
    public const string OutboxSourceService = "OrderWorker";

    private readonly OrderDbContext _db;
    private readonly IOrderOutboxDispatcher _outboxDispatcher;
    private readonly OrderWorkerOptions _options;
    private readonly ILogger<OrderProcessor> _logger;

    public OrderProcessor(
        OrderDbContext db,
        IOrderOutboxDispatcher outboxDispatcher,
        IOptions<OrderWorkerOptions> options,
        ILogger<OrderProcessor> logger)
    {
        _db = db;
        _outboxDispatcher = outboxDispatcher;
        _options = options.Value;
        _logger = logger;
    }

    public async Task<OrderProcessOutcome> ProcessAsync(
        OrderCreatedEvent orderEvent,
        CancellationToken cancellationToken = default)
    {
        var order = await _db.Orders
            .Include(o => o.Items)
            .FirstOrDefaultAsync(o => o.Id == orderEvent.OrderId, cancellationToken);

        if (order is null)
        {
            _logger.LogWarning(
                "Order {OrderId} ({OrderCode}) was not found in database. Routing message to DLQ [CorrelationId={CorrelationId}].",
                orderEvent.OrderId,
                orderEvent.OrderCode,
                orderEvent.CorrelationId);
            return OrderProcessOutcome.NotFound;
        }

        // Idempotent consumer check: skip orders that already reached a terminal state.
        if (OrderStatuses.IsTerminal(order.Status))
        {
            _logger.LogInformation(
                "Skipping duplicate processing for order {OrderCode} ({OrderId}) already in terminal status '{Status}' [CorrelationId={CorrelationId}].",
                order.OrderCode,
                order.Id,
                order.Status,
                orderEvent.CorrelationId);
            return OrderProcessOutcome.DuplicateSkipped;
        }

        var correlationId = string.IsNullOrWhiteSpace(orderEvent.CorrelationId)
            ? order.CorrelationId
            : orderEvent.CorrelationId;

        var publishTimeout = TimeSpan.FromSeconds(Math.Clamp(_options.PublishTimeoutSeconds, 1, 15));

        if (string.Equals(order.Status, OrderStatuses.Pending, StringComparison.OrdinalIgnoreCase))
        {
            await TransitionStatusAsync(
                order,
                newStatus: OrderStatuses.Processing,
                reason: "OrderWorker đã tiếp nhận đơn hàng và bắt đầu xử lý bất đồng bộ.",
                failureReason: null,
                isTerminal: false,
                correlationId: correlationId,
                messageSuffix: "processing",
                publishTimeout: publishTimeout,
                cancellationToken: cancellationToken);
        }

        var delayMs = Math.Max(0, _options.ProcessingDelayMs);
        if (delayMs > 0)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(delayMs), cancellationToken);
        }

        var (isSuccess, finalReason, failureReason) = EvaluateOrder(order);
        var finalStatus = isSuccess ? OrderStatuses.Completed : OrderStatuses.Failed;

        await TransitionStatusAsync(
            order,
            newStatus: finalStatus,
            reason: finalReason,
            failureReason: failureReason,
            isTerminal: true,
            correlationId: correlationId,
            messageSuffix: finalStatus.ToLowerInvariant(),
            publishTimeout: publishTimeout,
            cancellationToken: cancellationToken);

        return isSuccess ? OrderProcessOutcome.Completed : OrderProcessOutcome.Failed;
    }

    private async Task TransitionStatusAsync(
        OrderEntity order,
        string newStatus,
        string reason,
        string? failureReason,
        bool isTerminal,
        string correlationId,
        string messageSuffix,
        TimeSpan publishTimeout,
        CancellationToken cancellationToken)
    {
        var previousStatus = order.Status;
        var changedAt = DateTimeOffset.UtcNow;

        order.Status = newStatus;
        order.FailureReason = failureReason;
        order.UpdatedAt = changedAt;
        if (isTerminal)
        {
            order.CompletedAt = changedAt;
        }

        var historyEntry = new OrderStatusHistoryEntity
        {
            Id = Guid.NewGuid(),
            OrderId = order.Id,
            FromStatus = previousStatus,
            ToStatus = newStatus,
            Reason = reason,
            CorrelationId = correlationId,
            ChangedAt = changedAt
        };
        _db.OrderStatusHistory.Add(historyEntry);

        var statusChangedEvent = new OrderStatusChangedEvent(
            EventId: Guid.NewGuid(),
            OrderId: order.Id,
            OrderCode: order.OrderCode,
            CustomerName: order.CustomerName,
            PreviousStatus: previousStatus,
            NewStatus: newStatus,
            Reason: reason,
            FailureReason: failureReason,
            TotalQuantity: order.TotalQuantity,
            TotalAmount: order.TotalAmount,
            ChangedAt: changedAt,
            CorrelationId: correlationId);

        var outboxMessage = _outboxDispatcher.CreateOutboxMessage(
            orderId: order.Id,
            sourceService: OutboxSourceService,
            exchange: RabbitMqTopology.OrdersExchange,
            routingKey: RabbitMqTopology.OrderStatusChangedRoutingKey,
            payload: statusChangedEvent,
            messageId: $"{order.Id}:{messageSuffix}",
            correlationId: correlationId);

        _db.OutboxMessages.Add(outboxMessage);
        await _db.SaveChangesAsync(cancellationToken);

        await _outboxDispatcher.TryDispatchImmediatelyAsync(
            outboxMessage,
            orderToMarkQueued: null,
            publishTimeout,
            cancellationToken);

        _logger.LogInformation(
            "Order {OrderCode} ({OrderId}) transitioned {PreviousStatus} -> {NewStatus}. Reason: {Reason} [CorrelationId={CorrelationId}].",
            order.OrderCode,
            order.Id,
            previousStatus,
            newStatus,
            reason,
            correlationId);
    }

    private (bool IsSuccess, string Reason, string? FailureReason) EvaluateOrder(OrderEntity order)
    {
        if (order.SimulateFailure)
        {
            const string msg = "Mô phỏng lỗi xử lý đơn hàng theo yêu cầu kiểm thử (SimulateFailure = true).";
            return (false, msg, msg);
        }

        if (order.Items.Count == 0)
        {
            const string msg = "Đơn hàng không có sản phẩm hợp lệ để xử lý.";
            return (false, msg, msg);
        }

        var maxQty = Math.Max(1, _options.MaxItemQuantity);
        foreach (var item in order.Items)
        {
            if (item.Quantity > maxQty)
            {
                var msg = $"Sản phẩm '{item.ProductName}' có số lượng {item.Quantity} vượt quá tồn kho tối đa cho phép ({maxQty}).";
                return (false, msg, msg);
            }

            if (item.ProductName.Contains("fail", StringComparison.OrdinalIgnoreCase) ||
                item.ProductName.Contains("out-of-stock", StringComparison.OrdinalIgnoreCase) ||
                item.ProductName.Contains("hết hàng", StringComparison.OrdinalIgnoreCase))
            {
                var msg = $"Sản phẩm '{item.ProductName}' hiện không khả dụng hoặc đã hết hàng.";
                return (false, msg, msg);
            }
        }

        if (_options.RandomFailureRate > 0 && Random.Shared.NextDouble() < _options.RandomFailureRate)
        {
            const string msg = "Giao dịch thanh toán / xác thực kho hàng thất bại ngẫu nhiên.";
            return (false, msg, msg);
        }

        return (true, "Đơn hàng đã xác nhận tồn kho, thanh toán thành công và hoàn tất xử lý.", null);
    }
}
