using Microsoft.AspNetCore.Http;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging.Abstractions;
using OrderApi.Endpoints;
using OrderApi.Middleware;
using OrderContracts.Contracts;
using OrderContracts.Messaging;
using OrderData;
using RabbitMQ.Client;

namespace DistributedOrderSystem.Tests;

public sealed class CoreComponentsTests
{
    [Fact]
    public async Task CorrelationIdMiddleware_UsesIncomingHeaderAndTrimsWhitespace()
    {
        var context = new DefaultHttpContext();
        context.Request.Headers[CorrelationIdMiddleware.HeaderName] = "  req-trace-99  ";
        var nextCalled = false;

        var middleware = new CorrelationIdMiddleware(
            ctx =>
            {
                nextCalled = true;
                Assert.Equal("req-trace-99", ctx.Items[OrderEndpoints.CorrelationIdItemKey]);
                return Task.CompletedTask;
            },
            NullLogger<CorrelationIdMiddleware>.Instance);

        await middleware.InvokeAsync(context);

        Assert.True(nextCalled);
        Assert.Equal("req-trace-99", context.Items[OrderEndpoints.CorrelationIdItemKey]);
    }

    [Fact]
    public void CorrelationIdMiddleware_GeneratesIdWhenMissingAndTruncatesOversizedHeaders()
    {
        var emptyContext = new DefaultHttpContext();
        var generated = CorrelationIdMiddleware.ResolveCorrelationId(emptyContext);
        Assert.Equal(12, generated.Length);

        var longHeaderContext = new DefaultHttpContext();
        var oversized = new string('x', 100);
        longHeaderContext.Request.Headers[CorrelationIdMiddleware.HeaderName] = oversized;

        var resolved = CorrelationIdMiddleware.ResolveCorrelationId(longHeaderContext);
        Assert.Equal(CorrelationIdMiddleware.MaxCorrelationIdLength, resolved.Length);
        Assert.Equal(oversized[..CorrelationIdMiddleware.MaxCorrelationIdLength], resolved);
    }

    [Theory]
    [InlineData("pending", OrderStatuses.Pending)]
    [InlineData("  PROCESSING ", OrderStatuses.Processing)]
    [InlineData("Completed", OrderStatuses.Completed)]
    [InlineData("FAILED", OrderStatuses.Failed)]
    [InlineData("", null)]
    [InlineData("   ", null)]
    [InlineData("Cancelled", null)]
    public void OrderStatuses_Normalize_HandlesValidAndInvalidValues(string input, string? expected)
    {
        Assert.Equal(expected, OrderStatuses.Normalize(input));
    }

    [Theory]
    [InlineData(OrderStatuses.Pending, false)]
    [InlineData(OrderStatuses.Processing, false)]
    [InlineData(OrderStatuses.Completed, true)]
    [InlineData("completed", true)]
    [InlineData(OrderStatuses.Failed, true)]
    [InlineData("FAILED", true)]
    public void OrderStatuses_IsTerminal_IdentifiesTerminalStates(string status, bool expected)
    {
        Assert.Equal(expected, OrderStatuses.IsTerminal(status));
    }

    [Fact]
    public void OrderMapper_ToOrderDto_SortsItemsAlphabeticallyAndHistoryChronologically()
    {
        var orderId = Guid.NewGuid();
        var t1 = new DateTimeOffset(2026, 12, 29, 10, 0, 0, TimeSpan.Zero);
        var t2 = t1.AddSeconds(5);

        var entity = new OrderEntity
        {
            Id = orderId,
            OrderCode = "ORD-20261229-MAP001",
            CustomerName = "Trần Thị Hoa",
            CustomerEmail = "hoa@example.com",
            Status = OrderStatuses.Processing,
            TotalQuantity = 5,
            TotalAmount = 1250000m,
            CreatedAt = t1,
            UpdatedAt = t2,
            CorrelationId = "corr-map",
            DispatchStatus = OrderDispatchStatuses.Queued,
            Items =
            [
                new OrderItemEntity { Id = Guid.NewGuid(), OrderId = orderId, ProductName = "USB-C Hub", Quantity = 2, UnitPrice = 300000m },
                new OrderItemEntity { Id = Guid.NewGuid(), OrderId = orderId, ProductName = "Bàn phím cơ", Quantity = 3, UnitPrice = 216666m }
            ],
            StatusHistory =
            [
                new OrderStatusHistoryEntity { Id = Guid.NewGuid(), OrderId = orderId, FromStatus = OrderStatuses.Pending, ToStatus = OrderStatuses.Processing, Reason = "Processing", CorrelationId = "corr-map", ChangedAt = t2 },
                new OrderStatusHistoryEntity { Id = Guid.NewGuid(), OrderId = orderId, FromStatus = null, ToStatus = OrderStatuses.Pending, Reason = "Created", CorrelationId = "corr-map", ChangedAt = t1 }
            ]
        };

        var dto = OrderMapper.ToOrderDto(entity);

        Assert.Equal(2, dto.Items.Count);
        Assert.Equal("Bàn phím cơ", dto.Items[0].ProductName);
        Assert.Equal(649998m, dto.Items[0].LineTotal);
        Assert.Equal("USB-C Hub", dto.Items[1].ProductName);
        Assert.Equal(600000m, dto.Items[1].LineTotal);

        Assert.Equal(2, dto.StatusHistory.Count);
        Assert.Equal(OrderStatuses.Pending, dto.StatusHistory[0].ToStatus);
        Assert.Equal(OrderStatuses.Processing, dto.StatusHistory[1].ToStatus);
    }

    [Fact]
    public async Task OrderOutboxDispatcher_StopsBatchOnFailureAndRespectsGraceCutoff()
    {
        var options = new DbContextOptionsBuilder<OrderDbContext>()
            .UseInMemoryDatabase(nameof(OrderOutboxDispatcher_StopsBatchOnFailureAndRespectsGraceCutoff))
            .Options;
        await using var db = new OrderDbContext(options);

        var baseTime = new DateTimeOffset(2026, 12, 29, 11, 0, 0, TimeSpan.Zero);
        var order1Id = Guid.NewGuid();
        var order2Id = Guid.NewGuid();
        var order3Id = Guid.NewGuid();

        db.Orders.AddRange(
            new OrderEntity { Id = order1Id, OrderCode = "ORD-OB-1", CustomerName = "A", Status = OrderStatuses.Pending, CorrelationId = "c1", DispatchStatus = OrderDispatchStatuses.PendingOutboxRetry, CreatedAt = baseTime, UpdatedAt = baseTime },
            new OrderEntity { Id = order2Id, OrderCode = "ORD-OB-2", CustomerName = "B", Status = OrderStatuses.Pending, CorrelationId = "c2", DispatchStatus = OrderDispatchStatuses.PendingOutboxRetry, CreatedAt = baseTime.AddSeconds(1), UpdatedAt = baseTime.AddSeconds(1) },
            new OrderEntity { Id = order3Id, OrderCode = "ORD-OB-3", CustomerName = "C", Status = OrderStatuses.Pending, CorrelationId = "c3", DispatchStatus = OrderDispatchStatuses.PendingOutboxRetry, CreatedAt = baseTime.AddSeconds(30), UpdatedAt = baseTime.AddSeconds(30) });

        db.OutboxMessages.AddRange(
            new OutboxMessageEntity
            {
                Id = Guid.NewGuid(),
                OrderId = order1Id,
                SourceService = OrderEndpoints.OutboxSourceService,
                Exchange = RabbitMqTopology.OrdersExchange,
                RoutingKey = RabbitMqTopology.OrderCreatedRoutingKey,
                MessageId = "m1",
                CorrelationId = "c1",
                PayloadJson = "{}",
                CreatedAt = baseTime
            },
            new OutboxMessageEntity
            {
                Id = Guid.NewGuid(),
                OrderId = order2Id,
                SourceService = OrderEndpoints.OutboxSourceService,
                Exchange = RabbitMqTopology.OrdersExchange,
                RoutingKey = RabbitMqTopology.OrderCreatedRoutingKey,
                MessageId = "m2",
                CorrelationId = "c2",
                PayloadJson = "{}",
                CreatedAt = baseTime.AddSeconds(1)
            },
            new OutboxMessageEntity
            {
                Id = Guid.NewGuid(),
                OrderId = order3Id,
                SourceService = OrderEndpoints.OutboxSourceService,
                Exchange = RabbitMqTopology.OrdersExchange,
                RoutingKey = RabbitMqTopology.OrderCreatedRoutingKey,
                MessageId = "m3-too-new",
                CorrelationId = "c3",
                PayloadJson = "{}",
                CreatedAt = baseTime.AddSeconds(30)
            });
        await db.SaveChangesAsync();

        // Succeed on first message, then fail on the second with a long error message (> 1000 chars).
        var flakyRabbit = new FailAfterNSucceedRabbitMq(succeedCount: 1, errorMessage: new string('E', 1500));
        var dispatcher = new OrderOutboxDispatcher(db, flakyRabbit, NullLogger<OrderOutboxDispatcher>.Instance);

        var dispatched = await dispatcher.DispatchPendingBatchAsync(
            sourceService: OrderEndpoints.OutboxSourceService,
            createdBeforeUtc: baseTime.AddSeconds(5),
            batchSize: 10,
            publishTimeout: TimeSpan.FromSeconds(2));

        Assert.Equal(1, dispatched);

        var msg1 = await db.OutboxMessages.SingleAsync(m => m.MessageId == "m1");
        var msg2 = await db.OutboxMessages.SingleAsync(m => m.MessageId == "m2");
        var msg3 = await db.OutboxMessages.SingleAsync(m => m.MessageId == "m3-too-new");

        Assert.NotNull(msg1.PublishedAt);
        Assert.Equal(OrderDispatchStatuses.Queued, (await db.Orders.SingleAsync(o => o.Id == order1Id)).DispatchStatus);

        Assert.Null(msg2.PublishedAt);
        Assert.Equal(1, msg2.Attempts);
        Assert.NotNull(msg2.LastError);
        Assert.Equal(1000, msg2.LastError!.Length);

        // Excluded by cutoff timestamp and never attempted.
        Assert.Null(msg3.PublishedAt);
        Assert.Equal(0, msg3.Attempts);
    }

    private sealed class FailAfterNSucceedRabbitMq : IRabbitMqConnectionManager
    {
        private readonly int _succeedCount;
        private readonly string _errorMessage;
        private int _calls;

        public FailAfterNSucceedRabbitMq(int succeedCount, string errorMessage)
        {
            _succeedCount = succeedCount;
            _errorMessage = errorMessage;
        }

        public Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task PublishJsonAsync<T>(string exchange, string routingKey, T payload, string messageId, string correlationId, CancellationToken cancellationToken = default) =>
            PublishRawJsonAsync(exchange, routingKey, "{}", messageId, correlationId, cancellationToken);

        public Task PublishRawJsonAsync(string exchange, string routingKey, string jsonPayload, string messageId, string correlationId, CancellationToken cancellationToken = default)
        {
            _calls++;
            if (_calls > _succeedCount)
            {
                throw new InvalidOperationException(_errorMessage);
            }

            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
