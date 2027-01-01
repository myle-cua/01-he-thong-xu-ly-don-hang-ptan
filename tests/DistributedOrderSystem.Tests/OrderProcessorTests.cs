using System.Text.Json;
using Microsoft.AspNetCore.Http;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using OrderApi.Endpoints;
using OrderContracts.Contracts;
using OrderContracts.Messaging;
using OrderData;
using OrderWorker.Options;
using OrderWorker.Services;

namespace DistributedOrderSystem.Tests;

public sealed class OrderProcessorTests
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private static OrderDbContext CreateInMemoryDb(string name)
    {
        var options = new DbContextOptionsBuilder<OrderDbContext>()
            .UseInMemoryDatabase(name)
            .Options;
        return new OrderDbContext(options);
    }

    private static OrderProcessor CreateProcessor(
        OrderDbContext db,
        FakeRabbitMqConnectionManager fakeRabbit,
        int maxQty = 100)
    {
        var dispatcher = new OrderOutboxDispatcher(db, fakeRabbit, NullLogger<OrderOutboxDispatcher>.Instance);
        var opts = Microsoft.Extensions.Options.Options.Create(new OrderWorkerOptions
        {
            ProcessingDelayMs = 0,
            MaxItemQuantity = maxQty,
            RandomFailureRate = 0.0,
            PublishTimeoutSeconds = 2
        });

        return new OrderProcessor(db, dispatcher, opts, NullLogger<OrderProcessor>.Instance);
    }

    private static async Task<OrderEntity> SeedOrderAsync(
        OrderDbContext db,
        string status = OrderStatuses.Pending,
        bool simulateFailure = false,
        string productName = "Laptop Dell XPS",
        int quantity = 2)
    {
        var orderId = Guid.NewGuid();
        var now = DateTimeOffset.UtcNow;

        var order = new OrderEntity
        {
            Id = orderId,
            OrderCode = $"ORD-20261226-{orderId.ToString("N")[..6].ToUpperInvariant()}",
            CustomerName = "Nguyễn Minh",
            Status = status,
            SimulateFailure = simulateFailure,
            TotalQuantity = quantity,
            TotalAmount = quantity * 100000m,
            CreatedAt = now,
            UpdatedAt = now,
            CorrelationId = "corr-worker-test",
            DispatchStatus = OrderDispatchStatuses.Queued,
            Items =
            [
                new OrderItemEntity
                {
                    Id = Guid.NewGuid(),
                    OrderId = orderId,
                    ProductName = productName,
                    Quantity = quantity,
                    UnitPrice = 100000m
                }
            ],
            StatusHistory =
            [
                new OrderStatusHistoryEntity
                {
                    Id = Guid.NewGuid(),
                    OrderId = orderId,
                    FromStatus = null,
                    ToStatus = OrderStatuses.Pending,
                    Reason = "Created",
                    CorrelationId = "corr-worker-test",
                    ChangedAt = now
                }
            ]
        };

        db.Orders.Add(order);
        await db.SaveChangesAsync();
        return order;
    }

    private static OrderCreatedEvent ToCreatedEvent(OrderEntity order) =>
        new(
            EventId: Guid.NewGuid(),
            OrderId: order.Id,
            OrderCode: order.OrderCode,
            CustomerName: order.CustomerName,
            TotalQuantity: order.TotalQuantity,
            TotalAmount: order.TotalAmount,
            SimulateFailure: order.SimulateFailure,
            CreatedAt: order.CreatedAt,
            CorrelationId: order.CorrelationId);

    [Fact]
    public async Task ProcessAsync_ValidOrder_TransitionsPendingToProcessingToCompleted()
    {
        await using var db = CreateInMemoryDb(nameof(ProcessAsync_ValidOrder_TransitionsPendingToProcessingToCompleted));
        var order = await SeedOrderAsync(db);
        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var processor = CreateProcessor(db, fakeRabbit);

        var outcome = await processor.ProcessAsync(ToCreatedEvent(order));

        Assert.Equal(OrderProcessOutcome.Completed, outcome);

        var updated = await db.Orders.Include(o => o.StatusHistory).SingleAsync();
        Assert.Equal(OrderStatuses.Completed, updated.Status);
        Assert.NotNull(updated.CompletedAt);
        Assert.Null(updated.FailureReason);
        Assert.Equal(3, updated.StatusHistory.Count);

        Assert.Equal(2, fakeRabbit.PublishedMessages.Count);
        var evt1 = JsonSerializer.Deserialize<OrderStatusChangedEvent>(fakeRabbit.PublishedMessages[0].PayloadJson, JsonOptions)!;
        var evt2 = JsonSerializer.Deserialize<OrderStatusChangedEvent>(fakeRabbit.PublishedMessages[1].PayloadJson, JsonOptions)!;

        Assert.Equal(OrderStatuses.Pending, evt1.PreviousStatus);
        Assert.Equal(OrderStatuses.Processing, evt1.NewStatus);
        Assert.Equal(OrderStatuses.Processing, evt2.PreviousStatus);
        Assert.Equal(OrderStatuses.Completed, evt2.NewStatus);
    }

    [Theory]
    [InlineData(true, "Laptop", 1)]
    [InlineData(false, "Laptop", 150)]
    [InlineData(false, "GPU out-of-stock", 1)]
    public async Task ProcessAsync_FailureRules_TransitionsPendingToProcessingToFailed(
        bool simulateFailure,
        string productName,
        int quantity)
    {
        await using var db = CreateInMemoryDb($"fail-{Guid.NewGuid():N}");
        var order = await SeedOrderAsync(db, simulateFailure: simulateFailure, productName: productName, quantity: quantity);
        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var processor = CreateProcessor(db, fakeRabbit, maxQty: 100);

        var outcome = await processor.ProcessAsync(ToCreatedEvent(order));

        Assert.Equal(OrderProcessOutcome.Failed, outcome);

        var updated = await db.Orders.Include(o => o.StatusHistory).SingleAsync();
        Assert.Equal(OrderStatuses.Failed, updated.Status);
        Assert.False(string.IsNullOrWhiteSpace(updated.FailureReason));
        Assert.NotNull(updated.CompletedAt);
        Assert.Equal(3, updated.StatusHistory.Count);

        Assert.Equal(2, fakeRabbit.PublishedMessages.Count);
        var finalEvt = JsonSerializer.Deserialize<OrderStatusChangedEvent>(fakeRabbit.PublishedMessages[1].PayloadJson, JsonOptions)!;
        Assert.Equal(OrderStatuses.Failed, finalEvt.NewStatus);
        Assert.NotNull(finalEvt.FailureReason);
    }

    [Fact]
    public async Task ProcessAsync_DuplicateMessageOnCompletedOrder_SkipsIdempotently()
    {
        await using var db = CreateInMemoryDb(nameof(ProcessAsync_DuplicateMessageOnCompletedOrder_SkipsIdempotently));
        var order = await SeedOrderAsync(db);
        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var processor = CreateProcessor(db, fakeRabbit);
        var evt = ToCreatedEvent(order);

        var first = await processor.ProcessAsync(evt);
        var second = await processor.ProcessAsync(evt);

        Assert.Equal(OrderProcessOutcome.Completed, first);
        Assert.Equal(OrderProcessOutcome.DuplicateSkipped, second);
        Assert.Equal(2, fakeRabbit.PublishedMessages.Count);
        Assert.Equal(3, await db.OrderStatusHistory.CountAsync());
    }

    [Fact]
    public async Task ProcessAsync_ResumingFromProcessing_CompletesWithoutDuplicateProcessingTransition()
    {
        await using var db = CreateInMemoryDb(nameof(ProcessAsync_ResumingFromProcessing_CompletesWithoutDuplicateProcessingTransition));
        var order = await SeedOrderAsync(db, status: OrderStatuses.Processing);
        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var processor = CreateProcessor(db, fakeRabbit);

        var outcome = await processor.ProcessAsync(ToCreatedEvent(order));

        Assert.Equal(OrderProcessOutcome.Completed, outcome);
        Assert.Single(fakeRabbit.PublishedMessages);

        var evt = JsonSerializer.Deserialize<OrderStatusChangedEvent>(fakeRabbit.PublishedMessages[0].PayloadJson, JsonOptions)!;
        Assert.Equal(OrderStatuses.Processing, evt.PreviousStatus);
        Assert.Equal(OrderStatuses.Completed, evt.NewStatus);
    }

    [Fact]
    public async Task ProcessAsync_MissingOrder_ReturnsNotFoundForDlq()
    {
        await using var db = CreateInMemoryDb(nameof(ProcessAsync_MissingOrder_ReturnsNotFoundForDlq));
        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var processor = CreateProcessor(db, fakeRabbit);

        var outcome = await processor.ProcessAsync(new OrderCreatedEvent(
            Guid.NewGuid(),
            Guid.NewGuid(),
            "ORD-UNKNOWN",
            "Ghost",
            1,
            100m,
            false,
            DateTimeOffset.UtcNow,
            "corr-missing"));

        Assert.Equal(OrderProcessOutcome.NotFound, outcome);
        Assert.Empty(fakeRabbit.PublishedMessages);
    }

    [Fact]
    public async Task ProcessAsync_RetriedFailedOrder_CompletesSuccessfully()
    {
        await using var db = CreateInMemoryDb(nameof(ProcessAsync_RetriedFailedOrder_CompletesSuccessfully));
        var order = await SeedOrderAsync(db, simulateFailure: true, productName: "Màn hình LG 27 inch", quantity: 1);
        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var processor = CreateProcessor(db, fakeRabbit);

        // First run fails because SimulateFailure = true
        var firstOutcome = await processor.ProcessAsync(ToCreatedEvent(order));
        Assert.Equal(OrderProcessOutcome.Failed, firstOutcome);

        // Retry via OrderApi endpoint clears SimulateFailure and resets to Pending
        var dispatcher = new OrderOutboxDispatcher(db, fakeRabbit, NullLogger<OrderOutboxDispatcher>.Instance);
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["Messaging:PublishTimeoutSeconds"] = "2" })
            .Build();
        var services = new ServiceCollection().AddLogging().BuildServiceProvider();
        var httpContext = new DefaultHttpContext { RequestServices = services };
        httpContext.Response.Body = new MemoryStream();
        httpContext.Items[OrderEndpoints.CorrelationIdItemKey] = "corr-retry-flow";

        var retryResult = await OrderEndpoints.RetryOrderAsync(
            order.Id.ToString(),
            db,
            dispatcher,
            config,
            httpContext,
            NullLoggerFactory.Instance,
            CancellationToken.None);
        await retryResult.ExecuteAsync(httpContext);
        Assert.Equal(StatusCodes.Status202Accepted, httpContext.Response.StatusCode);

        var retryPublishedEvent = JsonSerializer.Deserialize<OrderCreatedEvent>(
            fakeRabbit.PublishedMessages[^1].PayloadJson,
            JsonOptions)!;

        // Second run completes cleanly
        var secondOutcome = await processor.ProcessAsync(retryPublishedEvent);
        Assert.Equal(OrderProcessOutcome.Completed, secondOutcome);

        var finalOrder = await db.Orders.Include(o => o.StatusHistory).SingleAsync(o => o.Id == order.Id);
        Assert.Equal(OrderStatuses.Completed, finalOrder.Status);
        Assert.Null(finalOrder.FailureReason);
        Assert.NotNull(finalOrder.CompletedAt);
        Assert.Equal(6, finalOrder.StatusHistory.Count);
    }
}
