using System.Text.Json;
using Microsoft.AspNetCore.Http;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using OrderApi.Endpoints;
using OrderContracts.Contracts;
using OrderContracts.Messaging;
using OrderData;
using RabbitMQ.Client;

namespace DistributedOrderSystem.Tests;

public sealed class OrderEndpointsTests
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private static OrderDbContext CreateInMemoryDb(string name)
    {
        var options = new DbContextOptionsBuilder<OrderDbContext>()
            .UseInMemoryDatabase(name)
            .Options;
        return new OrderDbContext(options);
    }

    private static DefaultHttpContext CreateHttpContext(string correlationId = "corr-test-01")
    {
        var services = new ServiceCollection()
            .AddLogging()
            .BuildServiceProvider();

        var context = new DefaultHttpContext { RequestServices = services };
        context.Response.Body = new MemoryStream();
        context.Items[OrderEndpoints.CorrelationIdItemKey] = correlationId;
        return context;
    }

    private static async Task<T?> ReadResponseAsync<T>(HttpContext context)
    {
        context.Response.Body.Seek(0, SeekOrigin.Begin);
        return await JsonSerializer.DeserializeAsync<T>(context.Response.Body, JsonOptions);
    }

    private static IConfiguration CreateTestConfiguration() =>
        new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Messaging:PublishTimeoutSeconds"] = "2"
            })
            .Build();

    [Fact]
    public async Task CreateOrder_ValidRequest_PersistsPendingOrderAndDispatchesEvent()
    {
        await using var db = CreateInMemoryDb(nameof(CreateOrder_ValidRequest_PersistsPendingOrderAndDispatchesEvent));
        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var dispatcher = new OrderOutboxDispatcher(db, fakeRabbit, NullLogger<OrderOutboxDispatcher>.Instance);
        var httpContext = CreateHttpContext("corr-order-1");

        var request = new CreateOrderRequest(
            CustomerName: "Nguyễn Văn An",
            CustomerEmail: "an@example.com",
            Items:
            [
                new CreateOrderItemRequest("Laptop Dell", 1, 20000000m),
                new CreateOrderItemRequest("Chuột Logitech", 2, 500000m)
            ],
            SimulateFailure: false,
            Notes: "Giao buổi sáng");

        var result = await OrderEndpoints.CreateOrderAsync(
            request,
            db,
            dispatcher,
            CreateTestConfiguration(),
            httpContext,
            NullLoggerFactory.Instance,
            CancellationToken.None);

        await result.ExecuteAsync(httpContext);

        Assert.Equal(StatusCodes.Status201Created, httpContext.Response.StatusCode);
        var dto = await ReadResponseAsync<OrderDto>(httpContext);
        Assert.NotNull(dto);
        Assert.StartsWith("ORD-", dto!.OrderCode);
        Assert.Equal(OrderStatuses.Pending, dto.Status);
        Assert.Equal(OrderDispatchStatuses.Queued, dto.DispatchStatus);
        Assert.Equal(3, dto.TotalQuantity);
        Assert.Equal(21000000m, dto.TotalAmount);
        Assert.Equal("corr-order-1", dto.CorrelationId);
        Assert.Equal(2, dto.Items.Count);
        Assert.Single(dto.StatusHistory);

        Assert.Single(fakeRabbit.PublishedMessages);
        var msg = fakeRabbit.PublishedMessages[0];
        Assert.Equal(RabbitMqTopology.OrdersExchange, msg.Exchange);
        Assert.Equal(RabbitMqTopology.OrderCreatedRoutingKey, msg.RoutingKey);
        Assert.Equal("corr-order-1", msg.CorrelationId);

        var outboxRow = await db.OutboxMessages.SingleAsync();
        Assert.NotNull(outboxRow.PublishedAt);
    }

    [Fact]
    public async Task CreateOrder_WhenRabbitMqUnavailable_StoresOrderInOutboxAndRecoversViaRelay()
    {
        await using var db = CreateInMemoryDb(nameof(CreateOrder_WhenRabbitMqUnavailable_StoresOrderInOutboxAndRecoversViaRelay));
        var failingRabbit = new FakeRabbitMqConnectionManager(shouldFail: true);
        var dispatcher = new OrderOutboxDispatcher(db, failingRabbit, NullLogger<OrderOutboxDispatcher>.Instance);
        var httpContext = CreateHttpContext("corr-outage");

        var request = new CreateOrderRequest(
            CustomerName: "Trần Bình",
            CustomerEmail: null,
            Items: [new CreateOrderItemRequest("Màn hình 27 inch", 1, 5500000m)]);

        var result = await OrderEndpoints.CreateOrderAsync(
            request,
            db,
            dispatcher,
            CreateTestConfiguration(),
            httpContext,
            NullLoggerFactory.Instance,
            CancellationToken.None);

        await result.ExecuteAsync(httpContext);

        Assert.Equal(StatusCodes.Status201Created, httpContext.Response.StatusCode);
        var dto = await ReadResponseAsync<OrderDto>(httpContext);
        Assert.NotNull(dto);
        Assert.Equal(OrderStatuses.Pending, dto!.Status);
        Assert.Equal(OrderDispatchStatuses.PendingOutboxRetry, dto.DispatchStatus);

        var outboxBeforeRecovery = await db.OutboxMessages.SingleAsync();
        Assert.Null(outboxBeforeRecovery.PublishedAt);
        Assert.Equal(1, outboxBeforeRecovery.Attempts);

        // Simulate RabbitMQ recovering and relay running.
        var healthyRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var relayDispatcher = new OrderOutboxDispatcher(db, healthyRabbit, NullLogger<OrderOutboxDispatcher>.Instance);

        var dispatched = await relayDispatcher.DispatchPendingBatchAsync(
            OrderEndpoints.OutboxSourceService,
            DateTimeOffset.UtcNow.AddSeconds(1),
            batchSize: 10,
            publishTimeout: TimeSpan.FromSeconds(2));

        Assert.Equal(1, dispatched);
        Assert.Single(healthyRabbit.PublishedMessages);

        var orderAfterRelay = await db.Orders.SingleAsync();
        var outboxAfterRelay = await db.OutboxMessages.SingleAsync();
        Assert.Equal(OrderDispatchStatuses.Queued, orderAfterRelay.DispatchStatus);
        Assert.NotNull(outboxAfterRelay.PublishedAt);
    }

    [Theory]
    [InlineData("", "Item A", 1, 100)]
    [InlineData("Khách A", "", 1, 100)]
    [InlineData("Khách A", "Item A", 0, 100)]
    [InlineData("Khách A", "Item A", 1, -5)]
    public async Task CreateOrder_InvalidInput_ReturnsBadRequest(
        string customerName,
        string productName,
        int quantity,
        decimal unitPrice)
    {
        await using var db = CreateInMemoryDb($"invalid-{Guid.NewGuid():N}");
        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var dispatcher = new OrderOutboxDispatcher(db, fakeRabbit, NullLogger<OrderOutboxDispatcher>.Instance);
        var httpContext = CreateHttpContext();

        var request = new CreateOrderRequest(
            customerName,
            null,
            [new CreateOrderItemRequest(productName, quantity, unitPrice)]);

        var result = await OrderEndpoints.CreateOrderAsync(
            request,
            db,
            dispatcher,
            CreateTestConfiguration(),
            httpContext,
            NullLoggerFactory.Instance,
            CancellationToken.None);

        await result.ExecuteAsync(httpContext);
        Assert.Equal(StatusCodes.Status400BadRequest, httpContext.Response.StatusCode);
        Assert.Empty(db.Orders);
    }

    [Fact]
    public async Task GetOrdersAndGetOrderById_FilterAndLookupWorkCorrectly()
    {
        await using var db = CreateInMemoryDb(nameof(GetOrdersAndGetOrderById_FilterAndLookupWorkCorrectly));
        var now = DateTimeOffset.UtcNow;
        var id1 = Guid.NewGuid();
        var id2 = Guid.NewGuid();

        db.Orders.AddRange(
            new OrderEntity
            {
                Id = id1,
                OrderCode = "ORD-20261226-AAA111",
                CustomerName = "Nguyễn Lan",
                Status = OrderStatuses.Completed,
                TotalQuantity = 2,
                TotalAmount = 300000m,
                CreatedAt = now.AddMinutes(-10),
                UpdatedAt = now.AddMinutes(-9),
                CompletedAt = now.AddMinutes(-9),
                CorrelationId = "c1",
                DispatchStatus = OrderDispatchStatuses.Queued,
                Items = [new OrderItemEntity { Id = Guid.NewGuid(), OrderId = id1, ProductName = "Sách", Quantity = 2, UnitPrice = 150000m }]
            },
            new OrderEntity
            {
                Id = id2,
                OrderCode = "ORD-20261226-BBB222",
                CustomerName = "Phạm Hùng",
                Status = OrderStatuses.Failed,
                FailureReason = "Out of stock",
                TotalQuantity = 1,
                TotalAmount = 500000m,
                CreatedAt = now.AddMinutes(-5),
                UpdatedAt = now.AddMinutes(-4),
                CompletedAt = now.AddMinutes(-4),
                CorrelationId = "c2",
                DispatchStatus = OrderDispatchStatuses.Queued,
                Items = [new OrderItemEntity { Id = Guid.NewGuid(), OrderId = id2, ProductName = "Tai nghe", Quantity = 1, UnitPrice = 500000m }]
            });
        await db.SaveChangesAsync();

        // Filter by status=Failed
        var listCtx = CreateHttpContext();
        var listResult = await OrderEndpoints.GetOrdersAsync("Failed", null, 50, db, CancellationToken.None);
        await listResult.ExecuteAsync(listCtx);
        Assert.Equal(StatusCodes.Status200OK, listCtx.Response.StatusCode);
        var list = await ReadResponseAsync<List<OrderDto>>(listCtx);
        Assert.NotNull(list);
        Assert.Single(list!);
        Assert.Equal("ORD-20261226-BBB222", list[0].OrderCode);

        // Lookup by OrderCode
        var byCodeCtx = CreateHttpContext();
        var byCodeResult = await OrderEndpoints.GetOrderByIdAsync("ord-20261226-aaa111", db, CancellationToken.None);
        await byCodeResult.ExecuteAsync(byCodeCtx);
        Assert.Equal(StatusCodes.Status200OK, byCodeCtx.Response.StatusCode);
        var detail = await ReadResponseAsync<OrderDto>(byCodeCtx);
        Assert.NotNull(detail);
        Assert.Equal(id1, detail!.Id);

        // Missing -> 404
        var missingCtx = CreateHttpContext();
        var missingResult = await OrderEndpoints.GetOrderByIdAsync("ORD-MISSING", db, CancellationToken.None);
        await missingResult.ExecuteAsync(missingCtx);
        Assert.Equal(StatusCodes.Status404NotFound, missingCtx.Response.StatusCode);

        // Invalid status -> 400
        var invalidStatusCtx = CreateHttpContext();
        var invalidStatusResult = await OrderEndpoints.GetOrdersAsync("Shipped", null, 50, db, CancellationToken.None);
        await invalidStatusResult.ExecuteAsync(invalidStatusCtx);
        Assert.Equal(StatusCodes.Status400BadRequest, invalidStatusCtx.Response.StatusCode);

        // Search by customer name (case-insensitive)
        var searchCtx = CreateHttpContext();
        var searchResult = await OrderEndpoints.GetOrdersAsync(null, "lan", 50, db, CancellationToken.None);
        await searchResult.ExecuteAsync(searchCtx);
        Assert.Equal(StatusCodes.Status200OK, searchCtx.Response.StatusCode);
        var searched = await ReadResponseAsync<List<OrderDto>>(searchCtx);
        Assert.NotNull(searched);
        Assert.Single(searched!);
        Assert.Equal(id1, searched[0].Id);
    }

    [Theory]
    [InlineData("not-an-email")]
    [InlineData("user@localhost")]
    [InlineData("bad email@example.com")]
    public async Task CreateOrder_InvalidEmail_ReturnsBadRequest(string invalidEmail)
    {
        await using var db = CreateInMemoryDb($"email-{Guid.NewGuid():N}");
        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var dispatcher = new OrderOutboxDispatcher(db, fakeRabbit, NullLogger<OrderOutboxDispatcher>.Instance);
        var httpContext = CreateHttpContext();

        var request = new CreateOrderRequest(
            CustomerName: "Nguyễn Văn A",
            CustomerEmail: invalidEmail,
            Items: [new CreateOrderItemRequest("Sản phẩm A", 1, 100000m)]);

        var result = await OrderEndpoints.CreateOrderAsync(
            request,
            db,
            dispatcher,
            CreateTestConfiguration(),
            httpContext,
            NullLoggerFactory.Instance,
            CancellationToken.None);

        await result.ExecuteAsync(httpContext);
        Assert.Equal(StatusCodes.Status400BadRequest, httpContext.Response.StatusCode);
        Assert.Empty(db.Orders);
    }

    [Fact]
    public async Task CreateOrder_ExceedingFieldLengthLimits_ReturnsBadRequest()
    {
        await using var db = CreateInMemoryDb(nameof(CreateOrder_ExceedingFieldLengthLimits_ReturnsBadRequest));
        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var dispatcher = new OrderOutboxDispatcher(db, fakeRabbit, NullLogger<OrderOutboxDispatcher>.Instance);

        var oversizedRequests = new[]
        {
            new CreateOrderRequest(
                new string('A', OrderEndpoints.MaxCustomerNameLength + 1),
                null,
                [new CreateOrderItemRequest("Item", 1, 100m)]),
            new CreateOrderRequest(
                "Valid Customer",
                $"{new string('e', OrderEndpoints.MaxCustomerEmailLength)}@example.com",
                [new CreateOrderItemRequest("Item", 1, 100m)]),
            new CreateOrderRequest(
                "Valid Customer",
                "valid@example.com",
                [new CreateOrderItemRequest("Item", 1, 100m)],
                Notes: new string('N', OrderEndpoints.MaxNotesLength + 1)),
            new CreateOrderRequest(
                "Valid Customer",
                "valid@example.com",
                [new CreateOrderItemRequest(new string('P', OrderEndpoints.MaxProductNameLength + 1), 1, 100m)])
        };

        foreach (var request in oversizedRequests)
        {
            var httpContext = CreateHttpContext();
            var result = await OrderEndpoints.CreateOrderAsync(
                request,
                db,
                dispatcher,
                CreateTestConfiguration(),
                httpContext,
                NullLoggerFactory.Instance,
                CancellationToken.None);

            await result.ExecuteAsync(httpContext);
            Assert.Equal(StatusCodes.Status400BadRequest, httpContext.Response.StatusCode);
        }

        Assert.Empty(db.Orders);
    }

    [Fact]
    public async Task GetOrderStats_ReturnsAccurateStatusCountsRevenueAndPendingOutbox()
    {
        await using var db = CreateInMemoryDb(nameof(GetOrderStats_ReturnsAccurateStatusCountsRevenueAndPendingOutbox));
        var now = DateTimeOffset.UtcNow;

        db.Orders.AddRange(
            new OrderEntity
            {
                Id = Guid.NewGuid(),
                OrderCode = "ORD-STATS-01",
                CustomerName = "Khách 1",
                Status = OrderStatuses.Pending,
                TotalQuantity = 1,
                TotalAmount = 100000m,
                CreatedAt = now,
                UpdatedAt = now,
                CorrelationId = "c1",
                DispatchStatus = OrderDispatchStatuses.PendingOutboxRetry
            },
            new OrderEntity
            {
                Id = Guid.NewGuid(),
                OrderCode = "ORD-STATS-02",
                CustomerName = "Khách 2",
                Status = OrderStatuses.Processing,
                TotalQuantity = 2,
                TotalAmount = 250000m,
                CreatedAt = now,
                UpdatedAt = now,
                CorrelationId = "c2",
                DispatchStatus = OrderDispatchStatuses.Queued
            },
            new OrderEntity
            {
                Id = Guid.NewGuid(),
                OrderCode = "ORD-STATS-03",
                CustomerName = "Khách 3",
                Status = OrderStatuses.Completed,
                TotalQuantity = 1,
                TotalAmount = 1500000m,
                CreatedAt = now,
                UpdatedAt = now,
                CompletedAt = now,
                CorrelationId = "c3",
                DispatchStatus = OrderDispatchStatuses.Queued
            },
            new OrderEntity
            {
                Id = Guid.NewGuid(),
                OrderCode = "ORD-STATS-04",
                CustomerName = "Khách 4",
                Status = OrderStatuses.Completed,
                TotalQuantity = 3,
                TotalAmount = 500000m,
                CreatedAt = now,
                UpdatedAt = now,
                CompletedAt = now,
                CorrelationId = "c4",
                DispatchStatus = OrderDispatchStatuses.Queued
            },
            new OrderEntity
            {
                Id = Guid.NewGuid(),
                OrderCode = "ORD-STATS-05",
                CustomerName = "Khách 5",
                Status = OrderStatuses.Failed,
                TotalQuantity = 1,
                TotalAmount = 999000m,
                CreatedAt = now,
                UpdatedAt = now,
                CompletedAt = now,
                CorrelationId = "c5",
                DispatchStatus = OrderDispatchStatuses.Queued
            });

        db.OutboxMessages.AddRange(
            new OutboxMessageEntity
            {
                Id = Guid.NewGuid(),
                OrderId = Guid.NewGuid(),
                SourceService = OrderEndpoints.OutboxSourceService,
                Exchange = RabbitMqTopology.OrdersExchange,
                RoutingKey = RabbitMqTopology.OrderCreatedRoutingKey,
                MessageId = "m1",
                CorrelationId = "c1",
                PayloadJson = "{}",
                CreatedAt = now,
                PublishedAt = null
            },
            new OutboxMessageEntity
            {
                Id = Guid.NewGuid(),
                OrderId = Guid.NewGuid(),
                SourceService = OrderEndpoints.OutboxSourceService,
                Exchange = RabbitMqTopology.OrdersExchange,
                RoutingKey = RabbitMqTopology.OrderCreatedRoutingKey,
                MessageId = "m2",
                CorrelationId = "c2",
                PayloadJson = "{}",
                CreatedAt = now,
                PublishedAt = now
            },
            new OutboxMessageEntity
            {
                Id = Guid.NewGuid(),
                OrderId = Guid.NewGuid(),
                SourceService = "OrderWorker",
                Exchange = RabbitMqTopology.OrdersExchange,
                RoutingKey = RabbitMqTopology.OrderStatusChangedRoutingKey,
                MessageId = "m3",
                CorrelationId = "c3",
                PayloadJson = "{}",
                CreatedAt = now,
                PublishedAt = null
            });

        await db.SaveChangesAsync();

        var ctx = CreateHttpContext();
        var result = await OrderEndpoints.GetOrderStatsAsync(db, CancellationToken.None);
        await result.ExecuteAsync(ctx);

        Assert.Equal(StatusCodes.Status200OK, ctx.Response.StatusCode);
        var stats = await ReadResponseAsync<OrderStatsDto>(ctx);
        Assert.NotNull(stats);
        Assert.Equal(5, stats!.TotalOrders);
        Assert.Equal(1, stats.PendingCount);
        Assert.Equal(1, stats.ProcessingCount);
        Assert.Equal(2, stats.CompletedCount);
        Assert.Equal(1, stats.FailedCount);
        Assert.Equal(2000000m, stats.CompletedRevenue);
        Assert.Equal(1, stats.PendingOutboxMessages);
    }

    [Fact]
    public async Task GetOrderStats_EmptyDatabase_ReturnsZeroes()
    {
        await using var db = CreateInMemoryDb(nameof(GetOrderStats_EmptyDatabase_ReturnsZeroes));
        var ctx = CreateHttpContext();

        var result = await OrderEndpoints.GetOrderStatsAsync(db, CancellationToken.None);
        await result.ExecuteAsync(ctx);

        Assert.Equal(StatusCodes.Status200OK, ctx.Response.StatusCode);
        var stats = await ReadResponseAsync<OrderStatsDto>(ctx);
        Assert.NotNull(stats);
        Assert.Equal(0, stats!.TotalOrders);
        Assert.Equal(0m, stats.CompletedRevenue);
        Assert.Equal(0, stats.PendingOutboxMessages);
    }

    [Fact]
    public async Task GetHealth_WhenDatabaseConnected_ReturnsHealthyWithPendingOutboxCount()
    {
        await using var db = CreateInMemoryDb(nameof(GetHealth_WhenDatabaseConnected_ReturnsHealthyWithPendingOutboxCount));
        db.OutboxMessages.Add(new OutboxMessageEntity
        {
            Id = Guid.NewGuid(),
            OrderId = Guid.NewGuid(),
            SourceService = OrderEndpoints.OutboxSourceService,
            Exchange = RabbitMqTopology.OrdersExchange,
            RoutingKey = RabbitMqTopology.OrderCreatedRoutingKey,
            MessageId = "health-m1",
            CorrelationId = "c-health",
            PayloadJson = "{}",
            CreatedAt = DateTimeOffset.UtcNow,
            PublishedAt = null
        });
        await db.SaveChangesAsync();

        var ctx = CreateHttpContext();
        var result = await OrderEndpoints.GetHealthAsync(db, CancellationToken.None);
        await result.ExecuteAsync(ctx);

        Assert.Equal(StatusCodes.Status200OK, ctx.Response.StatusCode);
        ctx.Response.Body.Seek(0, SeekOrigin.Begin);
        using var doc = await JsonDocument.ParseAsync(ctx.Response.Body);
        Assert.Equal("OrderApi", doc.RootElement.GetProperty("service").GetString());
        Assert.Equal("Healthy", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal(1, doc.RootElement.GetProperty("pendingOutboxMessages").GetInt32());
    }

    [Fact]
    public async Task RetryOrder_FailedOrder_ResetsToPendingClearsFailureAndDispatchesEvent()
    {
        await using var db = CreateInMemoryDb(nameof(RetryOrder_FailedOrder_ResetsToPendingClearsFailureAndDispatchesEvent));
        var now = DateTimeOffset.UtcNow.AddMinutes(-5);
        var orderId = Guid.NewGuid();

        db.Orders.Add(new OrderEntity
        {
            Id = orderId,
            OrderCode = "ORD-20270101-FAIL01",
            CustomerName = "Lê Hoàng Nam",
            Status = OrderStatuses.Failed,
            FailureReason = "Simulated failure",
            SimulateFailure = true,
            TotalQuantity = 1,
            TotalAmount = 500000m,
            CreatedAt = now,
            UpdatedAt = now.AddSeconds(10),
            CompletedAt = now.AddSeconds(10),
            CorrelationId = "corr-orig",
            DispatchStatus = OrderDispatchStatuses.Queued,
            Items = [new OrderItemEntity { Id = Guid.NewGuid(), OrderId = orderId, ProductName = "Bàn phím cơ", Quantity = 1, UnitPrice = 500000m }],
            StatusHistory =
            [
                new OrderStatusHistoryEntity { Id = Guid.NewGuid(), OrderId = orderId, FromStatus = null, ToStatus = OrderStatuses.Pending, Reason = "Created", CorrelationId = "corr-orig", ChangedAt = now },
                new OrderStatusHistoryEntity { Id = Guid.NewGuid(), OrderId = orderId, FromStatus = OrderStatuses.Pending, ToStatus = OrderStatuses.Failed, Reason = "Failed", CorrelationId = "corr-orig", ChangedAt = now.AddSeconds(10) }
            ]
        });
        await db.SaveChangesAsync();

        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var dispatcher = new OrderOutboxDispatcher(db, fakeRabbit, NullLogger<OrderOutboxDispatcher>.Instance);
        var httpContext = CreateHttpContext("corr-retry-01");

        // Verify lookup by OrderCode (case-insensitive)
        var result = await OrderEndpoints.RetryOrderAsync(
            "ord-20270101-fail01",
            db,
            dispatcher,
            CreateTestConfiguration(),
            httpContext,
            NullLoggerFactory.Instance,
            CancellationToken.None);

        await result.ExecuteAsync(httpContext);

        Assert.Equal(StatusCodes.Status202Accepted, httpContext.Response.StatusCode);
        var dto = await ReadResponseAsync<OrderDto>(httpContext);
        Assert.NotNull(dto);
        Assert.Equal(OrderStatuses.Pending, dto!.Status);
        Assert.Null(dto.FailureReason);
        Assert.Null(dto.CompletedAt);
        Assert.Equal("corr-retry-01", dto.CorrelationId);
        Assert.Equal(OrderDispatchStatuses.Queued, dto.DispatchStatus);
        Assert.Equal(3, dto.StatusHistory.Count);
        Assert.Equal(OrderStatuses.Failed, dto.StatusHistory[^1].FromStatus);
        Assert.Equal(OrderStatuses.Pending, dto.StatusHistory[^1].ToStatus);

        var storedOrder = await db.Orders.SingleAsync(o => o.Id == orderId);
        Assert.False(storedOrder.SimulateFailure);

        Assert.Single(fakeRabbit.PublishedMessages);
        Assert.Equal(RabbitMqTopology.OrderCreatedRoutingKey, fakeRabbit.PublishedMessages[0].RoutingKey);
        Assert.Equal("corr-retry-01", fakeRabbit.PublishedMessages[0].CorrelationId);
    }

    [Fact]
    public async Task RetryOrder_WhenRabbitMqUnavailable_AcceptsAndDefersToOutbox()
    {
        await using var db = CreateInMemoryDb(nameof(RetryOrder_WhenRabbitMqUnavailable_AcceptsAndDefersToOutbox));
        var now = DateTimeOffset.UtcNow;
        var orderId = Guid.NewGuid();

        db.Orders.Add(new OrderEntity
        {
            Id = orderId,
            OrderCode = "ORD-20270101-FAIL02",
            CustomerName = "Trần Minh",
            Status = OrderStatuses.Failed,
            FailureReason = "Timeout",
            TotalQuantity = 1,
            TotalAmount = 200000m,
            CreatedAt = now,
            UpdatedAt = now,
            CompletedAt = now,
            CorrelationId = "c-init",
            DispatchStatus = OrderDispatchStatuses.Queued
        });
        await db.SaveChangesAsync();

        var failingRabbit = new FakeRabbitMqConnectionManager(shouldFail: true);
        var dispatcher = new OrderOutboxDispatcher(db, failingRabbit, NullLogger<OrderOutboxDispatcher>.Instance);
        var httpContext = CreateHttpContext("corr-retry-outage");

        var result = await OrderEndpoints.RetryOrderAsync(
            orderId.ToString(),
            db,
            dispatcher,
            CreateTestConfiguration(),
            httpContext,
            NullLoggerFactory.Instance,
            CancellationToken.None);

        await result.ExecuteAsync(httpContext);

        Assert.Equal(StatusCodes.Status202Accepted, httpContext.Response.StatusCode);
        var dto = await ReadResponseAsync<OrderDto>(httpContext);
        Assert.NotNull(dto);
        Assert.Equal(OrderStatuses.Pending, dto!.Status);
        Assert.Equal(OrderDispatchStatuses.PendingOutboxRetry, dto.DispatchStatus);

        var outbox = await db.OutboxMessages.SingleAsync();
        Assert.Null(outbox.PublishedAt);
        Assert.Equal(1, outbox.Attempts);
    }

    [Theory]
    [InlineData(OrderStatuses.Pending)]
    [InlineData(OrderStatuses.Processing)]
    [InlineData(OrderStatuses.Completed)]
    public async Task RetryOrder_NonFailedStatus_ReturnsConflict(string currentStatus)
    {
        await using var db = CreateInMemoryDb($"retry-conflict-{Guid.NewGuid():N}");
        var orderId = Guid.NewGuid();
        var now = DateTimeOffset.UtcNow;

        db.Orders.Add(new OrderEntity
        {
            Id = orderId,
            OrderCode = $"ORD-CONFLICT-{orderId.ToString("N")[..6].ToUpperInvariant()}",
            CustomerName = "Khách Test",
            Status = currentStatus,
            TotalQuantity = 1,
            TotalAmount = 100000m,
            CreatedAt = now,
            UpdatedAt = now,
            CorrelationId = "c-conflict",
            DispatchStatus = OrderDispatchStatuses.Queued
        });
        await db.SaveChangesAsync();

        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var dispatcher = new OrderOutboxDispatcher(db, fakeRabbit, NullLogger<OrderOutboxDispatcher>.Instance);
        var httpContext = CreateHttpContext();

        var result = await OrderEndpoints.RetryOrderAsync(
            orderId.ToString(),
            db,
            dispatcher,
            CreateTestConfiguration(),
            httpContext,
            NullLoggerFactory.Instance,
            CancellationToken.None);

        await result.ExecuteAsync(httpContext);

        Assert.Equal(StatusCodes.Status409Conflict, httpContext.Response.StatusCode);
        Assert.Empty(fakeRabbit.PublishedMessages);
        Assert.Empty(db.OutboxMessages);
    }

    [Fact]
    public async Task RetryOrder_MissingOrder_ReturnsNotFound()
    {
        await using var db = CreateInMemoryDb(nameof(RetryOrder_MissingOrder_ReturnsNotFound));
        var fakeRabbit = new FakeRabbitMqConnectionManager(shouldFail: false);
        var dispatcher = new OrderOutboxDispatcher(db, fakeRabbit, NullLogger<OrderOutboxDispatcher>.Instance);
        var httpContext = CreateHttpContext();

        var result = await OrderEndpoints.RetryOrderAsync(
            "ORD-DOES-NOT-EXIST",
            db,
            dispatcher,
            CreateTestConfiguration(),
            httpContext,
            NullLoggerFactory.Instance,
            CancellationToken.None);

        await result.ExecuteAsync(httpContext);
        Assert.Equal(StatusCodes.Status404NotFound, httpContext.Response.StatusCode);
    }
}

internal sealed class FakeRabbitMqConnectionManager : IRabbitMqConnectionManager
{
    private readonly bool _shouldFail;

    public FakeRabbitMqConnectionManager(bool shouldFail) => _shouldFail = shouldFail;

    public List<(string Exchange, string RoutingKey, string PayloadJson, string MessageId, string CorrelationId)> PublishedMessages { get; } = [];

    public Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken = default) =>
        throw new NotSupportedException();

    public Task PublishJsonAsync<T>(
        string exchange,
        string routingKey,
        T payload,
        string messageId,
        string correlationId,
        CancellationToken cancellationToken = default)
    {
        var json = JsonSerializer.Serialize(payload, new JsonSerializerOptions(JsonSerializerDefaults.Web));
        return PublishRawJsonAsync(exchange, routingKey, json, messageId, correlationId, cancellationToken);
    }

    public Task PublishRawJsonAsync(
        string exchange,
        string routingKey,
        string jsonPayload,
        string messageId,
        string correlationId,
        CancellationToken cancellationToken = default)
    {
        if (_shouldFail)
        {
            throw new InvalidOperationException("Simulated RabbitMQ outage.");
        }

        PublishedMessages.Add((exchange, routingKey, jsonPayload, messageId, correlationId));
        return Task.CompletedTask;
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
