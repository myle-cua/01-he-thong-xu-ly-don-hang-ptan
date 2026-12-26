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
