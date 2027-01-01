using System.Net.Mail;
using Microsoft.EntityFrameworkCore;
using OrderContracts.Contracts;
using OrderContracts.Messaging;
using OrderData;

namespace OrderApi.Endpoints;

public static class OrderEndpoints
{
    public const string CorrelationIdItemKey = "CorrelationId";
    public const string OutboxSourceService = "OrderApi";
    public const int MaxCustomerNameLength = 150;
    public const int MaxCustomerEmailLength = 200;
    public const int MaxNotesLength = 500;
    public const int MaxProductNameLength = 200;

    public static IEndpointRouteBuilder MapOrderEndpoints(this IEndpointRouteBuilder app)
    {
        app.MapGet("/health", GetHealthAsync);
        app.MapPost("/orders", CreateOrderAsync);
        app.MapGet("/orders", GetOrdersAsync);
        app.MapGet("/orders/stats", GetOrderStatsAsync);
        app.MapGet("/orders/{id}", GetOrderByIdAsync);
        app.MapPost("/orders/{id}/retry", RetryOrderAsync);

        return app;
    }

    public static async Task<IResult> GetHealthAsync(
        OrderDbContext db,
        CancellationToken cancellationToken)
    {
        var dbHealthy = false;
        var pendingOutboxCount = 0;

        try
        {
            dbHealthy = await db.Database.CanConnectAsync(cancellationToken);
            if (dbHealthy)
            {
                pendingOutboxCount = await db.OutboxMessages
                    .AsNoTracking()
                    .CountAsync(m => m.SourceService == OutboxSourceService && m.PublishedAt == null, cancellationToken);
            }
        }
        catch
        {
            dbHealthy = false;
        }

        var payload = new
        {
            service = "OrderApi",
            status = dbHealthy ? "Healthy" : "Degraded",
            database = dbHealthy ? "Connected" : "Unavailable",
            pendingOutboxMessages = pendingOutboxCount,
            utcTime = DateTimeOffset.UtcNow
        };

        return dbHealthy
            ? Results.Ok(payload)
            : Results.Json(payload, statusCode: StatusCodes.Status503ServiceUnavailable);
    }

    public static async Task<IResult> CreateOrderAsync(
        CreateOrderRequest request,
        OrderDbContext db,
        IOrderOutboxDispatcher outboxDispatcher,
        IConfiguration configuration,
        HttpContext httpContext,
        ILoggerFactory loggerFactory,
        CancellationToken cancellationToken)
    {
        var logger = loggerFactory.CreateLogger("OrderApi.Endpoints");
        var correlationId = GetCorrelationId(httpContext);

        var validationError = ValidateCreateOrderRequest(request);
        if (validationError is not null)
        {
            return Results.BadRequest(new { error = validationError });
        }

        var now = DateTimeOffset.UtcNow;
        var orderId = Guid.NewGuid();
        var orderCode = $"ORD-{now:yyyyMMdd}-{orderId.ToString("N")[..6].ToUpperInvariant()}";

        var itemEntities = request.Items.Select(item => new OrderItemEntity
        {
            Id = Guid.NewGuid(),
            OrderId = orderId,
            ProductName = item.ProductName.Trim(),
            Quantity = item.Quantity,
            UnitPrice = item.UnitPrice
        }).ToList();

        var totalQuantity = itemEntities.Sum(i => i.Quantity);
        var totalAmount = itemEntities.Sum(i => i.Quantity * i.UnitPrice);

        var orderEntity = new OrderEntity
        {
            Id = orderId,
            OrderCode = orderCode,
            CustomerName = request.CustomerName.Trim(),
            CustomerEmail = string.IsNullOrWhiteSpace(request.CustomerEmail) ? null : request.CustomerEmail.Trim(),
            Status = OrderStatuses.Pending,
            Notes = string.IsNullOrWhiteSpace(request.Notes) ? null : request.Notes.Trim(),
            SimulateFailure = request.SimulateFailure,
            TotalQuantity = totalQuantity,
            TotalAmount = totalAmount,
            CreatedAt = now,
            UpdatedAt = now,
            CorrelationId = correlationId,
            DispatchStatus = OrderDispatchStatuses.PendingOutboxRetry,
            Items = itemEntities,
            StatusHistory =
            [
                new OrderStatusHistoryEntity
                {
                    Id = Guid.NewGuid(),
                    OrderId = orderId,
                    FromStatus = null,
                    ToStatus = OrderStatuses.Pending,
                    Reason = "Đơn hàng đã được tiếp nhận và đang chờ đưa vào hàng đợi xử lý.",
                    CorrelationId = correlationId,
                    ChangedAt = now
                }
            ]
        };

        var orderCreatedEvent = new OrderCreatedEvent(
            EventId: Guid.NewGuid(),
            OrderId: orderEntity.Id,
            OrderCode: orderEntity.OrderCode,
            CustomerName: orderEntity.CustomerName,
            TotalQuantity: orderEntity.TotalQuantity,
            TotalAmount: orderEntity.TotalAmount,
            SimulateFailure: orderEntity.SimulateFailure,
            CreatedAt: orderEntity.CreatedAt,
            CorrelationId: correlationId);

        var outboxMessage = outboxDispatcher.CreateOutboxMessage(
            orderId: orderEntity.Id,
            sourceService: OutboxSourceService,
            exchange: RabbitMqTopology.OrdersExchange,
            routingKey: RabbitMqTopology.OrderCreatedRoutingKey,
            payload: orderCreatedEvent,
            messageId: $"{orderEntity.Id}:created",
            correlationId: correlationId);

        db.Orders.Add(orderEntity);
        db.OutboxMessages.Add(outboxMessage);
        await db.SaveChangesAsync(cancellationToken);

        var publishTimeoutSeconds = Math.Clamp(configuration.GetValue("Messaging:PublishTimeoutSeconds", 3), 1, 15);
        var publishedImmediately = await outboxDispatcher.TryDispatchImmediatelyAsync(
            outboxMessage,
            orderEntity,
            TimeSpan.FromSeconds(publishTimeoutSeconds),
            cancellationToken);

        logger.LogInformation(
            "Created order {OrderCode} ({OrderId}) for customer '{CustomerName}' with {ItemCount} item(s), totalQty={TotalQuantity}, dispatchStatus={DispatchStatus} [CorrelationId={CorrelationId}].",
            orderEntity.OrderCode,
            orderEntity.Id,
            orderEntity.CustomerName,
            itemEntities.Count,
            orderEntity.TotalQuantity,
            orderEntity.DispatchStatus,
            correlationId);

        if (!publishedImmediately)
        {
            logger.LogWarning(
                "Order {OrderCode} ({OrderId}) persisted in DB and queued in outbox for retry because RabbitMQ is temporarily unavailable [CorrelationId={CorrelationId}].",
                orderEntity.OrderCode,
                orderEntity.Id,
                correlationId);
        }

        return Results.Created($"/orders/{orderEntity.Id}", OrderMapper.ToOrderDto(orderEntity));
    }

    public static async Task<IResult> GetOrdersAsync(
        string? status,
        string? customer,
        int? limit,
        OrderDbContext db,
        CancellationToken cancellationToken)
    {
        string? normalizedStatus = null;
        if (!string.IsNullOrWhiteSpace(status))
        {
            normalizedStatus = OrderStatuses.Normalize(status);
            if (normalizedStatus is null)
            {
                return Results.BadRequest(new
                {
                    error = $"Invalid status '{status}'. Allowed values: Pending, Processing, Completed, Failed."
                });
            }
        }

        var effectiveLimit = Math.Clamp(limit ?? 50, 1, 500);

        IQueryable<OrderEntity> query = db.Orders
            .AsNoTracking()
            .Include(o => o.Items)
            .Include(o => o.StatusHistory);

        if (normalizedStatus is not null)
        {
            query = query.Where(o => o.Status == normalizedStatus);
        }

        if (!string.IsNullOrWhiteSpace(customer))
        {
            var customerFilter = customer.Trim().ToLowerInvariant();
            query = query.Where(o =>
                o.CustomerName.ToLower().Contains(customerFilter) ||
                o.OrderCode.ToLower().Contains(customerFilter));
        }

        var entities = await query
            .OrderByDescending(o => o.CreatedAt)
            .Take(effectiveLimit)
            .ToListAsync(cancellationToken);

        return Results.Ok(entities.Select(OrderMapper.ToOrderDto).ToList());
    }

    public static async Task<IResult> GetOrderStatsAsync(
        OrderDbContext db,
        CancellationToken cancellationToken)
    {
        var grouped = await db.Orders
            .AsNoTracking()
            .GroupBy(o => o.Status)
            .Select(g => new { Status = g.Key, Count = g.Count() })
            .ToListAsync(cancellationToken);

        int CountFor(string status) =>
            grouped.FirstOrDefault(x => string.Equals(x.Status, status, StringComparison.OrdinalIgnoreCase))?.Count ?? 0;

        var pendingCount = CountFor(OrderStatuses.Pending);
        var processingCount = CountFor(OrderStatuses.Processing);
        var completedCount = CountFor(OrderStatuses.Completed);
        var failedCount = CountFor(OrderStatuses.Failed);
        var totalOrders = grouped.Sum(x => x.Count);

        var completedRevenue = await db.Orders
            .AsNoTracking()
            .Where(o => o.Status == OrderStatuses.Completed)
            .SumAsync(o => (decimal?)o.TotalAmount, cancellationToken) ?? 0m;

        var pendingOutboxMessages = await db.OutboxMessages
            .AsNoTracking()
            .CountAsync(m => m.SourceService == OutboxSourceService && m.PublishedAt == null, cancellationToken);

        var stats = new OrderStatsDto(
            TotalOrders: totalOrders,
            PendingCount: pendingCount,
            ProcessingCount: processingCount,
            CompletedCount: completedCount,
            FailedCount: failedCount,
            CompletedRevenue: completedRevenue,
            PendingOutboxMessages: pendingOutboxMessages,
            GeneratedAt: DateTimeOffset.UtcNow);

        return Results.Ok(stats);
    }

    public static async Task<IResult> GetOrderByIdAsync(
        string id,
        OrderDbContext db,
        CancellationToken cancellationToken)
    {
        var entity = await FindOrderAsync(id, db, asNoTracking: true, cancellationToken);
        if (entity is null)
        {
            return Results.NotFound(new { error = $"Order '{id}' was not found." });
        }

        return Results.Ok(OrderMapper.ToOrderDto(entity));
    }

    public static async Task<IResult> RetryOrderAsync(
        string id,
        OrderDbContext db,
        IOrderOutboxDispatcher outboxDispatcher,
        IConfiguration configuration,
        HttpContext httpContext,
        ILoggerFactory loggerFactory,
        CancellationToken cancellationToken)
    {
        var logger = loggerFactory.CreateLogger("OrderApi.Endpoints");
        var correlationId = GetCorrelationId(httpContext);

        var orderEntity = await FindOrderAsync(id, db, asNoTracking: false, cancellationToken);
        if (orderEntity is null)
        {
            return Results.NotFound(new { error = $"Order '{id}' was not found." });
        }

        if (!string.Equals(orderEntity.Status, OrderStatuses.Failed, StringComparison.OrdinalIgnoreCase))
        {
            return Results.Conflict(new
            {
                error = $"Only orders in '{OrderStatuses.Failed}' status can be retried. Current status: '{orderEntity.Status}'."
            });
        }

        var now = DateTimeOffset.UtcNow;
        var previousStatus = orderEntity.Status;

        orderEntity.Status = OrderStatuses.Pending;
        orderEntity.FailureReason = null;
        orderEntity.CompletedAt = null;
        orderEntity.SimulateFailure = false;
        orderEntity.UpdatedAt = now;
        orderEntity.CorrelationId = correlationId;
        orderEntity.DispatchStatus = OrderDispatchStatuses.PendingOutboxRetry;

        var retryHistory = new OrderStatusHistoryEntity
        {
            Id = Guid.NewGuid(),
            OrderId = orderEntity.Id,
            FromStatus = previousStatus,
            ToStatus = OrderStatuses.Pending,
            Reason = "Yêu cầu xử lý lại đơn hàng thất bại và đưa trở lại hàng đợi.",
            CorrelationId = correlationId,
            ChangedAt = now
        };

        db.OrderStatusHistory.Add(retryHistory);

        var orderCreatedEvent = new OrderCreatedEvent(
            EventId: Guid.NewGuid(),
            OrderId: orderEntity.Id,
            OrderCode: orderEntity.OrderCode,
            CustomerName: orderEntity.CustomerName,
            TotalQuantity: orderEntity.TotalQuantity,
            TotalAmount: orderEntity.TotalAmount,
            SimulateFailure: false,
            CreatedAt: now,
            CorrelationId: correlationId);

        var outboxMessage = outboxDispatcher.CreateOutboxMessage(
            orderId: orderEntity.Id,
            sourceService: OutboxSourceService,
            exchange: RabbitMqTopology.OrdersExchange,
            routingKey: RabbitMqTopology.OrderCreatedRoutingKey,
            payload: orderCreatedEvent,
            messageId: $"{orderEntity.Id}:retry:{now.ToUnixTimeMilliseconds()}",
            correlationId: correlationId);

        db.OutboxMessages.Add(outboxMessage);
        await db.SaveChangesAsync(cancellationToken);

        var publishTimeoutSeconds = Math.Clamp(configuration.GetValue("Messaging:PublishTimeoutSeconds", 3), 1, 15);
        var publishedImmediately = await outboxDispatcher.TryDispatchImmediatelyAsync(
            outboxMessage,
            orderEntity,
            TimeSpan.FromSeconds(publishTimeoutSeconds),
            cancellationToken);

        logger.LogInformation(
            "Retried failed order {OrderCode} ({OrderId}), dispatchStatus={DispatchStatus} [CorrelationId={CorrelationId}].",
            orderEntity.OrderCode,
            orderEntity.Id,
            orderEntity.DispatchStatus,
            correlationId);

        if (!publishedImmediately)
        {
            logger.LogWarning(
                "Retried order {OrderCode} ({OrderId}) queued in outbox for retry because RabbitMQ is temporarily unavailable [CorrelationId={CorrelationId}].",
                orderEntity.OrderCode,
                orderEntity.Id,
                correlationId);
        }

        return Results.Accepted($"/orders/{orderEntity.Id}", OrderMapper.ToOrderDto(orderEntity));
    }

    private static Task<OrderEntity?> FindOrderAsync(
        string id,
        OrderDbContext db,
        bool asNoTracking,
        CancellationToken cancellationToken)
    {
        IQueryable<OrderEntity> query = db.Orders;
        if (asNoTracking)
        {
            query = query.AsNoTracking();
        }

        query = query
            .Include(o => o.Items)
            .Include(o => o.StatusHistory);

        if (Guid.TryParse(id, out var orderGuid))
        {
            return query.FirstOrDefaultAsync(o => o.Id == orderGuid, cancellationToken);
        }

        var normalizedCode = id.Trim().ToUpperInvariant();
        return query.FirstOrDefaultAsync(o => o.OrderCode == normalizedCode, cancellationToken);
    }

    private static string? ValidateCreateOrderRequest(CreateOrderRequest? request)
    {
        if (request is null)
        {
            return "Request body is required.";
        }

        if (string.IsNullOrWhiteSpace(request.CustomerName))
        {
            return "CustomerName is required.";
        }

        if (request.CustomerName.Trim().Length > MaxCustomerNameLength)
        {
            return $"CustomerName cannot exceed {MaxCustomerNameLength} characters.";
        }

        if (!string.IsNullOrWhiteSpace(request.CustomerEmail))
        {
            var trimmedEmail = request.CustomerEmail.Trim();
            if (trimmedEmail.Length > MaxCustomerEmailLength)
            {
                return $"CustomerEmail cannot exceed {MaxCustomerEmailLength} characters.";
            }

            if (trimmedEmail.Any(char.IsWhiteSpace)
                || !MailAddress.TryCreate(trimmedEmail, out var parsedEmail)
                || !string.Equals(parsedEmail.Address, trimmedEmail, StringComparison.Ordinal)
                || !parsedEmail.Host.Contains('.'))
            {
                return "CustomerEmail must be a valid email address.";
            }
        }

        if (!string.IsNullOrWhiteSpace(request.Notes) && request.Notes.Trim().Length > MaxNotesLength)
        {
            return $"Notes cannot exceed {MaxNotesLength} characters.";
        }

        if (request.Items is null || request.Items.Count == 0)
        {
            return "Order must contain at least one item.";
        }

        for (var i = 0; i < request.Items.Count; i++)
        {
            var item = request.Items[i];
            if (string.IsNullOrWhiteSpace(item.ProductName))
            {
                return $"Items[{i}].ProductName is required.";
            }

            if (item.ProductName.Trim().Length > MaxProductNameLength)
            {
                return $"Items[{i}].ProductName cannot exceed {MaxProductNameLength} characters.";
            }

            if (item.Quantity <= 0)
            {
                return $"Items[{i}].Quantity must be greater than 0.";
            }

            if (item.UnitPrice < 0)
            {
                return $"Items[{i}].UnitPrice cannot be negative.";
            }
        }

        return null;
    }

    private static string GetCorrelationId(HttpContext context) =>
        context.Items.TryGetValue(CorrelationIdItemKey, out var value)
        && value is string str
        && !string.IsNullOrWhiteSpace(str)
            ? str
            : Guid.NewGuid().ToString("N")[..12];
}
