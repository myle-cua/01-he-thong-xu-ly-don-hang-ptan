using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using OrderContracts.Contracts;
using OrderContracts.Messaging;

namespace OrderData;

public sealed class OutboxRelayOptions
{
    public string SourceService { get; set; } = string.Empty;
    public int PollIntervalSeconds { get; set; } = 2;
    public int PublishTimeoutSeconds { get; set; } = 3;
    public int GracePeriodSeconds { get; set; } = 2;
    public int BatchSize { get; set; } = 20;
}

public interface IOrderOutboxDispatcher
{
    OutboxMessageEntity CreateOutboxMessage<T>(
        Guid orderId,
        string sourceService,
        string exchange,
        string routingKey,
        T payload,
        string messageId,
        string correlationId);

    Task<bool> TryDispatchImmediatelyAsync(
        OutboxMessageEntity outboxMessage,
        OrderEntity? orderToMarkQueued,
        TimeSpan timeout,
        CancellationToken cancellationToken = default);

    Task<int> DispatchPendingBatchAsync(
        string sourceService,
        DateTimeOffset createdBeforeUtc,
        int batchSize,
        TimeSpan publishTimeout,
        CancellationToken cancellationToken = default);
}

public sealed class OrderOutboxDispatcher : IOrderOutboxDispatcher
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly OrderDbContext _db;
    private readonly IRabbitMqConnectionManager _connectionManager;
    private readonly ILogger<OrderOutboxDispatcher> _logger;

    public OrderOutboxDispatcher(
        OrderDbContext db,
        IRabbitMqConnectionManager connectionManager,
        ILogger<OrderOutboxDispatcher> logger)
    {
        _db = db;
        _connectionManager = connectionManager;
        _logger = logger;
    }

    public OutboxMessageEntity CreateOutboxMessage<T>(
        Guid orderId,
        string sourceService,
        string exchange,
        string routingKey,
        T payload,
        string messageId,
        string correlationId) =>
        new()
        {
            Id = Guid.NewGuid(),
            OrderId = orderId,
            SourceService = sourceService,
            Exchange = exchange,
            RoutingKey = routingKey,
            MessageId = messageId,
            CorrelationId = correlationId,
            PayloadJson = JsonSerializer.Serialize(payload, JsonOptions),
            CreatedAt = DateTimeOffset.UtcNow
        };

    public async Task<bool> TryDispatchImmediatelyAsync(
        OutboxMessageEntity outboxMessage,
        OrderEntity? orderToMarkQueued,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        var published = await TryPublishMessageAsync(outboxMessage, timeout, cancellationToken);
        if (published && orderToMarkQueued is not null)
        {
            orderToMarkQueued.DispatchStatus = OrderDispatchStatuses.Queued;
        }

        await _db.SaveChangesAsync(cancellationToken);
        return published;
    }

    public async Task<int> DispatchPendingBatchAsync(
        string sourceService,
        DateTimeOffset createdBeforeUtc,
        int batchSize,
        TimeSpan publishTimeout,
        CancellationToken cancellationToken = default)
    {
        var pendingMessages = await _db.OutboxMessages
            .Where(m => m.SourceService == sourceService
                        && m.PublishedAt == null
                        && m.CreatedAt <= createdBeforeUtc)
            .OrderBy(m => m.CreatedAt)
            .Take(batchSize)
            .ToListAsync(cancellationToken);

        if (pendingMessages.Count == 0)
        {
            return 0;
        }

        var dispatchedCount = 0;
        foreach (var message in pendingMessages)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var published = await TryPublishMessageAsync(message, publishTimeout, cancellationToken);
            if (!published)
            {
                // Stop batch early when broker is unavailable so we preserve ordering and avoid redundant timeouts.
                break;
            }

            dispatchedCount++;
            if (message.RoutingKey == RabbitMqTopology.OrderCreatedRoutingKey)
            {
                var order = await _db.Orders.FirstOrDefaultAsync(o => o.Id == message.OrderId, cancellationToken);
                if (order is not null && order.DispatchStatus != OrderDispatchStatuses.Queued)
                {
                    order.DispatchStatus = OrderDispatchStatuses.Queued;
                }
            }
        }

        await _db.SaveChangesAsync(cancellationToken);
        return dispatchedCount;
    }

    private async Task<bool> TryPublishMessageAsync(
        OutboxMessageEntity message,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(timeout);

        message.Attempts++;

        try
        {
            await _connectionManager.PublishRawJsonAsync(
                exchange: message.Exchange,
                routingKey: message.RoutingKey,
                jsonPayload: message.PayloadJson,
                messageId: message.MessageId,
                correlationId: message.CorrelationId,
                cancellationToken: timeoutCts.Token);

            message.PublishedAt = DateTimeOffset.UtcNow;
            message.LastError = null;
            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            message.LastError = ex.Message.Length > 1000 ? ex.Message[..1000] : ex.Message;
            _logger.LogWarning(
                ex,
                "Outbox dispatch deferred for {SourceService} message {MessageId} (OrderId={OrderId}, RoutingKey={RoutingKey}, Attempt={Attempt}).",
                message.SourceService,
                message.MessageId,
                message.OrderId,
                message.RoutingKey,
                message.Attempts);
            return false;
        }
    }
}

public sealed class OutboxRelayBackgroundService : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly OutboxRelayOptions _options;
    private readonly ILogger<OutboxRelayBackgroundService> _logger;

    public OutboxRelayBackgroundService(
        IServiceScopeFactory scopeFactory,
        IOptions<OutboxRelayOptions> options,
        ILogger<OutboxRelayBackgroundService> logger)
    {
        _scopeFactory = scopeFactory;
        _options = options.Value;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var pollDelay = TimeSpan.FromSeconds(Math.Max(1, _options.PollIntervalSeconds));
        var publishTimeout = TimeSpan.FromSeconds(Math.Max(1, _options.PublishTimeoutSeconds));

        _logger.LogInformation(
            "Outbox relay started for {SourceService} (poll={PollSeconds}s).",
            _options.SourceService,
            pollDelay.TotalSeconds);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var scope = _scopeFactory.CreateScope();
                var dispatcher = scope.ServiceProvider.GetRequiredService<IOrderOutboxDispatcher>();
                var cutoff = DateTimeOffset.UtcNow.AddSeconds(-Math.Max(0, _options.GracePeriodSeconds));

                var dispatched = await dispatcher.DispatchPendingBatchAsync(
                    _options.SourceService,
                    cutoff,
                    _options.BatchSize,
                    publishTimeout,
                    stoppingToken);

                if (dispatched > 0)
                {
                    _logger.LogInformation(
                        "Outbox relay dispatched {Count} pending message(s) for {SourceService}.",
                        dispatched,
                        _options.SourceService);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Outbox relay cycle error for {SourceService}.", _options.SourceService);
            }

            try
            {
                await Task.Delay(pollDelay, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }
}

public static class OutboxServiceCollectionExtensions
{
    public static IServiceCollection AddOrderOutbox(
        this IServiceCollection services,
        string sourceService,
        int pollIntervalSeconds = 2,
        int publishTimeoutSeconds = 3)
    {
        services.AddScoped<IOrderOutboxDispatcher, OrderOutboxDispatcher>();
        services.Configure<OutboxRelayOptions>(opts =>
        {
            opts.SourceService = sourceService;
            opts.PollIntervalSeconds = pollIntervalSeconds;
            opts.PublishTimeoutSeconds = publishTimeoutSeconds;
        });
        services.AddHostedService<OutboxRelayBackgroundService>();
        return services;
    }
}
