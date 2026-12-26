using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Options;
using OrderContracts.Contracts;
using OrderContracts.Messaging;
using OrderWorker.Options;
using OrderWorker.Services;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace OrderWorker.Workers;

public sealed class OrderConsumerWorker : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IRabbitMqConnectionManager _connectionManager;
    private readonly OrderWorkerOptions _options;
    private readonly ILogger<OrderConsumerWorker> _logger;

    public OrderConsumerWorker(
        IServiceScopeFactory scopeFactory,
        IRabbitMqConnectionManager connectionManager,
        IOptions<OrderWorkerOptions> options,
        ILogger<OrderConsumerWorker> logger)
    {
        _scopeFactory = scopeFactory;
        _connectionManager = connectionManager;
        _options = options.Value;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var prefetchCount = (ushort)Math.Clamp(_options.PrefetchCount, 1, 100);

        while (!stoppingToken.IsCancellationRequested)
        {
            IChannel? channel = null;
            try
            {
                var connection = await _connectionManager.GetConnectionAsync(stoppingToken);
                channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);
                await RabbitMqTopology.DeclareAllAsync(channel, stoppingToken);
                await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: prefetchCount, global: false, cancellationToken: stoppingToken);

                var channelClosedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                channel.ChannelShutdownAsync += (_, ea) =>
                {
                    _logger.LogWarning("OrderWorker consumer channel closed: {ReplyText}", ea.ReplyText);
                    channelClosedTcs.TrySetResult();
                    return Task.CompletedTask;
                };

                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.ReceivedAsync += async (_, eventArgs) =>
                {
                    await HandleMessageAsync(channel, eventArgs, stoppingToken);
                };

                await channel.BasicConsumeAsync(
                    queue: RabbitMqTopology.OrderProcessingQueue,
                    autoAck: false,
                    consumer: consumer,
                    cancellationToken: stoppingToken);

                _logger.LogInformation(
                    "OrderWorker is listening on queue '{Queue}' (prefetch={Prefetch}, delayMs={DelayMs}).",
                    RabbitMqTopology.OrderProcessingQueue,
                    prefetchCount,
                    _options.ProcessingDelayMs);

                await Task.WhenAny(Task.Delay(Timeout.Infinite, stoppingToken), channelClosedTcs.Task);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "OrderWorker consumer loop error. Reconnecting in 3s...");
            }
            finally
            {
                if (channel is not null)
                {
                    try
                    {
                        await channel.DisposeAsync();
                    }
                    catch
                    {
                        // Ignore channel disposal errors during reconnect/shutdown.
                    }
                }
            }

            if (!stoppingToken.IsCancellationRequested)
            {
                await Task.Delay(TimeSpan.FromSeconds(3), stoppingToken);
            }
        }
    }

    private async Task HandleMessageAsync(
        IChannel channel,
        BasicDeliverEventArgs eventArgs,
        CancellationToken stoppingToken)
    {
        var json = Encoding.UTF8.GetString(eventArgs.Body.Span);
        OrderCreatedEvent? orderEvent;

        try
        {
            orderEvent = JsonSerializer.Deserialize<OrderCreatedEvent>(json, JsonOptions);
        }
        catch (JsonException ex)
        {
            _logger.LogError(
                ex,
                "Malformed JSON order message (DeliveryTag={DeliveryTag}). Routing to DLQ.",
                eventArgs.DeliveryTag);
            await SafeNackAsync(channel, eventArgs.DeliveryTag, requeue: false);
            return;
        }

        if (orderEvent is null)
        {
            _logger.LogError(
                "Null order payload (DeliveryTag={DeliveryTag}). Routing to DLQ.",
                eventArgs.DeliveryTag);
            await SafeNackAsync(channel, eventArgs.DeliveryTag, requeue: false);
            return;
        }

        using var logScope = _logger.BeginScope(new Dictionary<string, object>
        {
            ["CorrelationId"] = orderEvent.CorrelationId,
            ["OrderId"] = orderEvent.OrderId,
            ["OrderCode"] = orderEvent.OrderCode
        });

        try
        {
            using var scope = _scopeFactory.CreateScope();
            var processor = scope.ServiceProvider.GetRequiredService<IOrderProcessor>();
            var outcome = await processor.ProcessAsync(orderEvent, stoppingToken);

            switch (outcome)
            {
                case OrderProcessOutcome.Completed:
                case OrderProcessOutcome.Failed:
                case OrderProcessOutcome.DuplicateSkipped:
                    await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
                    break;
                case OrderProcessOutcome.NotFound:
                    await SafeNackAsync(channel, eventArgs.DeliveryTag, requeue: false);
                    break;
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            await SafeNackAsync(channel, eventArgs.DeliveryTag, requeue: true);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                ex,
                "Transient error processing order {OrderCode} ({OrderId}). Backing off 2s and requeueing...",
                orderEvent.OrderCode,
                orderEvent.OrderId);

            try
            {
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
            catch (OperationCanceledException)
            {
                // Ignore cancellation during backoff.
            }

            await SafeNackAsync(channel, eventArgs.DeliveryTag, requeue: true);
        }
    }

    private async Task SafeNackAsync(IChannel channel, ulong deliveryTag, bool requeue)
    {
        try
        {
            if (channel.IsOpen)
            {
                await channel.BasicNackAsync(deliveryTag, multiple: false, requeue: requeue);
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to NACK delivery tag {DeliveryTag}.", deliveryTag);
        }
    }
}
