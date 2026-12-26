using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using NotificationService.Hubs;
using OrderContracts.Contracts;
using OrderContracts.Messaging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace NotificationService.Workers;

public sealed class OrderStatusConsumerWorker : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly IRabbitMqConnectionManager _connectionManager;
    private readonly IHubContext<OrderNotificationHub> _hubContext;
    private readonly ILogger<OrderStatusConsumerWorker> _logger;

    public OrderStatusConsumerWorker(
        IRabbitMqConnectionManager connectionManager,
        IHubContext<OrderNotificationHub> hubContext,
        ILogger<OrderStatusConsumerWorker> logger)
    {
        _connectionManager = connectionManager;
        _hubContext = hubContext;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            IChannel? channel = null;
            try
            {
                var connection = await _connectionManager.GetConnectionAsync(stoppingToken);
                channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);
                await RabbitMqTopology.DeclareAllAsync(channel, stoppingToken);
                await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 10, global: false, cancellationToken: stoppingToken);

                var channelClosedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                channel.ChannelShutdownAsync += (_, ea) =>
                {
                    _logger.LogWarning("NotificationService consumer channel closed: {ReplyText}", ea.ReplyText);
                    channelClosedTcs.TrySetResult();
                    return Task.CompletedTask;
                };

                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.ReceivedAsync += async (_, eventArgs) =>
                {
                    await HandleMessageAsync(channel, eventArgs, stoppingToken);
                };

                await channel.BasicConsumeAsync(
                    queue: RabbitMqTopology.NotificationOrderStatusQueue,
                    autoAck: false,
                    consumer: consumer,
                    cancellationToken: stoppingToken);

                _logger.LogInformation(
                    "NotificationService is listening on queue '{Queue}'.",
                    RabbitMqTopology.NotificationOrderStatusQueue);

                await Task.WhenAny(Task.Delay(Timeout.Infinite, stoppingToken), channelClosedTcs.Task);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "NotificationService consumer loop error. Reconnecting in 3s...");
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
                        // Ignore disposal errors on closed channel.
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
        OrderStatusChangedEvent? statusEvent;

        try
        {
            statusEvent = JsonSerializer.Deserialize<OrderStatusChangedEvent>(json, JsonOptions);
        }
        catch (JsonException ex)
        {
            _logger.LogError(
                ex,
                "Malformed OrderStatusChangedEvent JSON (DeliveryTag={Tag}). Routing to DLQ.",
                eventArgs.DeliveryTag);
            await SafeNackAsync(channel, eventArgs.DeliveryTag, requeue: false);
            return;
        }

        if (statusEvent is null)
        {
            await SafeNackAsync(channel, eventArgs.DeliveryTag, requeue: false);
            return;
        }

        using var logScope = _logger.BeginScope(new Dictionary<string, object>
        {
            ["CorrelationId"] = statusEvent.CorrelationId,
            ["OrderId"] = statusEvent.OrderId,
            ["OrderCode"] = statusEvent.OrderCode
        });

        try
        {
            await _hubContext.Clients.All.SendAsync("OrderStatusChanged", statusEvent, stoppingToken);
            await _hubContext.Clients
                .Group(OrderNotificationHub.GetOrderGroupName(statusEvent.OrderId.ToString()))
                .SendAsync("OrderUpdated", statusEvent, stoppingToken);

            await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, cancellationToken: stoppingToken);

            _logger.LogInformation(
                "Pushed SignalR OrderStatusChanged for {OrderCode} ({OrderId}): {PreviousStatus} -> {NewStatus} [CorrelationId={CorrelationId}].",
                statusEvent.OrderCode,
                statusEvent.OrderId,
                statusEvent.PreviousStatus ?? "None",
                statusEvent.NewStatus,
                statusEvent.CorrelationId);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            await SafeNackAsync(channel, eventArgs.DeliveryTag, requeue: true);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                ex,
                "Error broadcasting SignalR notification for order {OrderCode}. Requeueing...",
                statusEvent.OrderCode);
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
