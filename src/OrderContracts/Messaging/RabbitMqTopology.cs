using RabbitMQ.Client;

namespace OrderContracts.Messaging;

public static class RabbitMqTopology
{
    public const string OrdersExchange = "orders.events";
    public const string DeadLetterExchange = "orders.dlx";

    public const string OrderProcessingQueue = "order.processing";
    public const string OrderProcessingDlq = "order.processing.dlq";
    public const string NotificationOrderStatusQueue = "notification.order.status";
    public const string NotificationOrderStatusDlq = "notification.order.status.dlq";

    public const string OrderCreatedRoutingKey = "order.created";
    public const string OrderStatusChangedRoutingKey = "order.status.changed";
    public const string OrderProcessingDlqRoutingKey = "order.processing.dlq";
    public const string NotificationDlqRoutingKey = "notification.order.status.dlq";

    /// <summary>
    /// Idempotently declares exchanges, durable queues, dead-letter queues, and bindings.
    /// </summary>
    public static async Task DeclareAllAsync(IChannel channel, CancellationToken cancellationToken = default)
    {
        await channel.ExchangeDeclareAsync(
            exchange: OrdersExchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: cancellationToken);

        await channel.ExchangeDeclareAsync(
            exchange: DeadLetterExchange,
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: cancellationToken);

        await DeclareQueueWithDlqAsync(
            channel,
            queueName: OrderProcessingQueue,
            dlqName: OrderProcessingDlq,
            routingKey: OrderCreatedRoutingKey,
            dlqRoutingKey: OrderProcessingDlqRoutingKey,
            cancellationToken: cancellationToken);

        await DeclareQueueWithDlqAsync(
            channel,
            queueName: NotificationOrderStatusQueue,
            dlqName: NotificationOrderStatusDlq,
            routingKey: OrderStatusChangedRoutingKey,
            dlqRoutingKey: NotificationDlqRoutingKey,
            cancellationToken: cancellationToken);
    }

    private static async Task DeclareQueueWithDlqAsync(
        IChannel channel,
        string queueName,
        string dlqName,
        string routingKey,
        string dlqRoutingKey,
        CancellationToken cancellationToken)
    {
        await channel.QueueDeclareAsync(
            queue: dlqName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: cancellationToken);

        await channel.QueueBindAsync(
            queue: dlqName,
            exchange: DeadLetterExchange,
            routingKey: dlqRoutingKey,
            arguments: null,
            cancellationToken: cancellationToken);

        var queueArgs = new Dictionary<string, object?>
        {
            ["x-dead-letter-exchange"] = DeadLetterExchange,
            ["x-dead-letter-routing-key"] = dlqRoutingKey
        };

        await channel.QueueDeclareAsync(
            queue: queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: queueArgs,
            cancellationToken: cancellationToken);

        await channel.QueueBindAsync(
            queue: queueName,
            exchange: OrdersExchange,
            routingKey: routingKey,
            arguments: null,
            cancellationToken: cancellationToken);
    }
}
