using Microsoft.AspNetCore.SignalR;

namespace OrderSystem.NotificationService;

public class OrderHub : Hub
{
    public Task JoinCustomerGroup(string customerId) =>
        Groups.AddToGroupAsync(Context.ConnectionId, $"customer-{customerId}");
}

public class OrderStatusChangedConsumer(IHubContext<OrderHub> hubContext, ILogger<OrderStatusChangedConsumer> logger)
    : IConsumer<OrderStatusChangedEvent>
{
    public async Task Consume(ConsumeContext<OrderStatusChangedEvent> context)
    {
        var evt = context.Message;
        logger.LogInformation("Pushing SignalR event for Order {OrderId}: {Prev} -> {New}",
            evt.OrderId, evt.PreviousStatus, evt.NewStatus);

        await hubContext.Clients
            .Group($"customer-{evt.CustomerId}")
            .SendAsync("OrderStatusUpdated", evt, context.CancellationToken);
    }
}
