using Microsoft.AspNetCore.SignalR;

namespace NotificationService.Hubs;

public sealed class OrderNotificationHub : Hub
{
    private readonly ILogger<OrderNotificationHub> _logger;

    public OrderNotificationHub(ILogger<OrderNotificationHub> logger)
    {
        _logger = logger;
    }

    public override Task OnConnectedAsync()
    {
        _logger.LogInformation("SignalR client connected: {ConnectionId}", Context.ConnectionId);
        return base.OnConnectedAsync();
    }

    public override Task OnDisconnectedAsync(Exception? exception)
    {
        _logger.LogInformation(
            exception,
            "SignalR client disconnected: {ConnectionId}",
            Context.ConnectionId);
        return base.OnDisconnectedAsync(exception);
    }

    public async Task SubscribeOrder(string orderId)
    {
        if (string.IsNullOrWhiteSpace(orderId))
        {
            return;
        }

        var groupName = GetOrderGroupName(orderId);
        await Groups.AddToGroupAsync(Context.ConnectionId, groupName);
        _logger.LogDebug("Client {ConnectionId} subscribed to {GroupName}.", Context.ConnectionId, groupName);
    }

    public async Task UnsubscribeOrder(string orderId)
    {
        if (string.IsNullOrWhiteSpace(orderId))
        {
            return;
        }

        var groupName = GetOrderGroupName(orderId);
        await Groups.RemoveFromGroupAsync(Context.ConnectionId, groupName);
        _logger.LogDebug("Client {ConnectionId} unsubscribed from {GroupName}.", Context.ConnectionId, groupName);
    }

    public static string GetOrderGroupName(string orderId) => $"order:{orderId.Trim()}";
}
