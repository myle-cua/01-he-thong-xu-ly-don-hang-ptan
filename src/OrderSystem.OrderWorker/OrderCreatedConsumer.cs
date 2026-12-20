using MassTransit;
using Microsoft.EntityFrameworkCore;
using OrderSystem.Contracts;
using OrderSystem.OrderWorker.Data;

namespace OrderSystem.OrderWorker;

public class OrderCreatedConsumer(WorkerDbContext db, ILogger<OrderCreatedConsumer> logger)
    : IConsumer<OrderCreatedEvent>
{
    public async Task Consume(ConsumeContext<OrderCreatedEvent> context)
    {
        var msg = context.Message;
        var order = await db.Orders.FirstOrDefaultAsync(o => o.Id == msg.OrderId, context.CancellationToken);
        if (order is null)
        {
            logger.LogWarning("Order {OrderId} not found.", msg.OrderId);
            return;
        }

        // Idempotency guard: skip if already in terminal state
        if (order.Status is OrderStatus.Completed or OrderStatus.Failed)
        {
            logger.LogInformation("Order {OrderId} already in terminal status {Status}, skipping.", order.Id, order.Status);
            return;
        }

        var prev = order.Status;
        order.Status = OrderStatus.Processing;
        order.UpdatedAt = DateTimeOffset.UtcNow;
        await context.Publish(new OrderStatusChangedEvent(order.Id, order.CustomerId, prev, OrderStatus.Processing, "Started processing", order.UpdatedAt));
        await db.SaveChangesAsync(context.CancellationToken);

        // Simulate async inventory/payment check
        await Task.Delay(1500, context.CancellationToken);

        var succeed = order.TotalAmount <= 50000m;
        var nextStatus = succeed ? OrderStatus.Completed : OrderStatus.Failed;
        var reason = succeed ? "Payment and inventory confirmed" : "Exceeded automated risk threshold";

        order.Status = nextStatus;
        order.UpdatedAt = DateTimeOffset.UtcNow;
        await context.Publish(new OrderStatusChangedEvent(order.Id, order.CustomerId, OrderStatus.Processing, nextStatus, reason, order.UpdatedAt));
        await db.SaveChangesAsync(context.CancellationToken);
    }
}
