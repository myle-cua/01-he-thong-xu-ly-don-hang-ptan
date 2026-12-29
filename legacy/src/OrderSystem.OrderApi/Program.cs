using MassTransit;
using Microsoft.EntityFrameworkCore;
using OrderSystem.Contracts;
using OrderSystem.OrderApi.Data;

var builder = WebApplication.CreateBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("Postgres")
    ?? "Host=localhost;Port=5432;Database=order_db;Username=order_user;Password=order_password";

builder.Services.AddDbContext<OrderDbContext>(opt => opt.UseNpgsql(connectionString));

builder.Services.AddMassTransit(x =>
{
    x.AddEntityFrameworkOutbox<OrderDbContext>(o =>
    {
        o.UsePostgres();
        o.UseBusOutbox();
    });

    x.UsingRabbitMq((context, cfg) =>
    {
        cfg.Host("localhost", "/", h =>
        {
            h.Username("guest");
            h.Password("guest");
        });
        cfg.ConfigureEndpoints(context);
    });
});

var app = builder.Build();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
    await db.Database.EnsureCreatedAsync();
}

app.MapPost("/orders", async (CreateOrderRequest req, OrderDbContext db, IPublishEndpoint publishEndpoint, CancellationToken ct) =>
{
    if (req.Items.Count == 0)
        return Results.BadRequest(new { error = "Order must contain at least one item." });

    var now = DateTimeOffset.UtcNow;
    var order = new OrderEntity
    {
        Id = Guid.NewGuid(),
        CustomerId = req.CustomerId,
        CustomerName = req.CustomerName,
        Status = OrderStatus.Pending,
        TotalAmount = req.Items.Sum(i => i.Quantity * i.UnitPrice),
        CreatedAt = now,
        UpdatedAt = now,
        Items = req.Items.Select(i => new OrderItemEntity
        {
            Id = Guid.NewGuid(),
            ProductId = i.ProductId,
            ProductName = i.ProductName,
            Quantity = i.Quantity,
            UnitPrice = i.UnitPrice
        }).ToList()
    };

    db.Orders.Add(order);
    await publishEndpoint.Publish(new OrderCreatedEvent(order.Id, order.CustomerId, order.CreatedAt), ct);
    await db.SaveChangesAsync(ct);

    var response = order.ToResponse();
    return Results.Accepted($"/orders/{order.Id}", response);
});

app.MapGet("/orders", async (OrderDbContext db, CancellationToken ct) =>
{
    var orders = await db.Orders
        .Include(o => o.Items)
        .OrderByDescending(o => o.CreatedAt)
        .ToListAsync(ct);
    return Results.Ok(orders.Select(o => o.ToResponse()));
});

app.MapGet("/orders/{id:guid}", async (Guid id, OrderDbContext db, CancellationToken ct) =>
{
    var order = await db.Orders.Include(o => o.Items).FirstOrDefaultAsync(o => o.Id == id, ct);
    return order is null ? Results.NotFound() : Results.Ok(order.ToResponse());
});

app.Run();
