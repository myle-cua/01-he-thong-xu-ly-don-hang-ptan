using MassTransit;
using Microsoft.AspNetCore.SignalR;
using OrderSystem.Contracts;
using OrderSystem.NotificationService;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSignalR();
builder.Services.AddMassTransit(x =>
{
    x.AddConsumer<OrderStatusChangedConsumer>();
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
app.MapHub<OrderHub>("/hubs/orders");
app.Run();
