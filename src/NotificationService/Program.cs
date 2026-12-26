using NotificationService.Hubs;
using NotificationService.Workers;
using OrderContracts.Messaging;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<RabbitMqOptions>(
    builder.Configuration.GetSection(RabbitMqOptions.SectionName));

builder.Services.AddSingleton<IRabbitMqConnectionManager, RabbitMqConnectionManager>();
builder.Services.AddSignalR();
builder.Services.AddHostedService<OrderStatusConsumerWorker>();

builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
        policy.SetIsOriginAllowed(_ => true)
            .AllowAnyMethod()
            .AllowAnyHeader()
            .AllowCredentials());
});

var app = builder.Build();

app.UseCors();

app.MapGet("/health", () => Results.Ok(new
{
    service = "NotificationService",
    status = "Healthy",
    hub = "/hubs/orders",
    utcTime = DateTimeOffset.UtcNow
}));

app.MapHub<OrderNotificationHub>("/hubs/orders");

await app.RunAsync();
