using OrderApi.Endpoints;
using OrderApi.Middleware;
using OrderContracts.Messaging;
using OrderData;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<RabbitMqOptions>(
    builder.Configuration.GetSection(RabbitMqOptions.SectionName));

builder.Services.AddSingleton<IRabbitMqConnectionManager, RabbitMqConnectionManager>();
builder.Services.AddOrderDatabase(builder.Configuration);
builder.Services.AddOrderOutbox(
    sourceService: OrderEndpoints.OutboxSourceService,
    pollIntervalSeconds: builder.Configuration.GetValue("Messaging:OutboxPollSeconds", 2),
    publishTimeoutSeconds: builder.Configuration.GetValue("Messaging:PublishTimeoutSeconds", 3));

var app = builder.Build();

await app.Services.InitializeDatabaseWithRetryAsync(
    app.Services.GetRequiredService<ILoggerFactory>().CreateLogger("OrderApi.Startup"));

app.UseMiddleware<CorrelationIdMiddleware>();
app.MapOrderEndpoints();

await app.RunAsync();
