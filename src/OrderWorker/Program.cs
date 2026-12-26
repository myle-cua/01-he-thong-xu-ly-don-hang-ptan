using OrderContracts.Messaging;
using OrderData;
using OrderWorker.Options;
using OrderWorker.Services;
using OrderWorker.Workers;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.Configure<RabbitMqOptions>(
    builder.Configuration.GetSection(RabbitMqOptions.SectionName));
builder.Services.Configure<OrderWorkerOptions>(
    builder.Configuration.GetSection(OrderWorkerOptions.SectionName));

builder.Services.AddSingleton<IRabbitMqConnectionManager, RabbitMqConnectionManager>();
builder.Services.AddOrderDatabase(builder.Configuration);
builder.Services.AddOrderOutbox(
    sourceService: OrderProcessor.OutboxSourceService,
    pollIntervalSeconds: builder.Configuration.GetValue("Messaging:OutboxPollSeconds", 2),
    publishTimeoutSeconds: builder.Configuration.GetValue("Worker:PublishTimeoutSeconds", 3));
builder.Services.AddScoped<IOrderProcessor, OrderProcessor>();
builder.Services.AddHostedService<OrderConsumerWorker>();

var host = builder.Build();

await host.Services.InitializeDatabaseWithRetryAsync(
    host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("OrderWorker.Startup"));

await host.RunAsync();
