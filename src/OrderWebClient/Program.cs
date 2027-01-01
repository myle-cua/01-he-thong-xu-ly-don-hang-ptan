var builder = WebApplication.CreateBuilder(args);

var orderApiBaseUrl = builder.Configuration["OrderApi:BaseUrl"];
if (string.IsNullOrWhiteSpace(orderApiBaseUrl))
{
    throw new InvalidOperationException("Configuration 'OrderApi:BaseUrl' is required.");
}

var publicHubUrl = builder.Configuration["PublicConfig:NotificationHubUrl"] ?? "http://localhost:5002/hubs/orders";

builder.Services.AddHttpClient("OrderApi", client =>
{
    client.BaseAddress = new Uri(orderApiBaseUrl.TrimEnd('/'));
    client.Timeout = TimeSpan.FromSeconds(10);
});

var app = builder.Build();

app.UseDefaultFiles();
app.UseStaticFiles();

app.MapGet("/health", async (IHttpClientFactory httpClientFactory, CancellationToken ct) =>
{
    var apiReachable = false;
    try
    {
        var client = httpClientFactory.CreateClient("OrderApi");
        using var resp = await client.GetAsync("/health", ct);
        apiReachable = resp.IsSuccessStatusCode;
    }
    catch
    {
        apiReachable = false;
    }

    return Results.Ok(new
    {
        service = "OrderWebClient",
        status = "Healthy",
        orderApiReachable = apiReachable,
        utcTime = DateTimeOffset.UtcNow
    });
});

app.MapGet("/api/config", () => Results.Ok(new
{
    notificationHubUrl = publicHubUrl
}));

app.MapGet("/api/orders", (HttpContext ctx, IHttpClientFactory f, CancellationToken ct) =>
    ForwardToOrderApiAsync(ctx, f, $"/orders{ctx.Request.QueryString}", ct));

app.MapPost("/api/orders", (HttpContext ctx, IHttpClientFactory f, CancellationToken ct) =>
    ForwardToOrderApiAsync(ctx, f, "/orders", ct));

app.MapGet("/api/orders/stats", (HttpContext ctx, IHttpClientFactory f, CancellationToken ct) =>
    ForwardToOrderApiAsync(ctx, f, "/orders/stats", ct));

app.MapGet("/api/orders/{id}", (string id, HttpContext ctx, IHttpClientFactory f, CancellationToken ct) =>
    ForwardToOrderApiAsync(ctx, f, $"/orders/{Uri.EscapeDataString(id)}", ct));

app.MapPost("/api/orders/{id}/retry", (string id, HttpContext ctx, IHttpClientFactory f, CancellationToken ct) =>
    ForwardToOrderApiAsync(ctx, f, $"/orders/{Uri.EscapeDataString(id)}/retry", ct));

await app.RunAsync();

static async Task<IResult> ForwardToOrderApiAsync(
    HttpContext context,
    IHttpClientFactory httpClientFactory,
    string targetRelativeUrl,
    CancellationToken cancellationToken)
{
    var client = httpClientFactory.CreateClient("OrderApi");
    using var outgoing = new HttpRequestMessage(new HttpMethod(context.Request.Method), targetRelativeUrl);

    if (context.Request.Headers.TryGetValue("X-Correlation-Id", out var corrValues)
        && !string.IsNullOrWhiteSpace(corrValues.FirstOrDefault()))
    {
        outgoing.Headers.TryAddWithoutValidation("X-Correlation-Id", corrValues.First()!);
    }

    if (HttpMethods.IsPost(context.Request.Method) || HttpMethods.IsPut(context.Request.Method))
    {
        using var reader = new StreamReader(context.Request.Body);
        var rawBody = await reader.ReadToEndAsync(cancellationToken);
        var mediaType = string.IsNullOrWhiteSpace(context.Request.ContentType)
            ? "application/json"
            : context.Request.ContentType.Split(';')[0].Trim();
        outgoing.Content = new StringContent(rawBody, System.Text.Encoding.UTF8, mediaType);
    }

    try
    {
        using var response = await client.SendAsync(outgoing, cancellationToken);
        var body = await response.Content.ReadAsStringAsync(cancellationToken);
        var contentType = response.Content.Headers.ContentType?.ToString() ?? "application/json; charset=utf-8";
        return Results.Content(body, contentType, statusCode: (int)response.StatusCode);
    }
    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
    {
        throw;
    }
    catch (Exception ex)
    {
        return Results.Json(
            new { error = "OrderApi is temporarily unreachable.", detail = ex.Message },
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }
}
