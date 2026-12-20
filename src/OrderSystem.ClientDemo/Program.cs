using System.Net.Http.Json;
using Microsoft.AspNetCore.SignalR.Client;
using OrderSystem.Contracts;

const string apiBase = "http://localhost:5001";
const string hubUrl = "http://localhost:5003/hubs/orders";
const string customerId = "CUST-001";

var hub = new HubConnectionBuilder()
    .WithUrl(hubUrl)
    .WithAutomaticReconnect()
    .Build();

hub.On<OrderStatusChangedEvent>("OrderStatusUpdated", evt =>
{
    Console.WriteLine($"[SignalR] Order {evt.OrderId}: {evt.PreviousStatus} -> {evt.NewStatus} ({evt.Reason})");
});

await hub.StartAsync();
await hub.InvokeAsync("JoinCustomerGroup", customerId);
Console.WriteLine($"Connected to SignalR Hub for {customerId}.");

using var http = new HttpClient { BaseAddress = new Uri(apiBase) };
var request = new CreateOrderRequest(
    customerId,
    "Nguyen Van A",
    [new OrderItemDto("SKU-01", "Mechanical Keyboard", 1, 120.00m)]
);

var resp = await http.PostAsJsonAsync("/orders", request);
var created = await resp.Content.ReadFromJsonAsync<OrderResponse>();
Console.WriteLine($"Created Order {created?.OrderId} with status {created?.Status}");
Console.WriteLine("Press Enter to exit...");
Console.ReadLine();
