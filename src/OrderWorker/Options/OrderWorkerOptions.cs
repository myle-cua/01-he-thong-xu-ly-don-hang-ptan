namespace OrderWorker.Options;

public sealed class OrderWorkerOptions
{
    public const string SectionName = "Worker";

    public int PrefetchCount { get; set; } = 1;
    public int ProcessingDelayMs { get; set; } = 2500;
    public int MaxItemQuantity { get; set; } = 100;
    public double RandomFailureRate { get; set; } = 0.0;
    public int PublishTimeoutSeconds { get; set; } = 3;
}
