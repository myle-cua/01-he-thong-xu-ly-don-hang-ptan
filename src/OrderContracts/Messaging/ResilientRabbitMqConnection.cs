using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace OrderContracts.Messaging;

public interface IRabbitMqConnectionManager : IAsyncDisposable
{
    Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken = default);
    Task PublishJsonAsync<T>(
        string exchange,
        string routingKey,
        T payload,
        string messageId,
        string correlationId,
        CancellationToken cancellationToken = default);
    Task PublishRawJsonAsync(
        string exchange,
        string routingKey,
        string jsonPayload,
        string messageId,
        string correlationId,
        CancellationToken cancellationToken = default);
}

public sealed class RabbitMqConnectionManager : IRabbitMqConnectionManager
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly RabbitMqOptions _options;
    private readonly ILogger<RabbitMqConnectionManager> _logger;
    private readonly SemaphoreSlim _connectionLock = new(1, 1);
    private readonly SemaphoreSlim _publishLock = new(1, 1);

    private IConnection? _connection;
    private IChannel? _publishChannel;
    private bool _topologyDeclaredOnPublishChannel;
    private bool _disposed;

    public RabbitMqConnectionManager(
        IOptions<RabbitMqOptions> options,
        ILogger<RabbitMqConnectionManager> logger)
    {
        _options = options.Value;
        _logger = logger;
    }

    public async Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (_connection is { IsOpen: true })
        {
            return _connection;
        }

        await _connectionLock.WaitAsync(cancellationToken);
        try
        {
            if (_connection is { IsOpen: true })
            {
                return _connection;
            }

            if (_connection is not null)
            {
                await _connection.DisposeAsync();
                _connection = null;
            }

            var factory = new ConnectionFactory
            {
                HostName = _options.HostName,
                Port = _options.Port,
                UserName = _options.UserName,
                Password = _options.Password,
                VirtualHost = _options.VirtualHost,
                AutomaticRecoveryEnabled = true,
                NetworkRecoveryInterval = TimeSpan.FromSeconds(Math.Max(2, _options.RetryDelaySeconds))
            };

            var attempt = 0;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                attempt++;

                try
                {
                    _logger.LogInformation(
                        "Connecting to RabbitMQ at {Host}:{Port} (attempt {Attempt})...",
                        _options.HostName,
                        _options.Port,
                        attempt);

                    var conn = await factory.CreateConnectionAsync(cancellationToken);
                    conn.ConnectionShutdownAsync += (_, ea) =>
                    {
                        _logger.LogWarning("RabbitMQ connection shutdown: {ReplyText}", ea.ReplyText);
                        return Task.CompletedTask;
                    };
                    conn.ConnectionRecoveryErrorAsync += (_, ea) =>
                    {
                        _logger.LogWarning(ea.Exception, "RabbitMQ connection recovery failed.");
                        return Task.CompletedTask;
                    };
                    conn.RecoverySucceededAsync += (_, _) =>
                    {
                        _logger.LogInformation("RabbitMQ connection recovered successfully.");
                        return Task.CompletedTask;
                    };

                    _connection = conn;
                    _logger.LogInformation("Connected to RabbitMQ at {Host}:{Port}.", _options.HostName, _options.Port);
                    return conn;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    var delaySeconds = Math.Min(15, Math.Max(1, _options.RetryDelaySeconds) * Math.Min(attempt, 4));
                    _logger.LogWarning(
                        ex,
                        "Unable to connect to RabbitMQ at {Host}:{Port}. Retrying in {DelaySeconds}s...",
                        _options.HostName,
                        _options.Port,
                        delaySeconds);
                    await Task.Delay(TimeSpan.FromSeconds(delaySeconds), cancellationToken);
                }
            }
        }
        finally
        {
            _connectionLock.Release();
        }
    }

    public Task PublishJsonAsync<T>(
        string exchange,
        string routingKey,
        T payload,
        string messageId,
        string correlationId,
        CancellationToken cancellationToken = default)
    {
        var json = JsonSerializer.Serialize(payload, JsonOptions);
        return PublishRawJsonAsync(exchange, routingKey, json, messageId, correlationId, cancellationToken);
    }

    public async Task PublishRawJsonAsync(
        string exchange,
        string routingKey,
        string jsonPayload,
        string messageId,
        string correlationId,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var maxAttempts = Math.Max(1, _options.MaxPublishAttempts);
        var body = Encoding.UTF8.GetBytes(jsonPayload);

        Exception? lastException = null;

        for (var attempt = 1; attempt <= maxAttempts; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            await _publishLock.WaitAsync(cancellationToken);
            try
            {
                var channel = await EnsurePublishChannelAsync(cancellationToken);

                var properties = new BasicProperties
                {
                    ContentType = "application/json",
                    MessageId = messageId,
                    CorrelationId = correlationId,
                    Persistent = true,
                    Headers = new Dictionary<string, object?>
                    {
                        ["x-correlation-id"] = correlationId
                    }
                };

                await channel.BasicPublishAsync(
                    exchange: exchange,
                    routingKey: routingKey,
                    mandatory: false,
                    basicProperties: properties,
                    body: body,
                    cancellationToken: cancellationToken);

                return;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                lastException = ex;
                _logger.LogWarning(
                    ex,
                    "Publish attempt {Attempt}/{MaxAttempts} failed for routing key {RoutingKey} (CorrelationId={CorrelationId}).",
                    attempt,
                    maxAttempts,
                    routingKey,
                    correlationId);

                await ResetPublishChannelAsync();
            }
            finally
            {
                _publishLock.Release();
            }

            if (attempt < maxAttempts)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(300 * attempt), cancellationToken);
            }
        }

        throw new InvalidOperationException(
            $"Failed to publish message {messageId} to '{exchange}/{routingKey}' after {maxAttempts} attempts.",
            lastException);
    }

    private async Task<IChannel> EnsurePublishChannelAsync(CancellationToken cancellationToken)
    {
        if (_publishChannel is { IsOpen: true } && _topologyDeclaredOnPublishChannel)
        {
            return _publishChannel;
        }

        await ResetPublishChannelAsync();

        var connection = await GetConnectionAsync(cancellationToken);
        var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);
        await RabbitMqTopology.DeclareAllAsync(channel, cancellationToken);

        _publishChannel = channel;
        _topologyDeclaredOnPublishChannel = true;
        return channel;
    }

    private async Task ResetPublishChannelAsync()
    {
        _topologyDeclaredOnPublishChannel = false;
        if (_publishChannel is not null)
        {
            try
            {
                await _publishChannel.DisposeAsync();
            }
            catch
            {
                // Best-effort cleanup of broken channel before recreating.
            }
            _publishChannel = null;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        await ResetPublishChannelAsync();

        if (_connection is not null)
        {
            try
            {
                await _connection.DisposeAsync();
            }
            catch
            {
                // Ignore shutdown disposal errors.
            }
            _connection = null;
        }

        _connectionLock.Dispose();
        _publishLock.Dispose();
    }
}
