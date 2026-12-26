using System.Data;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace OrderData;

public static class DatabaseExtensions
{
    private const long SchemaInitAdvisoryLockId = 202601;

    public static IServiceCollection AddOrderDatabase(this IServiceCollection services, IConfiguration configuration)
    {
        var connectionString = configuration.GetConnectionString("DefaultConnection");
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            throw new InvalidOperationException(
                "Connection string 'DefaultConnection' is missing. Configure ConnectionStrings__DefaultConnection.");
        }

        services.AddDbContext<OrderDbContext>(options =>
            options.UseNpgsql(connectionString, npgsql =>
                npgsql.EnableRetryOnFailure(
                    maxRetryCount: 3,
                    maxRetryDelay: TimeSpan.FromSeconds(5),
                    errorCodesToAdd: null)));

        return services;
    }

    /// <summary>
    /// Initializes the database schema safely across concurrent services using retries and a PostgreSQL advisory lock.
    /// </summary>
    public static async Task InitializeDatabaseWithRetryAsync(
        this IServiceProvider serviceProvider,
        ILogger logger,
        CancellationToken cancellationToken = default)
    {
        var attempt = 0;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            attempt++;

            try
            {
                using var scope = serviceProvider.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();

                if (db.Database.IsNpgsql())
                {
                    var connection = db.Database.GetDbConnection();
                    if (connection.State != ConnectionState.Open)
                    {
                        await connection.OpenAsync(cancellationToken);
                    }

                    await using var lockCmd = connection.CreateCommand();
                    lockCmd.CommandText = $"SELECT pg_advisory_lock({SchemaInitAdvisoryLockId});";
                    await lockCmd.ExecuteNonQueryAsync(cancellationToken);

                    try
                    {
                        await db.Database.EnsureCreatedAsync(cancellationToken);
                    }
                    finally
                    {
                        await using var unlockCmd = connection.CreateCommand();
                        unlockCmd.CommandText = $"SELECT pg_advisory_unlock({SchemaInitAdvisoryLockId});";
                        await unlockCmd.ExecuteNonQueryAsync(CancellationToken.None);
                    }
                }
                else
                {
                    await db.Database.EnsureCreatedAsync(cancellationToken);
                }

                logger.LogInformation("Order database initialized successfully.");
                return;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                var delaySeconds = Math.Min(15, 2 * Math.Min(attempt, 5));
                logger.LogWarning(
                    ex,
                    "Database initialization attempt {Attempt} failed. Retrying in {DelaySeconds}s...",
                    attempt,
                    delaySeconds);
                await Task.Delay(TimeSpan.FromSeconds(delaySeconds), cancellationToken);
            }
        }
    }
}
