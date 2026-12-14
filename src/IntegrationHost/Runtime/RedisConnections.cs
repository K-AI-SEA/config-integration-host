using System.Collections.Concurrent;
using IntegrationHost.Pipes;
using StackExchange.Redis;

namespace IntegrationHost.Runtime;

/// <summary>
/// One Redis connection per distinct connection string: pipes on the same Redis share it, and an outage of one Redis
/// does not affect pipes on another. Connecting starts on first use and is awaited only by the pipes that need it, so an
/// unreachable Redis never delays host startup. Closed with the host.
/// </summary>
public sealed class RedisConnections(IntegrationHostOptions host) : IDisposable
{
    private readonly ConcurrentDictionary<string, Lazy<Task<IConnectionMultiplexer>>> connections = new(StringComparer.Ordinal);

    /// <summary>The pipe's own <c>Source.ConnectionString</c>, else <c>Host:RedisConnectionString</c>.</summary>
    public Task<IConnectionMultiplexer> ForSourceAsync(SourceConfig source) =>
        GetAsync(string.IsNullOrWhiteSpace(source.ConnectionString) ? host.RedisConnectionString : source.ConnectionString);

    /// <summary>Redis destinations always use <c>Host:RedisConnectionString</c>.</summary>
    public Task<IConnectionMultiplexer> ForDestinationAsync() => GetAsync(host.RedisConnectionString);

    private async Task<IConnectionMultiplexer> GetAsync(string connectionString)
    {
        var connection = connections.GetOrAdd(connectionString, cs => new(() => ConnectAsync(cs)));
        try { return await connection.Value; }
        catch
        {
            connections.TryRemove(KeyValuePair.Create(connectionString, connection)); // let the next attempt connect afresh
            throw;
        }
    }

    private static async Task<IConnectionMultiplexer> ConnectAsync(string connectionString)
    {
        var options = ConfigurationOptions.Parse(connectionString);
        options.AbortOnConnectFail = false; // an unreachable broker is a health failure; the connection keeps retrying
        return await ConnectionMultiplexer.ConnectAsync(options);
    }

    public void Dispose()
    {
        // A connection still being opened is closed when it completes, so shutdown does not wait for a dead Redis.
        foreach (var connection in connections.Values)
            if (connection.IsValueCreated)
                connection.Value.ContinueWith(t => t.Result.Dispose(), CancellationToken.None,
                    TaskContinuationOptions.OnlyOnRanToCompletion | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
    }
}
