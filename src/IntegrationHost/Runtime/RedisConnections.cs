using System.Collections.Concurrent;
using IntegrationHost.Pipes;
using StackExchange.Redis;

namespace IntegrationHost.Runtime;

/// <summary>
/// One Redis connection per distinct connection string: pipes on the same Redis share it, and an outage of one Redis
/// does not affect pipes on another. Opened on first use, closed with the host.
/// </summary>
public sealed class RedisConnections(IntegrationHostOptions host) : IDisposable
{
    private readonly ConcurrentDictionary<string, Lazy<IConnectionMultiplexer>> connections = new(StringComparer.Ordinal);

    /// <summary>The pipe's own <c>Source.ConnectionString</c>, else <c>Host:RedisConnectionString</c>.</summary>
    public IConnectionMultiplexer ForSource(SourceConfig source) =>
        Get(string.IsNullOrWhiteSpace(source.ConnectionString) ? host.RedisConnectionString : source.ConnectionString);

    /// <summary>Redis destinations always use <c>Host:RedisConnectionString</c>.</summary>
    public IConnectionMultiplexer ForDestination() => Get(host.RedisConnectionString);

    private IConnectionMultiplexer Get(string connectionString) =>
        connections.GetOrAdd(connectionString, cs => new Lazy<IConnectionMultiplexer>(() => Connect(cs))).Value;

    private static ConnectionMultiplexer Connect(string connectionString)
    {
        var options = ConfigurationOptions.Parse(connectionString);
        options.AbortOnConnectFail = false; // an unreachable broker is a health failure, not a crash
        return ConnectionMultiplexer.Connect(options);
    }

    public void Dispose()
    {
        foreach (var connection in connections.Values)
            if (connection.IsValueCreated) connection.Value.Dispose();
    }
}
