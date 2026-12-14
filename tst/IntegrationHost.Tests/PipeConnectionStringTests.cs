using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using IntegrationHost.Runtime;
using Microsoft.AspNetCore.Mvc.Testing;
using StackExchange.Redis;

namespace IntegrationHost.Tests;

public sealed class TwoRedisFixture : IAsyncLifetime
{
    public RedisFixture Main { get; } = new();
    public RedisFixture Other { get; } = new();
    public async ValueTask InitializeAsync() { await Main.InitializeAsync(); await Other.InitializeAsync(); }
    public async ValueTask DisposeAsync() { await Main.DisposeAsync(); await Other.DisposeAsync(); }
}

/// <summary><c>Source.ConnectionString</c> on a redis pipe, against two real Redis servers.</summary>
public class PipeConnectionStringTests(TwoRedisFixture redis, ITestOutputHelper output) : IClassFixture<TwoRedisFixture>
{
    private const string Unreachable = "127.0.0.1:1,connectTimeout=500";
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);

    private static WebApplicationFactory<Program> Host(string hostConnection, params (string Key, string Value)[] settings) =>
        new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
        {
            b.UseSetting("Host:RedisConnectionString", hostConnection);
            b.UseSetting("Host:PollIntervalMs", "20");
            foreach (var (k, v) in settings) b.UseSetting(k, v);
        });

    private static (string, string)[] Pipe(int index, string stream, string destinationUrl, string? connection = null) =>
    [
        ($"Pipes:{index}:Name", "pipe" + index),
        ($"Pipes:{index}:Source:Transport", "redis"),
        ($"Pipes:{index}:Source:ConnectionString", connection ?? ""),
        ($"Pipes:{index}:Source:Stream", stream),
        ($"Pipes:{index}:Source:ConsumerGroup", "g"),
        ($"Pipes:{index}:Source:StartFrom", "Beginning"),
        ($"Pipes:{index}:Destination:Transport", "http"),
        ($"Pipes:{index}:Destination:Url", destinationUrl),
    ];

    private static async Task<IDatabase> Db(RedisFixture server) =>
        (await ConnectionMultiplexer.ConnectAsync(server.ConnectionString)).GetDatabase();

    private static string Unique() => "s-" + Guid.NewGuid().ToString("N")[..8];

    [Fact]
    public async Task Each_pipe_reads_and_keeps_its_consumer_group_on_its_own_redis()
    {
        string hostStream = Unique(), ownStream = Unique();
        await using var receiver = await Receiver.StartAsync();
        var main = await Db(redis.Main);
        var other = await Db(redis.Other);
        await main.StreamAddAsync(hostStream, [new("data", """{"from":"main"}""")]);
        await other.StreamAddAsync(ownStream, [new("data", """{"from":"other"}""")]);

        await using var host = Host(redis.Main.ConnectionString,
            [.. Pipe(0, hostStream, receiver.BaseUrl + "/hook"), .. Pipe(1, ownStream, receiver.BaseUrl + "/hook", redis.Other.ConnectionString)]);
        using var client = host.CreateClient();

        Assert.True(await Receiver.WaitFor(() => receiver.Calls.Count >= 2, Timeout));
        Assert.Equal(["""{"from":"main"}""", """{"from":"other"}"""], receiver.Calls.Select(c => c.Body).Order());

        Assert.True(await Receiver.WaitFor(() => Acked(main, hostStream) && Acked(other, ownStream), Timeout));
        Assert.False(await main.KeyExistsAsync(ownStream));
        Assert.False(await other.KeyExistsAsync(hostStream));
    }

    [Fact]
    public async Task A_redis_destination_writes_to_the_host_redis_even_when_the_source_has_its_own()
    {
        string source = Unique(), target = Unique();
        var main = await Db(redis.Main);
        var other = await Db(redis.Other);
        var id = await other.StreamAddAsync(source, [new("data", "{}")]);

        await using var host = Host(redis.Main.ConnectionString,
            [.. Pipe(0, source, "", redis.Other.ConnectionString), ("Pipes:0:Destination:Transport", "redis"), ("Pipes:0:Destination:Stream", target)]);
        using var client = host.CreateClient();

        Assert.True(await Receiver.WaitFor(() => main.StreamLength(target) == 1, Timeout));
        Assert.Equal(id.ToString(), (await main.StreamRangeAsync(target)).Single()["source-id"].ToString());
        Assert.False(await other.KeyExistsAsync(target));
    }

    [Fact]
    public async Task A_pipe_with_its_own_redis_runs_with_no_host_connection_string()
    {
        var stream = Unique();
        await using var receiver = await Receiver.StartAsync();
        await (await Db(redis.Other)).StreamAddAsync(stream, [new("data", "{}")]);

        await using var host = Host("", Pipe(0, stream, receiver.BaseUrl + "/hook", redis.Other.ConnectionString));
        using var client = host.CreateClient();

        Assert.True(await Receiver.WaitFor(() => receiver.Calls.Count >= 1, Timeout));
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/health")).StatusCode);
    }

    [Fact]
    public async Task An_unreachable_pipe_redis_faults_that_pipe_and_not_the_others()
    {
        var stream = Unique();
        await using var receiver = await Receiver.StartAsync();
        await (await Db(redis.Main)).StreamAddAsync(stream, [new("data", "{}")]);

        await using var host = Host(redis.Main.ConnectionString,
            [.. Pipe(0, Unique(), receiver.BaseUrl + "/hook", Unreachable), .. Pipe(1, stream, receiver.BaseUrl + "/hook")]);
        using var client = host.CreateClient();

        Assert.True(await Receiver.WaitFor(() => receiver.Calls.Count >= 1, Timeout));
        var health = await client.GetAsync("/health");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, health.StatusCode);
        var body = await health.Content.ReadAsStringAsync();
        Assert.Contains("pipe0 is", body);
        Assert.DoesNotContain("pipe1 is", body);
    }

    [Fact]
    public async Task Unreachable_redises_do_not_delay_startup_or_a_healthy_pipe()
    {
        var stream = Unique();
        await using var receiver = await Receiver.StartAsync();
        await (await Db(redis.Main)).StreamAddAsync(stream, [new("data", "{}")]);
        using var silent = new TcpListener(IPAddress.Loopback, 0); // accepts connections, never answers
        silent.Start();

        // Dead pipes first, at the default connectTimeout (5 s): one refuses connections, one hangs.
        await using var host = Host(redis.Main.ConnectionString,
            [.. Pipe(0, Unique(), receiver.BaseUrl + "/hook", "127.0.0.1:1"),
             .. Pipe(1, Unique(), receiver.BaseUrl + "/hook", $"127.0.0.1:{((IPEndPoint)silent.LocalEndpoint).Port}"),
             .. Pipe(2, stream, receiver.BaseUrl + "/hook")]);
        var clock = Stopwatch.StartNew();
        using var client = host.CreateClient(); // returns once the host has started
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/health/live")).StatusCode);
        var live = clock.Elapsed;
        Assert.True(await Receiver.WaitFor(() => !receiver.Calls.IsEmpty, Timeout));
        var delivered = clock.Elapsed;

        output.WriteLine($"live after {live.TotalMilliseconds:0} ms, delivered after {delivered.TotalMilliseconds:0} ms");
        // Normally well under 2 s; the limit only has to stay below a single 5 s connectTimeout.
        Assert.True(delivered < TimeSpan.FromSeconds(4), $"live after {live}, delivered after {delivered}");
    }

    [Fact]
    public async Task A_redis_that_is_down_at_startup_is_used_once_it_comes_up()
    {
        var stream = Unique();
        await using var receiver = await Receiver.StartAsync();
        int port;
        using (var free = new TcpListener(IPAddress.Loopback, 0)) { free.Start(); port = ((IPEndPoint)free.LocalEndpoint).Port; }

        await using var host = Host("", Pipe(0, stream, receiver.BaseUrl + "/hook", $"127.0.0.1:{port},connectTimeout=500"));
        using var client = host.CreateClient();
        Assert.True(await Receiver.WaitFor(() => client.GetAsync("/health").Result.Content.ReadAsStringAsync().Result.Contains("Faulted"), Timeout));

        await using var late = new RedisFixture(port);
        await late.InitializeAsync();
        await (await Db(late)).StreamAddAsync(stream, [new("data", "{}")]);

        Assert.True(await Receiver.WaitFor(() => !receiver.Calls.IsEmpty, TimeSpan.FromSeconds(60)));
    }

    [Fact]
    public async Task Pipes_with_the_same_connection_string_share_one_connection_which_closes_with_the_host()
    {
        var connections = new RedisConnections(new() { RedisConnectionString = redis.Main.ConnectionString });
        var viaHost = await connections.ForSourceAsync(new());
        Assert.Same(viaHost, await connections.ForDestinationAsync());
        Assert.Same(viaHost, await connections.ForSourceAsync(new() { ConnectionString = redis.Main.ConnectionString }));
        var other = connections.ForSourceAsync(new() { ConnectionString = redis.Other.ConnectionString }); // may still be opening

        connections.Dispose();

        Assert.NotSame(viaHost, await other);
        Assert.False(viaHost.IsConnected);
        Assert.True(await Receiver.WaitFor(() => !other.Result.IsConnected, Timeout));
    }

    [Theory]
    [InlineData("Host:RedisConnectionString")]
    [InlineData("Pipes:0:Source:ConnectionString")]
    public void A_malformed_connection_string_stops_the_host(string setting)
    {
        using var host = Host("127.0.0.1:1", [.. Pipe(0, "s", "http://127.0.0.1:1/"), (setting, "127.0.0.1:1,nosuchoption=1")]);
        Assert.Contains(setting.Split(':')[^1], Assert.Throws<Pipes.PipeConfigException>(() => host.CreateClient()).Message);
    }

    private static bool Acked(IDatabase db, string stream) =>
        db.StreamGroupInfo(stream) is [{ Name: "g", PendingMessageCount: 0 } group] && group.LastDeliveredId != "0-0";
}
