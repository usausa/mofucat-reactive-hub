namespace Mofucat.ReactiveHub;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http.Connections.Client;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

// In-process SignalR server. The port is kept across StopAsync() / StartAsync()
public sealed class HubServer : IAsyncDisposable
{
    private WebApplication? app;

    private volatile bool stopping;

    public int Port { get; private set; }

    public Uri Url => new($"http://127.0.0.1:{Port}/hub");

    public ConnectionTracker Tracker { get; } = new();

    public static async Task<HubServer> CreateAsync()
    {
        var server = new HubServer();
        await server.StartAsync();
        return server;
    }

    public async Task StartAsync()
    {
        var builder = WebApplication.CreateSlimBuilder([]);
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls($"http://127.0.0.1:{Port}");
        builder.Services.AddSingleton(Tracker);
        builder.Services.AddSignalR(options =>
        {
            options.KeepAliveInterval = TimeSpan.FromSeconds(1);
        });

        app = builder.Build();
        app.MapHub<TestHub>("/hub");
        await app.StartAsync();

        Port = new Uri(app.Urls.First()).Port;
        stopping = false;
    }

    public async Task StopAsync()
    {
        if (app is null)
        {
            return;
        }

        stopping = true;
        await app.StopAsync();
        await app.DisposeAsync();
        app = null;
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
    }

    public void Configure(HttpConnectionOptions options)
    {
        options.HttpMessageHandlerFactory = handler => new StopHandler(this, handler);
    }

    // Waits until the server has seen the number of connection events
    public async Task<IReadOnlyList<string>> WaitForEventsAsync(int count)
    {
        var endTime = DateTime.UtcNow + TestSettings.Timeout;
        while (DateTime.UtcNow < endTime)
        {
            var events = Tracker.Events;
            if (events.Count >= count)
            {
                return events;
            }

            await Task.Delay(10);
        }

        throw new TimeoutException($"Events not reached. count=[{count}]");
    }

    private sealed class StopHandler : DelegatingHandler
    {
        private readonly HubServer server;

        public StopHandler(HubServer server, HttpMessageHandler handler)
            : base(handler)
        {
            this.server = server;
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            server.stopping ? throw new HttpRequestException("The server is stopped.") : base.SendAsync(request, cancellationToken);
    }
}

// Records connected / disconnected events on the server side
public sealed class ConnectionTracker
{
    private readonly Lock sync = new();

    private readonly List<string> events = [];

    public int RejectCount { get; set; }

    // Aborts the latest connection
    public Action Abort { get; set; } = static () => { };

    public IReadOnlyList<string> Events
    {
        get
        {
            lock (sync)
            {
                return [.. events];
            }
        }
    }

    public void Add(string value)
    {
        lock (sync)
        {
            events.Add(value);
        }
    }
}

// Hub methods must be instance methods
#pragma warning disable CA1822
public sealed class TestHub : Hub
{
    private readonly ConnectionTracker tracker;

    public TestHub(ConnectionTracker tracker)
    {
        this.tracker = tracker;
    }

    public override Task OnConnectedAsync()
    {
        tracker.Abort = Context.Abort;
        tracker.Add($"connected:{Context.ConnectionId}");
        if (tracker.RejectCount > 0)
        {
            tracker.RejectCount--;
            throw new HubException("rejected");
        }

        return base.OnConnectedAsync();
    }

    public override Task OnDisconnectedAsync(Exception? exception)
    {
        tracker.Add($"disconnected:{Context.ConnectionId}");
        return base.OnDisconnectedAsync(exception);
    }

    public string Echo(string text) => text;

    public int Add(int a, int b) => a + b;

    public string Header(string name) => Context.GetHttpContext()?.Request.Headers[name].ToString() ?? string.Empty;

    public Task Broadcast(string text) => Clients.All.SendAsync("Message", text);

    public Task Ping() => Clients.Caller.SendAsync("Message", "pong");

    // Does not return until the connection is closed
    public Task Hang()
    {
        tracker.Add("hang");
        return Task.Delay(Timeout.Infinite, Context.ConnectionAborted);
    }

    public void Fail() => throw new HubException("failed");

    // Closes the connection without allowing reconnect (the client sees Closed)
    public void Abort() => Context.Abort();
}
#pragma warning restore CA1822
