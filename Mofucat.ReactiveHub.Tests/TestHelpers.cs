namespace Mofucat.ReactiveHub;

using System.Net;
using System.Reactive.Concurrency;
using System.Text.Json.Serialization;
using System.Threading.Channels;

using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Http.Connections.Client;
using Microsoft.Extensions.Logging;
using Microsoft.Reactive.Testing;

public static class TestSettings
{
    public static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
}

// Records notifications and lets the test await them one by one
public sealed class Recorder<T> : IObserver<T>, IDisposable
{
    private readonly Channel<T> channel = Channel.CreateUnbounded<T>();

    private readonly TaskCompletionSource completed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Task Completed => completed.Task.WaitAsync(TestSettings.Timeout);

    public void Dispose()
    {
        channel.Writer.TryComplete();
    }

    public void OnNext(T value) => channel.Writer.TryWrite(value);

    public void OnError(Exception error)
    {
        completed.TrySetException(error);
        channel.Writer.TryComplete(error);
    }

    public void OnCompleted()
    {
        completed.TrySetResult();
        channel.Writer.TryComplete();
    }

    public async Task<T> NextAsync()
    {
        using var cts = new CancellationTokenSource(TestSettings.Timeout);
        return await channel.Reader.ReadAsync(cts.Token);
    }

    // Returns default if nothing arrives within the wait
    public async Task<T?> NextOrDefaultAsync(TimeSpan wait)
    {
        using var cts = new CancellationTokenSource(wait);
        try
        {
            return await channel.Reader.ReadAsync(cts.Token);
        }
        catch (OperationCanceledException)
        {
            return default;
        }
    }
}

public static class RecorderExtensions
{
    // Skips until the status of the kind arrives
    public static async Task<HubStatus> WaitForAsync(this Recorder<HubStatus> recorder, HubStatusKind kind)
    {
        while (true)
        {
            var status = await recorder.NextAsync();
            if (status.Kind == kind)
            {
                return status;
            }
        }
    }
}

// TestScheduler that signals when something is scheduled (the test advances the clock only after that)
public sealed class SignalingTestScheduler : TestScheduler, IDisposable
{
    private readonly SemaphoreSlim scheduled = new(0);

    public void Dispose()
    {
        scheduled.Dispose();
    }

    // ReSharper disable once NullnessAnnotationConflictWithJetBrainsAnnotations
    public override IDisposable ScheduleAbsolute<TState>(TState state, long dueTime, Func<IScheduler, TState, IDisposable> action)
    {
        var disposable = base.ScheduleAbsolute(state, dueTime, action);
        scheduled.Release();
        return disposable;
    }

    public async Task WaitScheduledAsync(CancellationToken cancellationToken)
    {
        if (!await scheduled.WaitAsync(TestSettings.Timeout, cancellationToken))
        {
            throw new TimeoutException("Nothing scheduled.");
        }
    }
}

public sealed class FailingStopConnectionFactory : IConnectionFactory, IDisposable
{
    public bool Disposed { get; private set; }

    public void Dispose()
    {
        Disposed = true;
    }

    public async ValueTask<ConnectionContext> ConnectAsync(EndPoint endpoint, CancellationToken cancellationToken = default)
    {
        var connection = new FailingStopConnection(((UriEndPoint)endpoint).Uri);
        await connection.StartAsync(TransferFormat.Text, cancellationToken);
        return connection;
    }
}

public sealed class FailingStopConnection : HttpConnection
{
    public FailingStopConnection(Uri url)
        : base(url)
    {
    }

    public override async ValueTask DisposeAsync()
    {
        await base.DisposeAsync();
        throw new IOException("Close failed.");
    }
}

// Argument that blocks the send (the lock of HubConnection is held) until released
public sealed class BlockingArgument : IDisposable
{
    private readonly ManualResetEventSlim released = new();

    private readonly TaskCompletionSource entered = new(TaskCreationOptions.RunContinuationsAsynchronously);

    [JsonIgnore]
    public Task Entered => entered.Task.WaitAsync(TestSettings.Timeout);

    public string Value
    {
        get
        {
            entered.TrySetResult();
            return released.Wait(TestSettings.Timeout) ? "released" : "timeout";
        }
    }

    public void Dispose()
    {
        released.Dispose();
    }

    public void Release() => released.Set();
}

public sealed class FailingArgument
{
    private readonly InvalidOperationException failure;

    public string Value => throw failure;

    public FailingArgument(InvalidOperationException failure)
    {
        this.failure = failure;
    }
}

// Signals when a log that starts with the text is written
public sealed class LogSignal : ILoggerProvider, ILogger
{
    private readonly string text;

    private readonly TaskCompletionSource logged = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Task Logged => logged.Task.WaitAsync(TestSettings.Timeout);

    public LogSignal(string text)
    {
        this.text = text;
    }

    public void Dispose()
    {
    }

    public ILogger CreateLogger(string categoryName) => this;

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        if (formatter(state, exception).StartsWith(text, StringComparison.Ordinal))
        {
            logged.TrySetResult();
        }
    }
}
