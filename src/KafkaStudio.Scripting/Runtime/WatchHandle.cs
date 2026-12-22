using System.Threading.Channels;
using KafkaStudio.Core.Abstractions;
using KafkaStudio.Core.Messaging;

namespace KafkaStudio.Scripting.Runtime;

/// <summary>
/// Backs a "watch topic" step. The critical correctness property here is that <see cref="StartAsync"/>
/// does not return until the underlying subscription is actually live - it does not wait for a message
/// to arrive, just for the gateway to report (via <see cref="ConsumeOptions.OnReady"/>) that its read
/// positions are pinned. That's what makes "Given watch topic B from now" followed immediately by
/// "When produce message to topic A" race-free for the cross-topic timing check: without this
/// guarantee, a fast reacting downstream system could produce to B before our subscription existed,
/// and we'd miss it.
///
/// History: an earlier version relied on the in-memory gateway registering its subscription
/// synchronously inside the first <c>MoveNextAsync()</c>. That held for the fake broker but not for a
/// real cluster, where assignment and offset lookup happen over the network - hence the explicit
/// readiness signal, which both gateways now raise.
/// </summary>
internal sealed class WatchHandle : IAsyncDisposable
{
    /// <summary>Upper bound on waiting for readiness, so a gateway that never signals can't hang a script.</summary>
    public static readonly TimeSpan ReadyTimeout = TimeSpan.FromSeconds(30);

    /// <summary>Upper bound on buffered messages, both unread and skipped.</summary>
    private const int Capacity = 10_000;

    private readonly Channel<KafkaMessage> _channel;
    private readonly CancellationTokenSource _cts;
    private readonly Task _pumpTask;
    private int _disposed;

    // Messages earlier steps read but didn't match, oldest first: a later step may be waiting for them.
    private readonly List<KafkaMessage> _skipped = new();

    private WatchHandle(Channel<KafkaMessage> channel, CancellationTokenSource cts, Task pumpTask)
    {
        _channel = channel;
        _cts = cts;
        _pumpTask = pumpTask;
    }

    public static async Task<WatchHandle> StartAsync(IKafkaGateway gateway, ConsumeOptions options, CancellationToken parentToken)
    {
        var cts = CancellationTokenSource.CreateLinkedTokenSource(parentToken);
        // Bounded: a watch on a busy topic followed by a long 'wait for' must not buffer every message
        // in memory. The gateway applies back-pressure when the channel is full.
        var channel = Channel.CreateBounded<KafkaMessage>(
            new BoundedChannelOptions(Capacity) { SingleReader = true, SingleWriter = true, FullMode = BoundedChannelFullMode.Wait });
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var readyOptions = options with
        {
            OnReady = () =>
            {
                options.OnReady?.Invoke();
                ready.TrySetResult();
            }
        };

        var pumpTask = Task.Run(() => PumpAsync(gateway, readyOptions, channel, ready, cts.Token));
        var handle = new WatchHandle(channel, cts, pumpTask);

        try
        {
            await ready.Task.WaitAsync(ReadyTimeout, parentToken).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // Carry on: the subscription may still become live, and an "expect" step will time out
            // with a clear message if nothing arrives.
        }
        catch
        {
            await handle.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        // The pump signals readiness on its way out too, so a subscription that died before becoming
        // live (bad connection, auth error, invalid group) is reported by the watch step itself rather
        // than as a confusing "no messages arrived" on a later expect.
        if (pumpTask.IsCompleted && channel.Reader.Completion.IsFaulted)
        {
            var error = channel.Reader.Completion.Exception!.GetBaseException();
            await handle.DisposeAsync().ConfigureAwait(false);
            throw new KafScriptException($"watch on topic '{options.Topic}' failed: {error.Message}");
        }

        return handle;
    }

    /// <summary>Goes through the messages earlier steps skipped and then new ones, until
    /// <paramref name="window"/> elapses, the subscription ends, or <paramref name="onMatch"/> returns
    /// false. A matching message is used up; the others stay for later steps. Returns how many messages
    /// were inspected.</summary>
    public async Task<int> ReadAsync(TimeSpan window, Func<KafkaMessage, bool> matches, Func<KafkaMessage, bool> onMatch, CancellationToken ct)
    {
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(window);

        var inspected = 0;
        for (var i = 0; i < _skipped.Count;)
        {
            ct.ThrowIfCancellationRequested();
            inspected++;
            var message = _skipped[i];
            if (!matches(message))
            {
                i++;
                continue;
            }
            _skipped.RemoveAt(i);
            if (!onMatch(message)) return inspected;
        }

        try
        {
            await foreach (var message in _channel.Reader.ReadAllAsync(timeoutCts.Token).ConfigureAwait(false))
            {
                inspected++;
                if (matches(message))
                {
                    if (!onMatch(message)) return inspected;
                    continue;
                }
                // shortcut: only the newest 10,000 skipped messages are kept, raise Capacity if scripts need more
                if (_skipped.Count == Capacity) _skipped.RemoveAt(0);
                _skipped.Add(message);
            }
        }
        catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested && !ct.IsCancellationRequested)
        {
            // window over
        }
        return inspected;
    }

    private static async Task PumpAsync(
        IKafkaGateway gateway,
        ConsumeOptions options,
        Channel<KafkaMessage> channel,
        TaskCompletionSource ready,
        CancellationToken cancellationToken)
    {
        Exception? failure = null;
        try
        {
            await foreach (var message in gateway.ConsumeAsync(options, cancellationToken).ConfigureAwait(false))
            {
                await channel.Writer.WriteAsync(message, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // expected on Stop/Dispose
        }
        catch (Exception ex)
        {
            failure = ex;
        }
        finally
        {
            channel.Writer.TryComplete(failure);
            ready.TrySetResult(); // never leave StartAsync waiting on a subscription that died
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        _cts.Cancel();
        try
        {
            // Bounded: a gateway whose consumer close hangs on a dead broker must not hang the script's
            // teardown (which runs outside the per-test timeout).
            await _pumpTask.WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
        }
        catch
        {
            // shutdown path, the pump's own try/catch already handled anything worth reporting
        }
        finally
        {
            _cts.Dispose();
        }
    }
}
