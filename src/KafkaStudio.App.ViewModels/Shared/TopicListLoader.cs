namespace KafkaStudio.App.ViewModels.Shared;

/// <param name="Connected">False when there was no live connection to ask.</param>
internal sealed record TopicList(IReadOnlyList<string> Names, bool Connected = true, string? Error = null);

/// <summary>Lists a connection's topics for one screen. A newer call replaces an older one, so a late
/// reply from the previous connection never fills the list.</summary>
internal sealed class TopicListLoader(AppState state)
{
    private CancellationTokenSource? _cts;

    /// <summary>Returns null when a newer call replaced this one: the caller must then change nothing.</summary>
    public async Task<TopicList?> LoadAsync(string? connection)
    {
        _cts?.Cancel();
        var cts = _cts = new CancellationTokenSource();
        if (connection is null || !state.Connections.TryGetValue(connection, out var gateway)) return new TopicList([], Connected: false);

        try
        {
            var names = await gateway.ListTopicsAsync(cts.Token).ConfigureAwait(true);
            return cts.IsCancellationRequested ? null : new TopicList(names);
        }
        catch (Exception ex)
        {
            return cts.IsCancellationRequested ? null : new TopicList([], Error: ex.Message);
        }
    }
}
