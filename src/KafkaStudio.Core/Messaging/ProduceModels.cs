namespace KafkaStudio.Core.Messaging;

public sealed record ProduceRequest
{
    public required string Topic { get; init; }
    public string? Key { get; init; }

    /// <summary>Text value, sent as UTF-8. Null (with no <see cref="RawValue"/>) produces a tombstone.</summary>
    public required string? Value { get; init; }

    /// <summary>
    /// Exact value bytes. Takes precedence over <see cref="Value"/> when set, so relaying a binary
    /// (Avro/Protobuf/compressed) message byte-for-byte doesn't corrupt it through a text round trip.
    /// </summary>
    public byte[]? RawValue { get; init; }

    /// <summary>Exact key bytes; wins over <see cref="Key"/> (used when relaying a message).</summary>
    public byte[]? RawKey { get; init; }

    /// <summary>Exact headers; when set they are sent instead of <see cref="Headers"/> (used when relaying).</summary>
    public IReadOnlyList<KeyValuePair<string, byte[]?>>? RawHeaders { get; init; }

    public IReadOnlyDictionary<string, string>? Headers { get; init; }

    /// <summary>Leave null to let the partitioner (hash of the key, or round-robin) decide.</summary>
    public int? Partition { get; init; }

    /// <summary>The bytes that will actually be sent, or null for a tombstone.</summary>
    public byte[]? GetValueBytes() =>
        RawValue ?? (Value is null ? null : System.Text.Encoding.UTF8.GetBytes(Value));

    public byte[]? GetKeyBytes() =>
        RawKey ?? (Key is null ? null : System.Text.Encoding.UTF8.GetBytes(Key));

    /// <summary>The source's exact headers with <paramref name="overrides"/> replacing same-named ones, or
    /// null when the source has no raw headers (then the text <see cref="Headers"/> are used as before).</summary>
    public static IReadOnlyList<KeyValuePair<string, byte[]?>>? RelayHeaders(KafkaMessage source, IReadOnlyDictionary<string, string>? overrides)
    {
        if (source.RawHeaders is null) return null;
        if (overrides is not { Count: > 0 }) return source.RawHeaders;
        return source.RawHeaders.Where(h => !overrides.ContainsKey(h.Key))
            .Concat(overrides.Select(o => new KeyValuePair<string, byte[]?>(o.Key, System.Text.Encoding.UTF8.GetBytes(o.Value))))
            .ToList();
    }
}

public sealed record ProduceReceipt
{
    public required string Topic { get; init; }
    public required int Partition { get; init; }
    public required long Offset { get; init; }
    public required DateTimeOffset Timestamp { get; init; }
}
