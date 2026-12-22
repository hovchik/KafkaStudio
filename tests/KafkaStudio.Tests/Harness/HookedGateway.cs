using KafkaStudio.Core.Abstractions;
using KafkaStudio.Core.Connections;
using KafkaStudio.Core.Messaging;

namespace KafkaStudio.Tests.Harness;

/// <summary>Forwards everything to an in-memory gateway, with hooks to delay or fail single calls.</summary>
internal sealed class HookedGateway(IKafkaGateway inner) : IKafkaGateway
{
    public Func<Task>? BeforeListTopics;
    public Func<Task>? BeforeIsCompacted;
    public Func<ProduceRequest, Task>? BeforeProduce;
    public Func<ConsumeOptions, IAsyncEnumerable<KafkaMessage>?>? Consume; // null result = use inner

    public ConnectionProfile Profile => inner.Profile;
    public Task ConnectAsync(CancellationToken ct = default) => inner.ConnectAsync(ct);
    public async Task<IReadOnlyList<string>> ListTopicsAsync(CancellationToken ct = default)
    {
        if (BeforeListTopics is { } hook) await hook();
        return await inner.ListTopicsAsync(ct);
    }
    public Task<TopicMetadata> DescribeTopicAsync(string topic, CancellationToken ct = default) => inner.DescribeTopicAsync(topic, ct);
    public Task<ClusterInfo> DescribeClusterAsync(CancellationToken ct = default) => inner.DescribeClusterAsync(ct);
    public Task<IReadOnlyList<BrokerConfigEntry>> GetBrokerConfigAsync(int brokerId, CancellationToken ct = default) => inner.GetBrokerConfigAsync(brokerId, ct);
    public Task CreateTopicAsync(string topic, int partitions, short replicationFactor, CancellationToken ct = default) => inner.CreateTopicAsync(topic, partitions, replicationFactor, ct);
    public async Task<ProduceReceipt> ProduceAsync(ProduceRequest request, CancellationToken ct = default)
    {
        if (BeforeProduce is { } hook) await hook(request);
        return await inner.ProduceAsync(request, ct);
    }
    public IAsyncEnumerable<KafkaMessage> ConsumeAsync(ConsumeOptions options, CancellationToken ct = default) =>
        Consume?.Invoke(options) ?? inner.ConsumeAsync(options, ct);
    public async Task<bool> IsTopicCompactedAsync(string topic, CancellationToken ct = default)
    {
        if (BeforeIsCompacted is { } hook) await hook();
        return await inner.IsTopicCompactedAsync(topic, ct);
    }
    public Task AcknowledgeAsync(KafkaMessage message, CancellationToken ct = default) => inner.AcknowledgeAsync(message, ct);
    public Task<IReadOnlyList<ConsumerGroupSummary>> ListConsumerGroupsAsync(CancellationToken ct = default) => inner.ListConsumerGroupsAsync(ct);
    public Task<ConsumerGroupDetail> DescribeConsumerGroupAsync(string groupId, CancellationToken ct = default) => inner.DescribeConsumerGroupAsync(groupId, ct);
    public Task<IReadOnlyList<OffsetChange>> PlanOffsetResetAsync(OffsetResetRequest request, CancellationToken ct = default) => inner.PlanOffsetResetAsync(request, ct);
    public Task ApplyOffsetResetAsync(string groupId, IReadOnlyList<OffsetChange> changes, CancellationToken ct = default) => inner.ApplyOffsetResetAsync(groupId, changes, ct);
    public Task<IReadOnlyList<TopicConfigEntry>> GetTopicConfigAsync(string topic, CancellationToken ct = default) => inner.GetTopicConfigAsync(topic, ct);
    public Task DeleteTopicAsync(string topic, CancellationToken ct = default) => inner.DeleteTopicAsync(topic, ct);
    public ValueTask DisposeAsync() => inner.DisposeAsync();
}
