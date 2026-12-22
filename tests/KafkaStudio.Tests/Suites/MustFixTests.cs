using KafkaStudio.App.ViewModels.Admin;
using KafkaStudio.App.ViewModels.Shared;
using KafkaStudio.App.ViewModels.Topics;
using KafkaStudio.Automation.Rethrow;
using KafkaStudio.Core.Abstractions;
using KafkaStudio.Core.Connections;
using KafkaStudio.Core.Messaging;
using KafkaStudio.Core.Persistence;
using KafkaStudio.Core.Testing;
using KafkaStudio.Search;
using KafkaStudio.Tests.Harness;

namespace KafkaStudio.Tests.Suites;

/// <summary>Regression tests for the must-fix findings of the December 2026 repo audit.</summary>
public static class MustFixTests
{
    /// <summary>Forwards everything to an in-memory gateway, with hooks to delay or fail single calls.</summary>
    private sealed class HookedGateway(IKafkaGateway inner) : IKafkaGateway
    {
        public Func<Task>? BeforeListTopics;
        public Func<Task>? BeforeIsCompacted;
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
        public Task<ProduceReceipt> ProduceAsync(ProduceRequest request, CancellationToken ct = default) => inner.ProduceAsync(request, ct);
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

    private sealed class ReversingProtector : ISecretProtector
    {
        public string Scheme => "test";
        public string Protect(string plaintext) => new(plaintext.Reverse().ToArray());
        public string Unprotect(string protectedValue) => new(protectedValue.Reverse().ToArray());
    }

    private static (AppState State, HookedGateway A, InMemoryKafkaBroker BrokerA, InMemoryKafkaBroker BrokerB) TwoClusters()
    {
        var state = new AppState();
        var brokerA = new InMemoryKafkaBroker();
        var brokerB = new InMemoryKafkaBroker();
        var a = new HookedGateway(TestKafka.NewGateway(brokerA, "a"));
        state.AddConnection(TestKafka.Profile("a"), a);
        state.AddConnection(TestKafka.Profile("b"), TestKafka.NewGateway(brokerB, "b"));
        return (state, a, brokerA, brokerB);
    }

    private static async Task WaitUntil(Func<bool> condition, int timeoutMs = 5000)
    {
        var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new AssertionFailedException("timed out waiting for condition");
            await Task.Delay(20);
        }
    }

    private static KafkaMessage Msg(string topic, long offset, string? key, string value, DateTimeOffset? at = null) => new()
    {
        Topic = topic, Partition = 0, Offset = offset, Key = key, Value = value,
        Timestamp = at ?? DateTimeOffset.UnixEpoch.AddSeconds(offset)
    };

    public static void Register(TestRunner runner)
    {
        runner.Add("Must-fix: cluster admin", "a late topic list from the previous connection doesn't replace the current one", async () =>
        {
            var (state, a, brokerA, brokerB) = TwoClusters();
            brokerA.EnsureTopic("only-on-a");
            brokerB.EnsureTopic("only-on-b");
            var release = new TaskCompletionSource();
            a.BeforeListTopics = () => release.Task;

            var vm = new ClusterAdminViewModel(state) { SelectedConnection = "a" };
            vm.SelectedConnection = "b";
            await WaitUntil(() => vm.TopicNames.Contains("only-on-b"));
            release.SetResult();
            await Task.Delay(100);

            Assert.Equal("only-on-b", string.Join(",", vm.TopicNames));
            vm.SelectedTopic = "only-on-b";
            vm.DeleteTopicCommand.Execute(null);
            Assert.Contains("'b'", vm.ConfirmText ?? "", "the confirm must name the cluster");
        });

        runner.Add("Must-fix: topics", "switching connection while the compaction check runs doesn't arm the tombstone confirm", async () =>
        {
            var (state, a, brokerA, _) = TwoClusters();
            brokerA.EnsureTopic("t");
            brokerA.SetCompacted("t", true);
            var release = new TaskCompletionSource();
            a.BeforeIsCompacted = () => release.Task;

            var vm = new TopicBrowserViewModel(state) { SelectedConnection = "a" };
            vm.SelectedMessage = Msg("t", 0, "k1", "v");
            var prepare = vm.DeleteSelectedCommand.ExecuteAsync();
            vm.SelectedConnection = "b";
            release.SetResult();
            await prepare;

            Assert.False(vm.IsDeleteConfirmPending, "the confirm was checked against another connection");
        });

        runner.Add("Must-fix: connections", "secret advanced properties are encrypted on disk and left out of a password-free export", () =>
        {
            var profile = TestKafka.Profile("secured") with
            {
                AdvancedProperties = new Dictionary<string, string>
                {
                    ["ssl.key.password"] = "hunter2",
                    ["sasl.jaas.config"] = "user=\"u\" password=\"hunter3\"",
                    ["socket.timeout.ms"] = "5000"
                }
            };

            var exported = ConnectionProfileTransfer.Export(new[] { profile }, includePasswords: false);
            Assert.False(exported.Contains("hunter"), "a password-free export still holds a secret");
            Assert.Contains("socket.timeout.ms", exported);

            var dir = Path.Combine(Path.GetTempPath(), "kafkastudio-tests-" + Guid.NewGuid().ToString("N"));
            var previousDir = JsonFileStore.DataDirectory;
            var previousProtector = ConnectionProfileStore.Protector;
            try
            {
                JsonFileStore.DataDirectory = dir;
                ConnectionProfileStore.Protector = new ReversingProtector();
                Assert.Null(ConnectionProfileStore.Save(new[] { profile }));
                Assert.False(File.ReadAllText(Path.Combine(dir, "connections.json")).Contains("hunter"), "a secret was written in plain text");

                var loaded = ConnectionProfileStore.Load().Single();
                Assert.Equal("hunter2", loaded.AdvancedProperties["ssl.key.password"]);
                Assert.Equal("5000", loaded.AdvancedProperties["socket.timeout.ms"]);
            }
            finally
            {
                JsonFileStore.DataDirectory = previousDir;
                ConnectionProfileStore.Protector = previousProtector;
                try { Directory.Delete(dir, recursive: true); } catch { /* best effort */ }
            }
        });

        runner.Add("Must-fix: rethrow", "a message that arrives while the first subscription is failing is still relayed", async () =>
        {
            var broker = new InMemoryKafkaBroker();
            broker.EnsureTopic("in");
            broker.EnsureTopic("out");
            var inner = TestKafka.NewGateway(broker);
            var source = new HookedGateway(inner);
            var failedOnce = false;
            source.Consume = options =>
            {
                if (failedOnce) return null;
                failedOnce = true;
                return FailAfterProducing();

                async IAsyncEnumerable<KafkaMessage> FailAfterProducing()
                {
                    await inner.ProduceAsync(new ProduceRequest { Topic = "in", Value = "during-outage" });
                    throw new InvalidOperationException("broker restarting");
#pragma warning disable CS0162 // makes this an iterator
                    yield break;
#pragma warning restore CS0162
                }
            };

            var connections = new Dictionary<string, IKafkaGateway> { ["local"] = source };
            var rule = new RethrowRule { Name = "r", SourceConnection = "local", SourceTopic = "in", DestinationConnection = "local", DestinationTopic = "out" };
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var relayed = new TaskCompletionSource<KafkaMessage>();
            var engine = new RethrowEngine();
            engine.MessageRelayed += (_, m, _) => relayed.TrySetResult(m);
            var run = engine.RunAsync(rule, connections, cts.Token);

            var message = await relayed.Task.WaitAsync(TimeSpan.FromSeconds(8));
            Assert.Equal("during-outage", message.Value);
            cts.Cancel();
            await run;
        });

        runner.Add("Must-fix: rethrow", "a binary key is relayed byte-for-byte, so it keeps its partition", async () =>
        {
            var broker = new InMemoryKafkaBroker();
            broker.CreateTopic("in", 4, 1);
            broker.CreateTopic("out", 4, 1);
            var gateway = TestKafka.NewGateway(broker);
            var connections = new Dictionary<string, IKafkaGateway> { ["local"] = gateway };
            var rule = new RethrowRule { Name = "bin", SourceConnection = "local", SourceTopic = "in", DestinationConnection = "local", DestinationTopic = "out" };
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var relayed = new TaskCompletionSource<ProduceReceipt>();
            var engine = new RethrowEngine();
            engine.MessageRelayed += (_, _, receipt) => relayed.TrySetResult(receipt);
            var run = engine.RunAsync(rule, connections, cts.Token);
            await Task.Delay(200); // let the rule subscribe

            var key = new byte[] { 0, 0, 0, 42, 0xFF };
            var headers = new List<KeyValuePair<string, byte[]?>> { new("bin", new byte[] { 0xC3, 0x28 }) };
            var sent = await gateway.ProduceAsync(new ProduceRequest { Topic = "in", RawKey = key, RawHeaders = headers, Value = "v" });
            var receipt = await relayed.Task.WaitAsync(TimeSpan.FromSeconds(8));
            cts.Cancel();
            await run;

            var copies = new List<KafkaMessage>();
            await foreach (var m in gateway.ConsumeAsync(new ConsumeOptions
            {
                Topic = "out", ConsumerGroup = "check", StartPosition = ConsumeStartPosition.Earliest, StopAtPartitionEnd = true
            })) copies.Add(m);
            var copy = copies.Single();
            Assert.True(copy.RawKey is not null && copy.RawKey.SequenceEqual(key), "the key bytes changed");
            Assert.True(copy.RawHeaders is { Count: 1 } h && h[0].Value!.SequenceEqual(new byte[] { 0xC3, 0x28 }), "the header bytes changed");
            Assert.Equal(sent.Partition, receipt.Partition);
        });

        runner.Add("Must-fix: search", "duplicates keep at most the memory cap for one-off keys, and every duplicate group still has a message", () =>
        {
            var detector = new DuplicateDetector(DuplicateGroupBy.Key, maxRetainedBytes: 4096);
            var bigValue = new string('x', 1024);
            for (var i = 0; i < 1000; i++) detector.Add(Msg("t", i, $"unique-{i}", bigValue));
            detector.Add(Msg("t", 1000, "unique-999", bigValue));

            var group = detector.GetDuplicates().Single();
            Assert.Equal(2, group.Count);
            Assert.True(group.Messages.Count >= 1, "a duplicate group must keep a message to show");
        });

        runner.Add("Must-fix: search", "reconcile over the memory cap still compares fields and flags the dropped content", async () =>
        {
            var broker = new InMemoryKafkaBroker();
            var gateway = TestKafka.NewGateway(broker);
            await gateway.ProduceAsync(new ProduceRequest { Topic = "orders", Key = "1", Value = """{"amount":10}""" });
            await gateway.ProduceAsync(new ProduceRequest { Topic = "payments", Key = "1", Value = """{"amount":12}""" });
            FieldSelector.TryParse("key", out var join, out _);
            FieldSelector.TryParse("$.amount", out var amount, out _);

            var result = await TopicReconciler.RunAsync(gateway, new ReconcileRequest
            {
                TopicA = "orders", JoinA = join!, TopicB = "payments", JoinB = join!,
                CompareFields = new[] { amount! }, MaxRetainedBytes = 0
            });

            var row = result.Rows.Single();
            Assert.Equal(ReconcileStatus.Mismatched, row.Status);
            Assert.Contains("10", row.Differences);
            Assert.True(row.ContentDropped);
        });
    }
}
