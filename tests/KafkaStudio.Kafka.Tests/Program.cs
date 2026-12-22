using Confluent.Kafka;
using KafkaStudio.Core.Abstractions;
using KafkaStudio.Core.Connections;
using KafkaStudio.Core.Messaging;
using KafkaStudio.Kafka;
using KafkaStudio.Tests.Harness;

// Runs the real client against librdkafka's built-in mock cluster. The cluster lives as long as this
// producer; every other client (a gateway has several) connects to it over localhost like to a real one.
var mockConfig = new ProducerConfig();
mockConfig.Set("test.mock.num.brokers", "1");
using var mock = new ProducerBuilder<Null, Null>(mockConfig).Build();
using var mockAdmin = new DependentAdminClientBuilder(mock.Handle).Build();
var broker = mockAdmin.GetMetadata(TimeSpan.FromSeconds(10)).Brokers.Single();
var servers = $"{broker.Host}:{broker.Port}";

// Gateways never create a topic by accident, so the tests make theirs: asking for its metadata is enough here.
void CreateTopic(string topic) => mockAdmin.GetMetadata(topic, TimeSpan.FromSeconds(10));

async Task<ConfluentKafkaGateway> Connect(Dictionary<string, string>? advanced = null)
{
    var gateway = new ConfluentKafkaGateway(new ConnectionProfile
    {
        Name = "mock", BootstrapServers = servers, AdvancedProperties = advanced ?? new Dictionary<string, string> { ["message.timeout.ms"] = "5000" }
    });
    await gateway.ConnectAsync();
    return gateway;
}

static async Task<List<KafkaMessage>> ReadAll(IKafkaGateway gateway, ConsumeOptions options)
{
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20)); // a bounded read must end by itself
    var messages = new List<KafkaMessage>();
    await foreach (var m in gateway.ConsumeAsync(options with { StopAtPartitionEnd = true }, timeout.Token)) messages.Add(m);
    Assert.False(timeout.IsCancellationRequested, "the bounded read did not stop at the end of the topic");
    return messages;
}

var runner = new TestRunner();

runner.Add("Kafka client", "a bounded read returns every message of every partition, then stops", async () =>
{
    CreateTopic("bounded");
    await using var gateway = await Connect();
    for (var i = 0; i < 20; i++)
        await gateway.ProduceAsync(new ProduceRequest { Topic = "bounded", Partition = i % 2, Value = $"v{i}" }); // other partitions stay empty

    var read = await ReadAll(gateway, new ConsumeOptions { Topic = "bounded", ConsumerGroup = "g", StartPosition = ConsumeStartPosition.Earliest });

    Assert.Equal(20, read.Count);
    Assert.Equal(20, read.Select(m => m.Value).Distinct().Count());
});

runner.Add("Kafka client", "a bounded read of a missing topic is empty", async () =>
{
    await using var gateway = await Connect();
    var read = await ReadAll(gateway, new ConsumeOptions { Topic = "missing", ConsumerGroup = "g", StartPosition = ConsumeStartPosition.Earliest });
    Assert.Equal(0, read.Count);
});

runner.Add("Kafka client", "binary keys, values and headers survive a round trip", async () =>
{
    CreateTopic("binary");
    await using var gateway = await Connect();
    var bytes = new byte[] { 0, 0, 0, 42, 0xFF, 0xC3, 0x28 };
    await gateway.ProduceAsync(new ProduceRequest
    {
        Topic = "binary", RawKey = bytes, Value = null, RawValue = bytes,
        RawHeaders = new List<KeyValuePair<string, byte[]?>> { new("bin", bytes), new("bin", null) } // same name twice, one null
    });

    var read = (await ReadAll(gateway, new ConsumeOptions { Topic = "binary", ConsumerGroup = "g", StartPosition = ConsumeStartPosition.Earliest })).Single();

    Assert.True(read.RawKey is not null && read.RawKey.SequenceEqual(bytes), "the key bytes changed");
    Assert.True(read.RawValue is not null && read.RawValue.SequenceEqual(bytes), "the value bytes changed");
    var headers = read.RawHeaders ?? throw new AssertionFailedException("no raw headers");
    Assert.Equal(2, headers.Count);
    Assert.True(headers[0].Value!.SequenceEqual(bytes), "the header bytes changed");
    Assert.True(headers[1].Value is null, "the null header value changed");
});

runner.Add("Kafka client", "a message that is too large is reported as rejected, not as a transport error", async () =>
{
    await using var gateway = await Connect(new() { ["message.max.bytes"] = "2000" });
    await Assert.ThrowsAsync<MessageRejectedException>(() =>
        gateway.ProduceAsync(new ProduceRequest { Topic = "big", Value = new string('x', 5000) }));
});

return await runner.RunAllAsync();
