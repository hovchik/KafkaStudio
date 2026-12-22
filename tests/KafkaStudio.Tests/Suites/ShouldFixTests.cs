using KafkaStudio.App.ViewModels.Admin;
using KafkaStudio.App.ViewModels.Connections;
using KafkaStudio.App.ViewModels.Shared;
using KafkaStudio.Automation.Rethrow;
using KafkaStudio.Core.Abstractions;
using KafkaStudio.Core.Messaging;
using KafkaStudio.Core.Testing;
using KafkaStudio.Scripting.Parsing;
using KafkaStudio.Scripting.Runtime;
using KafkaStudio.Search;
using KafkaStudio.Tests.Harness;

namespace KafkaStudio.Tests.Suites;

/// <summary>Regression tests for the should-fix findings of the December 2026 repo audit.</summary>
public static class ShouldFixTests
{
    private sealed class SavePicker(string path) : IFileDialogService
    {
        public Task<string?> PickOpenFileAsync(string title, string extension, string filterName) => Task.FromResult<string?>(null);
        public Task<string?> PickSaveFileAsync(string title, string extension, string filterName, string suggestedName) => Task.FromResult<string?>(path);
    }

    private static async Task<ScriptRunResult> Run(string steps)
    {
        var connections = new Dictionary<string, IKafkaGateway> { ["local"] = TestKafka.NewGateway(new InMemoryKafkaBroker()) };
        return await new ScriptRunner(connections).RunAsync(Parser.Parse("Scenario: s\nGiven use connection \"local\"\n" + steps).Blocks[0]);
    }

    private const string ProduceTwo = """
        Given watch topic "t" from now
        When produce message to topic "t" key "1" value "a"
        When produce message to topic "t" key "2" value "b"

        """;

    public static void Register(TestRunner runner)
    {
        runner.Add("Should-fix: scripts", "a message an earlier step skipped is still there for a later step, once", async () =>
        {
            var outOfOrder = await Run(ProduceTwo + """
                Then expect message on topic "t" within 2 seconds where key equals "2"
                Then expect message on topic "t" within 2 seconds where key equals "1"
                """);
            Assert.True(outOfOrder.Success, outOfOrder.FailureMessage ?? "");

            var counted = await Run(ProduceTwo + """
                Then expect no message on topic "t" within 100 ms where key equals "3"
                Then expect exactly 2 messages on topic "t" within 200 ms
                """);
            Assert.True(counted.Success, counted.FailureMessage ?? "");

            var usedUp = await Run(ProduceTwo + """
                Then expect message on topic "t" within 2 seconds where key equals "2"
                Then expect message on topic "t" within 100 ms where key equals "2"
                """);
            Assert.False(usedUp.Success, "a matched message must not match a second step");

            var missed = await Run(ProduceTwo + """
                Then expect message on topic "t" within 2 seconds where key equals "2"
                Then expect no message on topic "t" within 100 ms where key equals "1"
                """);
            Assert.False(missed.Success, "the unwanted message did arrive, just before the expected one");
        });

        runner.Add("Should-fix: lexer", "a table cell may start with '#'; a comment after the last '|' still works", () =>
        {
            var doc = Parser.Parse("Scenario Outline: s\nWhen produce message to topic \"t\" key \"<id>\" value \"<v>\"\nExamples:\n| v | id |  # header\n| 1 | #42 | # first\n");
            Assert.Equal(1, doc.Blocks.Count);
            var produce = (Scripting.Ast.ProduceMessageAction)doc.Blocks[0].Steps[0].Action;
            Assert.Contains("#42", produce.ToString());
        });

        runner.Add("Should-fix: rethrow", "a message the destination refuses for good is reported and doesn't block the next one", async () =>
        {
            var gateway = TestKafka.NewGateway(new InMemoryKafkaBroker());
            var picky = new HookedGateway(TestKafka.NewGateway(new InMemoryKafkaBroker()))
            {
                BeforeProduce = r => r.Value == "too big" ? throw new MessageRejectedException("Message size too large") : Task.CompletedTask
            };
            var connections = new Dictionary<string, IKafkaGateway> { ["src"] = gateway, ["dst"] = picky };
            var rule = new RethrowRule { Name = "r", SourceConnection = "src", SourceTopic = "in", DestinationConnection = "dst", DestinationTopic = "out" };
            await gateway.CreateTopicAsync("in", 1, 1);
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var relayed = new TaskCompletionSource<KafkaMessage>();
            var failures = new List<string>();
            var engine = new RethrowEngine();
            engine.MessageRelayed += (_, m, _) => relayed.TrySetResult(m);
            engine.RelayFailed += (_, ex) => failures.Add(ex.Message);
            var run = engine.RunAsync(rule, connections, cts.Token);
            await Task.Delay(200); // let the rule subscribe

            await gateway.ProduceAsync(new ProduceRequest { Topic = "in", Value = "too big" });
            await gateway.ProduceAsync(new ProduceRequest { Topic = "in", Value = "fine" });

            Assert.Equal("fine", (await relayed.Task.WaitAsync(TimeSpan.FromSeconds(5))).Value);
            cts.Cancel();
            await run;
            Assert.Equal(1, failures.Count);
            Assert.Contains("offset 0 was not relayed", failures[0]);
        });

        runner.Add("Should-fix: connections", "removing a connection needs a confirm", async () =>
        {
            var state = new AppState();
            state.AddDemoConnection("keep-me");
            var vm = new ConnectionsViewModel(state);
            var row = vm.Connections.Single(c => c.Name == "keep-me");

            vm.RemoveConnectionCommand.Execute(row);
            Assert.True(state.Connections.ContainsKey("keep-me"), "removed without a confirm");
            Assert.Contains("'keep-me'", vm.RemoveConfirmText ?? "");
            vm.CancelRemoveCommand.Execute(null);
            await vm.ConfirmRemoveCommand.ExecuteAsync();
            Assert.True(state.Connections.ContainsKey("keep-me"), "removed after a cancel");

            vm.RemoveConnectionCommand.Execute(row);
            await vm.ConfirmRemoveCommand.ExecuteAsync();
            Assert.False(state.Connections.ContainsKey("keep-me"));
            Assert.False(vm.HasPendingRemove);
        });

        runner.Add("Should-fix: cluster admin", "a sampling run that was stopped can't stop the next one", async () =>
        {
            var state = new AppState();
            var gateway = new HookedGateway(TestKafka.NewGateway(new InMemoryKafkaBroker()));
            state.AddConnection(TestKafka.Profile("a"), gateway);
            var vm = new ClusterAdminViewModel(state) { SelectedConnection = "a" };
            var release = new TaskCompletionSource();
            var entered = new TaskCompletionSource();
            gateway.BeforeListTopics = () => { entered.TrySetResult(); return release.Task; };
            vm.ToggleRatesCommand.Execute(null);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            gateway.BeforeListTopics = null;

            vm.ToggleRatesCommand.Execute(null);
            vm.ToggleRatesCommand.Execute(null);
            release.SetException(new InvalidOperationException("late failure of the first run"));
            await Task.Delay(200);

            Assert.True(vm.IsSampling, vm.Status ?? "");
            vm.ToggleRatesCommand.Execute(null);
        });

        runner.Add("Should-fix: export", "a CSV starts with a UTF-8 byte order mark, other files don't", async () =>
        {
            var path = Path.GetTempFileName();
            try
            {
                var actions = new MessageActions(new AppState { FileDialogs = new SavePicker(path) }, () => null, _ => { });
                await actions.SaveTextAsync("né", "t", ".csv", "CSV", "x.csv", "it");
                Assert.True(File.ReadAllBytes(path).AsSpan().StartsWith(new byte[] { 0xEF, 0xBB, 0xBF }), "no byte order mark");
                await actions.SaveTextAsync("né", "t", ".md", "Markdown", "x.md", "it");
                Assert.Equal((byte)'n', File.ReadAllBytes(path)[0]);
            }
            finally
            {
                File.Delete(path);
            }
        });

        runner.Add("Should-fix: diff", "a JSON type change is a difference and is visible in the row", () =>
        {
            static KafkaMessage Msg(string value) => new() { Topic = "t", Partition = 0, Offset = 0, Value = value, Timestamp = DateTimeOffset.UnixEpoch };
            var entry = JsonDiff.Compare(Msg("""{"id":"42","same":1}"""), Msg("""{"id":42,"same":1}""")).Entries.Single();
            Assert.Equal(DiffKind.Changed, entry.Kind);
            Assert.Equal("\"42\"", entry.LeftText);
            Assert.Equal("42", entry.RightText);
        });
    }
}
