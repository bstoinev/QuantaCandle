using System.Diagnostics;
using System.IO.Pipes;

using LogMachina;

using Moq;

using QuantaCandle.Core;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Pipeline;
using QuantaCandle.Infra.Storage;

namespace QuantaCandle.Infra.Tests.Pipeline;

/// <summary>
/// Kills an isolated copy of this test executable at real persistence boundaries, then recovers its files.
/// </summary>
public sealed class TradeRolloverCrashTests
{
    private const string ChildPipeVariable = "QUANTACANDLE_CRASH_TEST_PIPE";
    private const string ChildRootVariable = "QUANTACANDLE_CRASH_TEST_ROOT";
    private const string ChildStageVariable = "QUANTACANDLE_CRASH_TEST_STAGE";
    private static readonly DateOnly Day = new(2026, 3, 12);
    private static readonly ExchangeId Exchange = new("Stub");
    private static readonly DateTimeOffset Midnight = new(2026, 3, 13, 0, 0, 0, TimeSpan.Zero);
    private static readonly Instrument Symbol = Instrument.Parse("BTC-USDT");

    private static TradeScratchCheckpointLifecycle CreateLifecycle(string root, ITradeGapHealer healer, ITradeFinalizedFileDispatcher dispatcher,
        ILogMachina<TradeScratchCheckpointLifecycle>? log = null) =>
        new(Mock.Of<IClock>(), root, dispatcher, new TradeSinkNull(), new InMemoryIngestionStateStore(),
            new LocalFileTradeGapScanner(), healer, null, log ?? Mock.Of<ILogMachina<TradeScratchCheckpointLifecycle>>());

    private static TradeInfo CreateTrade(int id) =>
        new(new TradeKey(Exchange, Symbol, id.ToString(System.Globalization.CultureInfo.InvariantCulture)),
            Midnight.AddSeconds(id - 4), id, 1m, false);

    /// <summary>
    /// Reports an exact checkpoint over a private pipe, then waits for the parent to terminate this process.
    /// No cancellation or disposal path is used to simulate the crash.
    /// </summary>
    private static async Task SignalAndBlock(string stage, CancellationToken token)
    {
        await using var pipe = new NamedPipeClientStream(".", Environment.GetEnvironmentVariable(ChildPipeVariable)!,
            PipeDirection.Out, PipeOptions.Asynchronous);
        await pipe.ConnectAsync(token);
        await using var writer = new StreamWriter(pipe) { AutoFlush = true };
        await writer.WriteLineAsync(stage.AsMemory(), token);
        await new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task.WaitAsync(token);
    }

    /// <summary>
    /// Uses the existing xUnit executable as the child host, with a named pipe instead of timing-based crash targeting.
    /// </summary>
    private static async Task TerminateChild(string root, string stage, CancellationToken token)
    {
        var pipeName = "QuantaCandle.Crash." + Guid.NewGuid().ToString("N");
        await using var pipe = new NamedPipeServerStream(pipeName, PipeDirection.In, 1, PipeTransmissionMode.Byte, PipeOptions.Asynchronous);
        var startInfo = new ProcessStartInfo("dotnet")
        {
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            WorkingDirectory = root,
        };
        foreach (var argument in new[] { typeof(TradeRolloverCrashTests).Assembly.Location, "-method",
            typeof(TradeRolloverCrashTests).FullName + "." + nameof(CrashChild), "-noAutoReporters", "-noLogo" })
        {
            startInfo.ArgumentList.Add(argument);
        }

        startInfo.Environment[ChildRootVariable] = root;
        startInfo.Environment[ChildStageVariable] = stage;
        startInfo.Environment[ChildPipeVariable] = pipeName;
        ProjectArtifacts.ConfigureChild(startInfo);
        using var process = Process.Start(startInfo)!;
        var output = process.StandardOutput.ReadToEndAsync(token);
        var error = process.StandardError.ReadToEndAsync(token);
        try
        {
            var connected = pipe.WaitForConnectionAsync(token);
            var exited = process.WaitForExitAsync(token);
            if (await Task.WhenAny(connected, exited) == exited)
            {
                Assert.Fail($"Crash child exited before checkpoint {stage}: {await output}{await error}");
            }

            await connected;
            using var reader = new StreamReader(pipe);
            Assert.Equal(stage, await reader.ReadLineAsync(token));
            process.Kill(entireProcessTree: true);
            await exited;
            Assert.NotEqual(0, process.ExitCode);
            await output;
            await error;
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync(TestContext.Current.CancellationToken);
            }
        }
    }

    [Theory]
    [InlineData("scratch")]
    [InlineData("pending")]
    [InlineData("moved")]
    [InlineData("page")]
    [InlineData("commit")]
    [InlineData("replaced")]
    [InlineData("finalized")]
    [InlineData("partial")]
    [InlineData("dispatched")]
    public async Task AbruptTerminationRecoversWithoutPublishingStagingOrLosingCheckpointedTrades(string stage)
    {
        var root = ProjectArtifacts.CreateDirectory("QuantaCandle.Rollover.Crash.Tests-").FullName;
        Directory.CreateDirectory(root);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(30));
        var token = deadline.Token;
        try
        {
            await TerminateChild(root, stage, token);
            var pending = TradeLocalDailyFilePath.BuildPending(root, Exchange, Symbol, Day);
            var scratch = TradeLocalDailyFilePath.BuildScratch(root, Exchange, Symbol);
            var expectedHistorical = stage == "partial" ? new[] { CreateTrade(1), CreateTrade(3) }
                : new[] { CreateTrade(1), CreateTrade(2), CreateTrade(3) };
            var completedBeforeRestart = stage is "finalized" or "partial" or "dispatched";
            Assert.Equal(stage != "scratch" && !completedBeforeRestart, File.Exists(pending));
            Assert.Equal(completedBeforeRestart, TradeLocalDailyFilePath.DiscoverCompleted(root, Exchange, Symbol).Count == 1);
            Assert.Equal(stage == "scratch" ? new[] { CreateTrade(1), CreateTrade(3) } : stage == "moved" ? [] : [CreateTrade(4)],
                await TradeJsonlFile.ReadTrades(scratch, token));
            if (File.Exists(pending))
            {
                Assert.Equal(stage == "replaced" ? expectedHistorical : [CreateTrade(1), CreateTrade(3)],
                    await TradeJsonlFile.ReadTrades(pending, token));
            }

            var artifacts = Directory.GetFiles(Path.GetDirectoryName(scratch)!, "*.healing.*.tmp");
            var artifactContents = new Dictionary<string, byte[]>();
            foreach (var artifact in artifacts)
            {
                artifactContents.Add(artifact, await File.ReadAllBytesAsync(artifact, token));
            }

            if (stage is "page" or "commit")
            {
                Assert.Single(artifacts);
                Assert.Equal(stage == "page" ? new[] { CreateTrade(1), CreateTrade(2) } : expectedHistorical,
                    await TradeJsonlFile.ReadTrades(artifacts[0], token));
            }

            var published = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            var dispatcher = new Mock<ITradeFinalizedFileDispatcher>();
            var fileSink = new TradeSinkFileSimple(new TradeSinkFileSimpleOptions(root));
            dispatcher.Setup(value => value.DispatchAsync(Exchange, Symbol, Day, It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(async (ExchangeId exchange, Instrument symbol, DateOnly day, string path, CancellationToken ct) =>
                {
                    Assert.False(File.Exists(pending));
                    Assert.Equal(stage == "partial" ? TradeLocalDailyFilePath.BuildPartial(root, Exchange, Symbol, Day)
                        : TradeLocalDailyFilePath.Build(root, Exchange, Symbol, Day), path);
                    Assert.Equal(expectedHistorical, await TradeJsonlFile.ReadTrades(path, ct));
                    await fileSink.DispatchAsync(exchange, symbol, day, path, ct);
                    if (stage == "dispatched")
                    {
                        await File.AppendAllTextAsync(Path.Combine(root, "receipt.txt"), "delivered\n", ct);
                    }

                    published.TrySetResult(path);
                });
            var fetch = new Mock<ITradeGapFetchClient>();
            fetch.Setup(value => value.Fetch(Symbol, 2, 2, It.IsAny<ITradeGapFetchedPageSink>(), It.IsAny<ITradeGapProgressReporter?>(),
                    It.IsAny<CancellationToken>()))
                .Returns((Instrument symbol, long first, long last, ITradeGapFetchedPageSink sink,
                    ITradeGapProgressReporter? progress, CancellationToken ct) => sink.AcceptPage([CreateTrade(2)], ct));
            var healer = new LocalFileTradeGapHealer(fetch.Object, Mock.Of<ILogMachina<LocalFileTradeGapHealer>>());
            var restarted = CreateLifecycle(root, healer, dispatcher.Object);
            var startup = new TradeFinalizedFileStartupDispatcher(root, dispatcher.Object,
                Mock.Of<ILogMachina<TradeFinalizedFileStartupDispatcher>>());
            await startup.Run(Exchange, [Symbol], token);
            using var workerCancellation = CancellationTokenSource.CreateLinkedTokenSource(token);
            var worker = restarted.RunFinalizedFiles(Exchange, [Symbol], workerCancellation.Token);
            try
            {
                // Replay covers a move before checkpoint acknowledgment, plus the latest uncheckpointed trade.
                await restarted.TrackAppendedTrades([CreateTrade(1), CreateTrade(3), CreateTrade(4), CreateTrade(5)], token);
                await restarted.FlushOnShutdown(token);
                var finalized = await published.Task.WaitAsync(token);
                Assert.Equal(expectedHistorical.Concat([CreateTrade(4), CreateTrade(5)]),
                    (await TradeJsonlFile.ReadTrades(finalized, token)).Concat(await TradeJsonlFile.ReadTrades(scratch, token)));
                Assert.False(File.Exists(pending));
                Assert.Single(dispatcher.Invocations);
                if (stage == "dispatched")
                {
                    Assert.Equal(["delivered", "delivered"], await File.ReadAllLinesAsync(Path.Combine(root, "receipt.txt"), token));
                }

                foreach (var artifact in artifactContents)
                {
                    Assert.Equal(artifact.Value, await File.ReadAllBytesAsync(artifact.Key, token));
                }

                fetch.Verify(value => value.Fetch(Symbol, 2, 2, It.IsAny<ITradeGapFetchedPageSink>(), It.IsAny<ITradeGapProgressReporter?>(),
                    It.IsAny<CancellationToken>()), completedBeforeRestart || stage == "replaced" ? Times.Never() : Times.Once());
            }
            finally
            {
                workerCancellation.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => worker.WaitAsync(token));
            }
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    /// <summary>
    /// Invoked only by the isolated runner selected with -method; ordinary suite execution is a no-op.
    /// </summary>
    [Fact]
    public async Task CrashChild()
    {
        var root = Environment.GetEnvironmentVariable(ChildRootVariable);
        if (root is null)
        {
            return;
        }

        var stage = Environment.GetEnvironmentVariable(ChildStageVariable)!;
        var token = TestContext.Current.CancellationToken;
        var fetch = new Mock<ITradeGapFetchClient>();
        fetch.Setup(value => value.Fetch(Symbol, 2, 2, It.IsAny<ITradeGapFetchedPageSink>(), It.IsAny<ITradeGapProgressReporter?>(),
                It.IsAny<CancellationToken>()))
            .Returns((Instrument symbol, long first, long last, ITradeGapFetchedPageSink sink,
                ITradeGapProgressReporter? progress, CancellationToken ct) =>
                stage == "partial" ? ValueTask.CompletedTask : sink.AcceptPage([CreateTrade(2)], ct));
        var observer = new Mock<IStagingObserver>();
        observer.Setup(value => value.OnCheckpoint(It.IsAny<string>(), It.IsAny<StagingCheckpointKind>(), It.IsAny<CancellationToken>()))
            .Returns((string path, StagingCheckpointKind kind, CancellationToken ct) =>
                (stage == "page" && kind == StagingCheckpointKind.Page) || (stage == "commit" && kind == StagingCheckpointKind.Commit)
                    ? new ValueTask(SignalAndBlock(stage, token)) : ValueTask.CompletedTask);
        var healerLog = new Mock<ILogMachina<LocalFileTradeGapHealer>>();
        healerLog.Setup(value => value.Info(It.IsAny<string>())).Callback<string>(message =>
        {
            if (stage == "replaced" && message.StartsWith("Finished trade gap healing", StringComparison.Ordinal))
            {
                SignalAndBlock(stage, token).GetAwaiter().GetResult();
            }
        });
        var healer = new LocalFileTradeGapHealer(fetch.Object, healerLog.Object, observer.Object);
        var dispatcher = new Mock<ITradeFinalizedFileDispatcher>();
        dispatcher.Setup(value => value.DispatchAsync(Exchange, Symbol, Day, It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(async (ExchangeId exchange, Instrument symbol, DateOnly day, string path, CancellationToken ct) =>
            {
                if (stage == "dispatched")
                {
                    // A persisted downstream receipt models a successful side effect before dispatch returns.
                    await File.WriteAllTextAsync(Path.Combine(root, "receipt.txt"), "delivered\n", ct);
                }

                await SignalAndBlock(stage, token);
            });
        var lifecycleLog = new Mock<ILogMachina<TradeScratchCheckpointLifecycle>>();
        lifecycleLog.Setup(value => value.Info(It.IsAny<string>())).Callback<string>(message =>
        {
            if (stage == "moved" && message.StartsWith("Trade scratch checkpoint append:", StringComparison.Ordinal)
                && File.Exists(TradeLocalDailyFilePath.BuildPending(root, Exchange, Symbol, Day)))
            {
                SignalAndBlock(stage, token).GetAwaiter().GetResult();
            }
        });
        var lifecycle = CreateLifecycle(root, healer, dispatcher.Object, lifecycleLog.Object);
        await lifecycle.TrackAppendedTrades([CreateTrade(1), CreateTrade(3)], token);
        await lifecycle.FlushOnShutdown(token);
        if (stage == "scratch")
        {
            await SignalAndBlock(stage, token);
        }

        await lifecycle.TrackAppendedTrades([CreateTrade(4), CreateTrade(5)], token);
        await lifecycle.CheckpointActive(token);
        if (stage == "pending")
        {
            await SignalAndBlock(stage, token);
        }

        await lifecycle.RunFinalizedFiles(Exchange, [Symbol], token);
    }
}
