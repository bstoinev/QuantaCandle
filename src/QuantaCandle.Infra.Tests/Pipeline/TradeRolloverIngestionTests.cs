using System.Threading.Channels;

using LogMachina;

using Moq;

using QuantaCandle.Core;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Options;
using QuantaCandle.Infra.Pipeline;
using QuantaCandle.Infra.Storage;

namespace QuantaCandle.Infra.Tests.Pipeline;

/// <summary>
/// Verifies historical rollover work cannot hold live ingestion, checkpoint ownership, or graceful shutdown hostage.
/// </summary>
public sealed class TradeRolloverIngestionTests
{
    private static readonly ExchangeId Exchange = new("Stub");
    private static readonly Instrument Symbol = Instrument.Parse("BTC-USDT");
    private static readonly DateTimeOffset Midnight = new(2026, 3, 13, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    private static TradeInfo CreateTrade(int id, DateTimeOffset timestamp) =>
        new(new TradeKey(Exchange, Symbol, id.ToString(System.Globalization.CultureInfo.InvariantCulture)), timestamp, id, 1m, id % 2 == 0);

    private static string CreateRoot()
    {
        var result = ProjectArtifacts.CreateDirectory("QuantaCandle.Rollover.Tests-").FullName;
        Directory.CreateDirectory(result);
        return result;
    }

    private static TradeScratchCheckpointLifecycle CreateLifecycle(string root, ITradeGapHealer healer,
        ITradeFinalizedFileDispatcher? dispatcher = null, ILogMachina<TradeScratchCheckpointLifecycle>? log = null, IClock? clock = null) =>
        new(clock ?? Mock.Of<IClock>(), root, dispatcher ?? new TradeSinkNull(), new TradeSinkNull(), new InMemoryIngestionStateStore(),
            new LocalFileTradeGapScanner(), healer, null, log ?? Mock.Of<ILogMachina<TradeScratchCheckpointLifecycle>>());

    private static TradeGapHealResult NoChange(TradeGapHealRequest request) =>
        new(request.Exchange, request.Symbol, TradeGapHealStatus.NoChange,
            new MissingTradeIdRange(request.MissingTradeIdStart, request.MissingTradeIdEnd), 0, 0, false,
            [new MissingTradeIdRange(request.MissingTradeIdStart, request.MissingTradeIdEnd)], [], [], []);

    private static TradeCollectorHostedService CreateService(TradeScratchCheckpointLifecycle lifecycle, Channel<TradeInfo> sourceChannel,
        Channel<byte> checkpoints, out TradePipelineStats stats, ITradeRecorderStartupTask? startup = null, Action<long>? onCheckpoint = null,
        IIngestionStateStore? stateStore = null, CheckpointSignal? checkpointSignal = null)
    {
        var options = new CollectorOptions([Symbol], 2, 1, TimeSpan.FromHours(1), TimeSpan.FromHours(1));
        var source = new Mock<ITradeSource>();
        source.SetupGet(value => value.Exchange).Returns(Exchange);
        source.Setup(value => value.GetLiveTrades(Symbol, It.IsAny<CancellationToken>()))
            .Returns((Instrument symbol, CancellationToken token) => sourceChannel.Reader.ReadAllAsync(token));
        var log = new Mock<ILogMachina<TradeIngestWorker>>();
        var pipelineStats = stats = new TradePipelineStats();
        log.Setup(value => value.Info(It.IsAny<string>())).Callback(() =>
        {
            onCheckpoint?.Invoke(pipelineStats.GetSnapshot().TradesReceived);
            checkpoints.Writer.TryWrite(0);
        });
        var worker = new TradeIngestWorker(stateStore ?? new InMemoryIngestionStateStore(), checkpointSignal ?? new CheckpointSignal(), lifecycle,
            new TradeCheckpointTriggerOptions(4), new InMemoryTradeDeduplicator(options), stats, log.Object);
        return new TradeCollectorHostedService(options, new RetryOptions(TimeSpan.FromMilliseconds(1), TimeSpan.FromSeconds(1)),
            source.Object, startup ?? new NullTradeRecorderStartupTask(), worker, Mock.Of<ILogMachina<TradeCollectorHostedService>>());
    }

    private static async Task SeedRollover(ChannelWriter<TradeInfo> writer, CancellationToken cancellationToken)
    {
        foreach (var trade in new[]
        {
            CreateTrade(1, Midnight.AddSeconds(-2)), CreateTrade(3, Midnight.AddSeconds(-1)),
            CreateTrade(4, Midnight), CreateTrade(5, Midnight.AddSeconds(1)),
        })
        {
            await writer.WriteAsync(trade, cancellationToken);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task BlockedHealingAllowsLivePersistenceAndCompletionIncludingShutdownAndRestart(bool restartWhileBlocked)
    {
        var root = CreateRoot();
        using var testDeadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        testDeadline.CancelAfter(Timeout);
        var token = testDeadline.Token;
        var checkpointCounts = Channel.CreateUnbounded<long>();
        var checkpointSignal = new CheckpointSignal();
        var workerState = new Mock<IIngestionStateStore>();
        workerState.Setup(value => value.SetWatermarkAsync(Exchange, Symbol, It.IsAny<TradeWatermark>(), It.IsAny<CancellationToken>()))
            .Callback<ExchangeId, Instrument, TradeWatermark, CancellationToken>((exchange, symbol, watermark, ct) =>
            {
                // A manual checkpoint closes the burst regardless of how its earlier size-triggered checkpoints coalesce.
                if (watermark.TradeId == "17")
                {
                    checkpointSignal.Signal();
                }
            }).Returns(ValueTask.CompletedTask);
        async Task WaitForCheckpoint(long receivedCount)
        {
            while (await checkpointCounts.Reader.ReadAsync(token) < receivedCount)
            {
            }
        }

        var healing = Channel.CreateUnbounded<CancellationToken>();
        var releaseHealing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var checkpointEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseCheckpoint = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatched = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var now = Midnight.AddSeconds(-1);
        var clock = new Mock<IClock>();
        clock.SetupGet(value => value.UtcNow).Returns(() => now);
        var blockNextAppend = 0;
        var lifecycleLog = new Mock<ILogMachina<TradeScratchCheckpointLifecycle>>();
        lifecycleLog.Setup(value => value.Info(It.IsAny<string>())).Callback<string>(message =>
        {
            if (message.StartsWith("Trade scratch checkpoint append:", StringComparison.Ordinal)
                && Interlocked.Exchange(ref blockNextAppend, 0) == 1)
            {
                checkpointEntered.TrySetResult();
                releaseCheckpoint.Task.Wait(token);
            }
        });
        var missing = CreateTrade(2, Midnight.AddSeconds(-4));
        var fetch = new Mock<ITradeGapFetchClient>();
        fetch.Setup(value => value.Fetch(Symbol, 2, 2, It.IsAny<ITradeGapFetchedPageSink>(), It.IsAny<ITradeGapProgressReporter?>(),
                It.IsAny<CancellationToken>()))
            .Returns((Instrument symbol, long first, long last, ITradeGapFetchedPageSink sink,
                ITradeGapProgressReporter? progress, CancellationToken ct) => sink.AcceptPage([missing], ct));
        var fileHealer = new LocalFileTradeGapHealer(fetch.Object, Mock.Of<ILogMachina<LocalFileTradeGapHealer>>());
        var healer = new Mock<ITradeGapHealer>();
        healer.Setup(value => value.Heal(It.IsAny<TradeGapHealRequest>(), It.IsAny<CancellationToken>()))
            .Returns(async (TradeGapHealRequest request, CancellationToken cancellationToken) =>
            {
                healing.Writer.TryWrite(cancellationToken);
                await releaseHealing.Task.WaitAsync(cancellationToken);
                return await fileHealer.Heal(request, cancellationToken);
            });
        var date = DateOnly.FromDateTime(Midnight.AddDays(-1).UtcDateTime);
        var pending = TradeLocalDailyFilePath.BuildPending(root, Exchange, Symbol, date);
        var scratch = TradeLocalDailyFilePath.BuildScratch(root, Exchange, Symbol);
        var historical = new[] { CreateTrade(1, Midnight.AddSeconds(-5)), missing, CreateTrade(3, Midnight.AddSeconds(-3)),
            CreateTrade(4, Midnight.AddSeconds(-2)), CreateTrade(5, Midnight.AddSeconds(-1)) };
        var fileSink = new TradeSinkFileSimple(new TradeSinkFileSimpleOptions(root));
        var dispatcher = new Mock<ITradeFinalizedFileDispatcher>();
        dispatcher.Setup(value => value.DispatchAsync(Exchange, Symbol, date, It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(async (ExchangeId exchange, Instrument symbol, DateOnly day, string path, CancellationToken ct) =>
            {
                Assert.Equal(TradeLocalDailyFilePath.Build(root, Exchange, Symbol, date), path);
                Assert.False(File.Exists(pending));
                Assert.Equal(historical, await TradeJsonlFile.ReadTrades(path, ct));
                await fileSink.DispatchAsync(exchange, symbol, day, path, ct);
                dispatched.TrySetResult(path);
            });
        var startup = new TradeFinalizedFileStartupDispatcher(root, dispatcher.Object,
            Mock.Of<ILogMachina<TradeFinalizedFileStartupDispatcher>>());
        var lifecycle = CreateLifecycle(root, healer.Object, dispatcher.Object, lifecycleLog.Object, clock.Object);
        var source = Channel.CreateBounded<TradeInfo>(1);
        var checkpoints = Channel.CreateUnbounded<byte>();
        using var service = CreateService(lifecycle, source, checkpoints, out var stats, startup,
            count => checkpointCounts.Writer.TryWrite(count), workerState.Object, checkpointSignal);
        TradeCollectorHostedService? restartedService = null;
        try
        {
            await service.StartAsync(token);
            foreach (var trade in historical.Where(trade => trade.Key.TradeId != "2"))
            {
                await source.Writer.WriteAsync(trade, token);
            }

            await WaitForCheckpoint(4);
            Assert.Equal(historical.Where(trade => trade.Key.TradeId is "1" or "3" or "4"), await TradeJsonlFile.ReadTrades(scratch, token));
            Assert.False(File.Exists(pending));
            now = Midnight.AddSeconds(1);
            foreach (var id in Enumerable.Range(6, 3))
            {
                await source.Writer.WriteAsync(CreateTrade(id, now.AddSeconds(id)), token);
            }

            var healingToken = await healing.Reader.ReadAsync(token);
            await WaitForCheckpoint(7);
            Assert.Equal(historical.Where(trade => trade.Key.TradeId != "2"), await TradeJsonlFile.ReadTrades(pending, token));
            Assert.Empty(dispatcher.Invocations);

            // Hold one real checkpoint so both bounded channels deterministically fill while healing is also blocked.
            Interlocked.Exchange(ref blockNextAppend, 1);
            foreach (var id in Enumerable.Range(9, 3))
            {
                await source.Writer.WriteAsync(CreateTrade(id, now.AddSeconds(id)), token);
            }

            await checkpointEntered.Task.WaitAsync(token);
            foreach (var id in Enumerable.Range(12, 4))
            {
                await source.Writer.WriteAsync(CreateTrade(id, now.AddSeconds(id)), token);
            }

            var backpressuredWrite = source.Writer.WriteAsync(CreateTrade(16, now.AddSeconds(16)), token);
            Assert.False(backpressuredWrite.IsCompleted);
            releaseCheckpoint.TrySetResult();
            await backpressuredWrite;
            await source.Writer.WriteAsync(CreateTrade(17, now.AddSeconds(17)), token);
            await WaitForCheckpoint(16);

            // Each wave exceeds both ingestion channel capacities. A checkpoint acknowledgment proves durable progress.
            for (var wave = 0; wave < 64; wave++)
            {
                foreach (var id in Enumerable.Range(18 + wave * 3, 3))
                {
                    await source.Writer.WriteAsync(CreateTrade(id, now.AddSeconds(id)), token);
                }

                await WaitForCheckpoint(19 + wave * 3);
                Assert.Equal(1, await lifecycle.TrackAppendedTrades([], token));
                Assert.Equal(14 + wave * 3, (await TradeJsonlFile.ReadTrades(scratch, token)).Count);
                Assert.False(healingToken.IsCancellationRequested);
                Assert.False(dispatched.Task.IsCompleted);
            }

            var lastId = 209;
            if (restartWhileBlocked)
            {
                await service.StopAsync(token).WaitAsync(token);
                Assert.True(service.ExecuteTask!.IsCompletedSuccessfully);
                Assert.True(healingToken.IsCancellationRequested);
                Assert.Equal(0, await lifecycle.TrackAppendedTrades([], token));
                Assert.Equal(208, stats.GetSnapshot().TradesReceived);
                Assert.Equal(Enumerable.Range(6, 204).Select(id => CreateTrade(id, now.AddSeconds(id))), await TradeJsonlFile.ReadTrades(scratch, token));
                Assert.True(File.Exists(pending));

                // Use a fresh orchestration and lifecycle, not the canceled worker or its in-memory state.
                lifecycle = CreateLifecycle(root, healer.Object, dispatcher.Object, clock: clock.Object);
                source = Channel.CreateBounded<TradeInfo>(1);
                checkpoints = Channel.CreateUnbounded<byte>();
                restartedService = CreateService(lifecycle, source, checkpoints, out _, startup,
                    count => checkpointCounts.Writer.TryWrite(count));
                await restartedService.StartAsync(token);
                healingToken = await healing.Reader.ReadAsync(token);
                Assert.Empty(dispatcher.Invocations);
                foreach (var id in Enumerable.Range(210, 4))
                {
                    await source.Writer.WriteAsync(CreateTrade(id, now.AddSeconds(id)), token);
                }

                await WaitForCheckpoint(4);
                lastId = 213;
            }

            Assert.Equal(Enumerable.Range(6, lastId - 6).Select(id => CreateTrade(id, now.AddSeconds(id))), await TradeJsonlFile.ReadTrades(scratch, token));
            Assert.Equal(1, await lifecycle.TrackAppendedTrades([], token));
            Assert.False(healingToken.IsCancellationRequested);
            Assert.Single(Directory.EnumerateFiles(Path.GetDirectoryName(scratch)!, "*.pending.jsonl"));
            releaseHealing.TrySetResult();
            var finalized = await dispatched.Task.WaitAsync(token);
            await (restartedService ?? service).StopAsync(token).WaitAsync(token);
            Assert.True((restartedService ?? service).ExecuteTask!.IsCompletedSuccessfully);
            var recorded = (await TradeJsonlFile.ReadTrades(finalized, token)).Concat(await TradeJsonlFile.ReadTrades(scratch, token)).ToArray();
            Assert.Equal(Enumerable.Range(1, lastId).Select(id => id.ToString(System.Globalization.CultureInfo.InvariantCulture)),
                recorded.Select(trade => trade.Key.TradeId));
            Assert.Equal(lastId, recorded.Select(trade => trade.Key).Distinct().Count());
            Assert.Equal(recorded.OrderBy(trade => trade.Timestamp), recorded);
            Assert.Equal(0, await lifecycle.TrackAppendedTrades([], token));
            Assert.Single(dispatcher.Invocations);
            healer.Verify(value => value.Heal(It.IsAny<TradeGapHealRequest>(), It.IsAny<CancellationToken>()),
                Times.Exactly(restartWhileBlocked ? 2 : 1));
        }
        finally
        {
            releaseCheckpoint.TrySetResult();
            if (restartedService is not null)
            {
                await restartedService.StopAsync(CancellationToken.None).WaitAsync(Timeout, TestContext.Current.CancellationToken);
                restartedService.Dispose();
            }

            await service.StopAsync(CancellationToken.None).WaitAsync(Timeout, TestContext.Current.CancellationToken);
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task RepeatedCheckpointsAndRolloversQueueEachDayOnceOnDisk()
    {
        var root = CreateRoot();
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var token = cancellation.Token;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatches = Channel.CreateUnbounded<DateOnly>();
        var healer = new Mock<ITradeGapHealer>();
        healer.Setup(value => value.Heal(It.IsAny<TradeGapHealRequest>(), It.IsAny<CancellationToken>()))
            .Returns(async (TradeGapHealRequest request, CancellationToken cancellationToken) =>
            {
                entered.TrySetResult();
                await release.Task.WaitAsync(cancellationToken);
                return NoChange(request);
            });
        var dispatcher = new Mock<ITradeFinalizedFileDispatcher>();
        dispatcher.Setup(value => value.DispatchAsync(Exchange, Symbol, It.IsAny<DateOnly>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<ExchangeId, Instrument, DateOnly, string, CancellationToken>((exchange, symbol, date, path, ct) => dispatches.Writer.TryWrite(date))
            .Returns(ValueTask.CompletedTask);
        var lifecycle = CreateLifecycle(root, healer.Object, dispatcher.Object);
        var worker = lifecycle.RunFinalizedFiles(Exchange, [Symbol], token);
        try
        {
            await lifecycle.TrackAppendedTrades([CreateTrade(1, Midnight.AddSeconds(-2)), CreateTrade(3, Midnight.AddSeconds(-1)),
                CreateTrade(4, Midnight), CreateTrade(6, Midnight.AddSeconds(1)), CreateTrade(7, Midnight.AddDays(1)),
                CreateTrade(8, Midnight.AddDays(1).AddSeconds(1))], token);
            await lifecycle.CheckpointActive(token).AsTask().WaitAsync(Timeout, token);
            await entered.Task.WaitAsync(Timeout, token);
            for (var index = 0; index < 32; index++)
            {
                await lifecycle.CheckpointActive(token).AsTask().WaitAsync(Timeout, token);
            }

            Assert.Equal(2, Directory.EnumerateFiles(Path.GetDirectoryName(TradeLocalDailyFilePath.BuildScratch(root, Exchange, Symbol))!, "*.pending.jsonl").Count());
            Assert.Equal(1, await lifecycle.TrackAppendedTrades([], token));
            healer.Verify(value => value.Heal(It.IsAny<TradeGapHealRequest>(), It.IsAny<CancellationToken>()), Times.Once);
            Assert.Empty(dispatcher.Invocations);

            // Replayed identities from the pending day can be checked while healing remains blocked.
            await lifecycle.TrackAppendedTrades([CreateTrade(1, Midnight.AddSeconds(-2)), CreateTrade(9, Midnight.AddDays(1).AddSeconds(2))], token);
            await lifecycle.CheckpointActive(token).AsTask().WaitAsync(Timeout, token);
            release.TrySetResult();
            var dates = new[] { await dispatches.Reader.ReadAsync(token).AsTask().WaitAsync(Timeout, token),
                await dispatches.Reader.ReadAsync(token).AsTask().WaitAsync(Timeout, token) };
            Assert.Equal(2, dates.Distinct().Count());
            healer.Verify(value => value.Heal(It.IsAny<TradeGapHealRequest>(), It.IsAny<CancellationToken>()), Times.Exactly(2));
            Assert.Empty(Directory.EnumerateFiles(Path.GetDirectoryName(TradeLocalDailyFilePath.BuildScratch(root, Exchange, Symbol))!, "*.pending.jsonl"));
        }
        finally
        {
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => worker.WaitAsync(Timeout, TestContext.Current.CancellationToken));
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task RestartDiscoversInterruptedWorkAndReportsHealingFailureAsPartial()
    {
        var root = CreateRoot();
        var token = TestContext.Current.CancellationToken;
        var date = DateOnly.FromDateTime(Midnight.AddDays(-1).UtcDateTime);
        var pending = TradeLocalDailyFilePath.BuildPending(root, Exchange, Symbol, date);
        var original = new[] { CreateTrade(1, Midnight.AddSeconds(-2)), CreateTrade(3, Midnight.AddSeconds(-1)) };
        var failure = new IOException("Historical fetch unavailable");
        var healer = new Mock<ITradeGapHealer>();
        healer.Setup(value => value.Heal(It.IsAny<TradeGapHealRequest>(), It.IsAny<CancellationToken>())).Throws(failure);
        var log = new Mock<ILogMachina<TradeScratchCheckpointLifecycle>>();
        var published = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatcher = new Mock<ITradeFinalizedFileDispatcher>();
        dispatcher.Setup(value => value.DispatchAsync(Exchange, Symbol, date, It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<ExchangeId, Instrument, DateOnly, string, CancellationToken>((exchange, symbol, day, path, ct) => published.TrySetResult(path))
            .Returns(ValueTask.CompletedTask);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(token);
        await TradeJsonlFile.AppendTrades(pending, original, token);
        var lifecycle = CreateLifecycle(root, healer.Object, dispatcher.Object, log.Object);
        var worker = lifecycle.RunFinalizedFiles(Exchange, [Symbol], cancellation.Token);
        try
        {
            var path = await published.Task.WaitAsync(Timeout, token);
            Assert.Equal(TradeLocalDailyFilePath.BuildPartial(root, Exchange, Symbol, date), path);
            Assert.Equal(original, await TradeJsonlFile.ReadTrades(path, token));
            Assert.False(File.Exists(pending));
            Assert.False(File.Exists(TradeLocalDailyFilePath.Build(root, Exchange, Symbol, date)));
            log.Verify(value => value.Error(failure), Times.Once);
            log.Verify(value => value.Warn(It.Is<string>(message => message.Contains("healing incomplete", StringComparison.Ordinal))), Times.Once);
        }
        finally
        {
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => worker.WaitAsync(Timeout, token));
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task CanceledStreamingRepairPreservesPendingFileAndResumesOnRestart()
    {
        var root = CreateRoot();
        var token = TestContext.Current.CancellationToken;
        var date = DateOnly.FromDateTime(Midnight.AddDays(-1).UtcDateTime);
        var pending = TradeLocalDailyFilePath.BuildPending(root, Exchange, Symbol, date);
        var original = new[] { CreateTrade(1, Midnight.AddSeconds(-3)), CreateTrade(3, Midnight.AddSeconds(-1)) };
        var missing = CreateTrade(2, Midnight.AddSeconds(-2));
        var staged = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var fetch = new Mock<ITradeGapFetchClient>();
        fetch.Setup(value => value.Fetch(Symbol, 2, 2, It.IsAny<ITradeGapFetchedPageSink>(), It.IsAny<ITradeGapProgressReporter?>(),
                It.IsAny<CancellationToken>()))
            .Returns(async (Instrument symbol, long first, long last, ITradeGapFetchedPageSink sink,
                ITradeGapProgressReporter? progress, CancellationToken ct) =>
            {
                await sink.AcceptPage([missing], ct);
                staged.TrySetResult();
                await Task.Delay(System.Threading.Timeout.InfiniteTimeSpan, ct);
            });
        await TradeJsonlFile.AppendTrades(pending, original, token);
        Assert.Empty(TradeLocalDailyFilePath.DiscoverCompleted(root, Exchange, Symbol));
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(token);
        var lifecycle = CreateLifecycle(root, new LocalFileTradeGapHealer(fetch.Object, Mock.Of<ILogMachina<LocalFileTradeGapHealer>>()));
        var worker = lifecycle.RunFinalizedFiles(Exchange, [Symbol], cancellation.Token);
        try
        {
            await staged.Task.WaitAsync(Timeout, token);
        }
        finally
        {
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => worker.WaitAsync(Timeout, token));
        }

        Assert.Equal(original, await TradeJsonlFile.ReadTrades(pending, token));
        var published = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatcher = new Mock<ITradeFinalizedFileDispatcher>();
        dispatcher.Setup(value => value.DispatchAsync(Exchange, Symbol, date, It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<ExchangeId, Instrument, DateOnly, string, CancellationToken>((exchange, symbol, day, path, ct) => published.TrySetResult(path))
            .Returns(ValueTask.CompletedTask);
        fetch.Setup(value => value.Fetch(Symbol, 2, 2, It.IsAny<ITradeGapFetchedPageSink>(), It.IsAny<ITradeGapProgressReporter?>(),
                It.IsAny<CancellationToken>()))
            .Returns((Instrument symbol, long first, long last, ITradeGapFetchedPageSink sink,
                ITradeGapProgressReporter? progress, CancellationToken ct) => sink.AcceptPage([missing], ct));
        using var restartCancellation = CancellationTokenSource.CreateLinkedTokenSource(token);
        var restarted = CreateLifecycle(root, new LocalFileTradeGapHealer(fetch.Object, Mock.Of<ILogMachina<LocalFileTradeGapHealer>>()), dispatcher.Object);
        var restartedWorker = restarted.RunFinalizedFiles(Exchange, [Symbol], restartCancellation.Token);
        try
        {
            var path = await published.Task.WaitAsync(Timeout, token);
            Assert.Equal(TradeLocalDailyFilePath.Build(root, Exchange, Symbol, date), path);
            Assert.Equal([original[0], missing, original[1]], await TradeJsonlFile.ReadTrades(path, token));
            Assert.False(File.Exists(pending));
        }
        finally
        {
            restartCancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => restartedWorker.WaitAsync(Timeout, token));
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task ConflictingPendingAndCompletedFilesFailWithoutModification()
    {
        var root = CreateRoot();
        var token = TestContext.Current.CancellationToken;
        var date = DateOnly.FromDateTime(Midnight.AddDays(-1).UtcDateTime);
        var pending = TradeLocalDailyFilePath.BuildPending(root, Exchange, Symbol, date);
        var complete = TradeLocalDailyFilePath.Build(root, Exchange, Symbol, date);
        var trade = CreateTrade(1, Midnight.AddSeconds(-1));
        try
        {
            await TradeJsonlFile.AppendTrades(pending, [trade], token);
            await TradeJsonlFile.AppendTrades(complete, [trade], token);
            var healer = new Mock<ITradeGapHealer>(MockBehavior.Strict);
            var lifecycle = CreateLifecycle(root, healer.Object);
            await Assert.ThrowsAsync<InvalidOperationException>(() => lifecycle.RunFinalizedFiles(Exchange, [Symbol], token));
            Assert.Equal([trade], await TradeJsonlFile.ReadTrades(pending, token));
            Assert.Equal([trade], await TradeJsonlFile.ReadTrades(complete, token));
            healer.VerifyNoOtherCalls();
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task ReplayAfterBackgroundUploadDeletionCannotPolluteTheActiveUtcDay()
    {
        var root = CreateRoot();
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(Timeout);
        var token = deadline.Token;
        var deleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var uploader = new Mock<IS3ObjectUploader>();
        uploader.Setup(value => value.UploadFileAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        var sinkLog = new Mock<ILogMachina<TradeSinkS3Simple>>();
        sinkLog.Setup(value => value.Info(It.IsAny<string>())).Callback<string>(message =>
        {
            if (message.StartsWith("Trade S3 local delete after upload:", StringComparison.Ordinal))
            {
                deleted.TrySetResult();
            }
        });
        var sink = new TradeSinkS3Simple(new TradeSinkS3SimpleOptions("test-bucket", "test", root, TimeSpan.FromHours(1)),
            uploader.Object, sinkLog.Object);
        var fetch = new Mock<ITradeGapFetchClient>();
        var healer = new LocalFileTradeGapHealer(fetch.Object, Mock.Of<ILogMachina<LocalFileTradeGapHealer>>());
        var lifecycle = CreateLifecycle(root, healer, sink);
        using var workerCancellation = CancellationTokenSource.CreateLinkedTokenSource(token);
        var worker = lifecycle.RunFinalizedFiles(Exchange, [Symbol], workerCancellation.Token);
        try
        {
            var oldTrade = CreateTrade(1, Midnight.AddSeconds(-1));
            var activeTrade = CreateTrade(2, Midnight);
            await lifecycle.TrackAppendedTrades([oldTrade, activeTrade], token);
            await lifecycle.FlushOnShutdown(token);
            await deleted.Task.WaitAsync(token);
            Assert.Empty(TradeLocalDailyFilePath.DiscoverCompleted(root, Exchange, Symbol));
            await lifecycle.TrackAppendedTrades([oldTrade, CreateTrade(3, Midnight.AddSeconds(1))], token);
            await Assert.ThrowsAsync<InvalidOperationException>(() => lifecycle.FlushOnShutdown(token).AsTask());
            Assert.Equal([activeTrade], await TradeJsonlFile.ReadTrades(TradeLocalDailyFilePath.BuildScratch(root, Exchange, Symbol), token));
            Assert.Equal(2, await lifecycle.TrackAppendedTrades([], token));
        }
        finally
        {
            workerCancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => worker.WaitAsync(token));
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task BackgroundDispatchFailureFaultsHostAfterPersistingLiveTrades()
    {
        var root = CreateRoot();
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(Timeout);
        var token = deadline.Token;
        var healer = new Mock<ITradeGapHealer>();
        healer.Setup(value => value.Heal(It.IsAny<TradeGapHealRequest>(), It.IsAny<CancellationToken>()))
            .Returns((TradeGapHealRequest request, CancellationToken ct) => ValueTask.FromResult(NoChange(request)));
        var failure = new IOException("Finalized dispatch unavailable");
        var dispatcher = new Mock<ITradeFinalizedFileDispatcher>();
        dispatcher.Setup(value => value.DispatchAsync(It.IsAny<ExchangeId>(), It.IsAny<Instrument>(), It.IsAny<DateOnly>(),
            It.IsAny<string>(), It.IsAny<CancellationToken>())).Throws(failure);
        var lifecycle = CreateLifecycle(root, healer.Object, dispatcher.Object);
        var source = Channel.CreateBounded<TradeInfo>(1);
        using var service = CreateService(lifecycle, source, Channel.CreateUnbounded<byte>(), out _);
        try
        {
            await service.StartAsync(token);
            await SeedRollover(source.Writer, token);
            Assert.Same(failure, await Assert.ThrowsAsync<IOException>(() => service.ExecuteTask!.WaitAsync(token)));
            Assert.Same(failure, await Assert.ThrowsAsync<IOException>(() => service.StopAsync(token)));
            Assert.Equal(["4", "5"], (await TradeJsonlFile.ReadTrades(TradeLocalDailyFilePath.BuildScratch(root, Exchange, Symbol), token))
                .Select(trade => trade.Key.TradeId));
            var partial = TradeLocalDailyFilePath.BuildPartial(root, Exchange, Symbol, DateOnly.FromDateTime(Midnight.AddDays(-1).UtcDateTime));
            Assert.Equal(["1", "3"], (await TradeJsonlFile.ReadTrades(partial, token)).Select(trade => trade.Key.TradeId));
        }
        finally
        {
            try
            {
                await service.StopAsync(token);
            }
            catch (IOException)
            {
            }

            ProjectArtifacts.DeleteDirectory(root);
        }
    }
}
