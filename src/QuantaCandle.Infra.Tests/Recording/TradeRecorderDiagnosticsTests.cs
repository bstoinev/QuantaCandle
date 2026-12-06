using System.Text.Json;

using LogMachina;

using Moq;

using QuantaCandle.Core;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Pipeline;
using QuantaCandle.Infra.Recording;

namespace QuantaCandle.Infra.Tests.Recording;

/// <summary>
/// Verifies event-only diagnostics, durable counters, UTC rotation, and failure isolation.
/// </summary>
public sealed class TradeRecorderDiagnosticsTests
{
    private static TradeInfo CreateTrade(string id, DateTimeOffset timestamp) =>
        new(new TradeKey(new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"), id), timestamp, 1m, 1m, false);

    private static string CreateRoot()
    {
        var result = Path.Combine(Path.GetTempPath(), "QuantaCandle.Diagnostics.Tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(result);
        return result;
    }

    private static TradeRecorderDiagnostics CreateDiagnostics(string root, bool enabled, TradePipelineStats stats, Func<DateTimeOffset> utcNow,
        ILogMachina<TradeRecorderDiagnostics>? log = null)
    {
        var clock = new Mock<IClock>();
        clock.SetupGet(value => value.UtcNow).Returns(utcNow);
        var result = new TradeRecorderDiagnostics(enabled, root, clock.Object, stats, log ?? Mock.Of<ILogMachina<TradeRecorderDiagnostics>>());
        return result;
    }

    private static TradeScratchCheckpointLifecycle CreateLifecycle(string root, TradeRecorderDiagnostics diagnostics) =>
        new(Mock.Of<IClock>(), root, new TradeSinkNull(), new TradeSinkNull(), new InMemoryIngestionStateStore(),
            null, null, null, Mock.Of<ILogMachina<TradeScratchCheckpointLifecycle>>(), diagnostics);

    private static async Task<JsonElement[]> ReadEvents(string root, DateTimeOffset timestamp)
    {
        var path = Path.Combine(root, "diagnostics", $"{timestamp.UtcDateTime:yyyy-MM-dd}.jsonl");
        var lines = await File.ReadAllLinesAsync(path, TestContext.Current.CancellationToken);
        var result = lines.Select(line => JsonSerializer.Deserialize<JsonElement>(line)).ToArray();
        return result;
    }

    [Fact]
    public async Task ConcurrentEventsRemainSeparateValidJsonlRecords()
    {
        var root = CreateRoot();
        try
        {
            var now = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            var diagnostics = CreateDiagnostics(root, true, new TradePipelineStats(), () => now);
            await Task.WhenAll(Enumerable.Range(1, 32).Select(index => Task.Run(() => diagnostics.Write("CONNECTED", new { index }),
                TestContext.Current.CancellationToken)));
            var records = await ReadEvents(root, now);
            Assert.Equal(32, records.Length);
            Assert.Equal(32, records.Select(record => record.GetProperty("details").GetProperty("index").GetInt32()).Distinct().Count());
        }
        finally
        {
            Directory.Delete(root, true);
        }
    }

    [Fact]
    public async Task AcceptedRestartReplayIsDurableWithoutBeingCountedAsANewAppend()
    {
        var root = CreateRoot();
        try
        {
            var now = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            var trade = CreateTrade("1", now);
            var scratch = TradeLocalDailyFilePath.BuildScratch(root, trade.Key.Exchange, trade.Key.Symbol);
            await TradeJsonlFile.AppendTrades(scratch, [trade], TestContext.Current.CancellationToken);
            var stats = new TradePipelineStats();
            stats.OnTradeReceived(now);
            stats.OnBatchFlushed(1);
            var diagnostics = CreateDiagnostics(root, true, stats, () => now);
            var lifecycle = CreateLifecycle(root, diagnostics);
            await lifecycle.TrackAppendedTrades([trade], TestContext.Current.CancellationToken);
            await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
            var record = Assert.Single(await ReadEvents(root, now));
            Assert.Equal(1, record.GetProperty("totalDurablyPersistedTrades").GetInt64());
            Assert.Equal(0, record.GetProperty("newlyPersistedTrades").GetInt64());
            Assert.Equal(0, record.GetProperty("details").GetProperty("tradesAppended").GetInt64());
            Assert.Equal(0, record.GetProperty("details").GetProperty("pendingTrades").GetInt64());
        }
        finally
        {
            Directory.Delete(root, true);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HostedServiceEmitsStartupAndTerminalEvents(bool failStartup)
    {
        var root = CreateRoot();
        try
        {
            var now = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            var stats = new TradePipelineStats();
            var diagnostics = CreateDiagnostics(root, true, stats, () => now);
            var options = new QuantaCandle.Infra.Options.CollectorOptions(["BTC-USDT"], 10, 10, TimeSpan.FromHours(1), TimeSpan.FromHours(1));
            var source = new Mock<ITradeSource>();
            source.SetupGet(value => value.Exchange).Returns(new ExchangeId("Stub"));
            source.Setup(value => value.GetLiveTrades(It.IsAny<Instrument>(), It.IsAny<CancellationToken>())).Returns(OneTrade());
            var startup = new Mock<ITradeRecorderStartupTask>();
            if (failStartup)
            {
                startup.Setup(value => value.Run(It.IsAny<ExchangeId>(), It.IsAny<IReadOnlyList<Instrument>>(), It.IsAny<CancellationToken>()))
                    .Throws(new IOException("Startup failed"));
            }

            var worker = new TradeIngestWorker(new InMemoryIngestionStateStore(), new CheckpointSignal(), CreateLifecycle(root, diagnostics),
                new TradeCheckpointTriggerOptions(100), new InMemoryTradeDeduplicator(options), stats, Mock.Of<ILogMachina<TradeIngestWorker>>());
            using var service = new TradeCollectorHostedService(options, new QuantaCandle.Infra.Options.RetryOptions(TimeSpan.FromMilliseconds(1), TimeSpan.FromSeconds(1)),
                source.Object, startup.Object, worker, Mock.Of<ILogMachina<TradeCollectorHostedService>>(), diagnostics);
            await service.StartAsync(TestContext.Current.CancellationToken);
            if (failStartup)
            {
                await Assert.ThrowsAsync<IOException>(() => service.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken));
            }
            else
            {
                await service.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
            }

            var events = (await ReadEvents(root, now)).Select(record => record.GetProperty("eventName").GetString()).ToArray();
            Assert.Equal(failStartup
                ? ["STARTUP", "SHUTDOWN_FAILED", "FATAL_ERROR"]
                : new[] { "STARTUP", "CONNECTED", "CHECKPOINT_COMPLETED", "SHUTDOWN_COMPLETED" }, events);

            async IAsyncEnumerable<TradeInfo> OneTrade()
            {
                await Task.CompletedTask;
                yield return CreateTrade("1", now);
            }
        }
        finally
        {
            Directory.Delete(root, true);
        }
    }

    [Fact]
    public async Task FinalizedFileCollisionEmitsRolloverFailure()
    {
        var root = CreateRoot();
        try
        {
            var now = new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero);
            var diagnostics = CreateDiagnostics(root, true, new TradePipelineStats(), () => now);
            var lifecycle = CreateLifecycle(root, diagnostics);
            await lifecycle.TrackAppendedTrades([CreateTrade("1", now), CreateTrade("2", now.AddSeconds(1))], TestContext.Current.CancellationToken);
            await lifecycle.CheckpointActive(TestContext.Current.CancellationToken);
            var finalized = TradeLocalDailyFilePath.Build(root, new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"), new DateOnly(2026, 3, 12));
            await File.WriteAllTextAsync(finalized, "existing", TestContext.Current.CancellationToken);
            await Assert.ThrowsAsync<InvalidOperationException>(() => lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken).AsTask());
            var records = await ReadEvents(root, now);
            Assert.Contains(records, record => record.GetProperty("eventName").GetString() == "ROLLOVER_FAILED");
        }
        finally
        {
            Directory.Delete(root, true);
        }
    }

    [Fact]
    public void DisabledDiagnosticsDoesNotCreateFilesOrCaptureMemory()
    {
        var root = CreateRoot();
        try
        {
            var diagnostics = CreateDiagnostics(root, false, new TradePipelineStats(), () => DateTimeOffset.UtcNow);
            diagnostics.Write("STARTUP");
            diagnostics.RecordDurableAppend(100, 1000);
            diagnostics.CompleteCheckpoint(null, 0, null, null);
            Assert.Null(diagnostics.Capture());
            Assert.False(Directory.Exists(Path.Combine(root, "diagnostics")));
        }
        finally
        {
            Directory.Delete(root, true);
        }
    }

    [Fact]
    public async Task JsonlAppendsAcrossInstancesRotatesByUtcAndAllowsReaders()
    {
        var root = CreateRoot();
        try
        {
            var now = new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero);
            var stats = new TradePipelineStats();
            var diagnostics = CreateDiagnostics(root, true, stats, () => now);
            diagnostics.Write("STARTUP");
            var path = Path.Combine(root, "diagnostics", "2026-03-12.jsonl");
            using (var reader = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite))
            {
                diagnostics.Write("CONNECTED", new { instrument = "BTC-USDT" });
            }

            var restarted = CreateDiagnostics(root, true, stats, () => now);
            restarted.Write("STARTUP");
            Assert.Equal(3, (await ReadEvents(root, now)).Length);
            now = now.AddSeconds(1).ToOffset(TimeSpan.FromHours(-5));
            diagnostics.Write("RECONNECTED");
            var record = Assert.Single(await ReadEvents(root, now));
            Assert.Equal("RECONNECTED", record.GetProperty("eventName").GetString());
            Assert.Equal(TimeSpan.Zero, record.GetProperty("timestampUtc").GetDateTimeOffset().Offset);
            Assert.True(record.GetProperty("memory").GetProperty("workingSetMb").GetDouble() > 0);
            Assert.Equal(3, record.GetProperty("gcCollectionDeltas").EnumerateObject().Count());
            Assert.True(record.GetProperty("gcCollectionDeltas").GetProperty("gen0").GetInt32() >= 0);
        }
        finally
        {
            Directory.Delete(root, true);
        }
    }

    [Fact]
    public async Task CheckpointCountersSeparateAcceptedBufferedAndDurableTradesWithoutRetryDoubleCounting()
    {
        var root = CreateRoot();
        try
        {
            var now = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            var stats = new TradePipelineStats();
            var diagnostics = CreateDiagnostics(root, true, stats, () => now);
            var lifecycle = CreateLifecycle(root, diagnostics);
            foreach (var trade in Enumerable.Range(1, 3).Select(index => CreateTrade(index.ToString(), now.AddSeconds(index))))
            {
                stats.OnTradeReceived(trade.Timestamp);
            }

            stats.OnBatchFlushed(3);
            await lifecycle.TrackAppendedTrades(Enumerable.Range(1, 3).Select(index => CreateTrade(index.ToString(), now.AddSeconds(index))).ToArray(),
                TestContext.Current.CancellationToken);
            await lifecycle.CheckpointActive(TestContext.Current.CancellationToken);
            var checkpoint = Assert.Single(await ReadEvents(root, now));
            Assert.Equal(3, checkpoint.GetProperty("totalAcceptedTrades").GetInt64());
            Assert.Equal(2, checkpoint.GetProperty("totalDurablyPersistedTrades").GetInt64());
            var details = checkpoint.GetProperty("details");
            Assert.Equal(1, details.GetProperty("pendingTrades").GetInt64());
            Assert.Equal(2, details.GetProperty("tradesAppended").GetInt64());
            Assert.True(details.GetProperty("bytesAppended").GetInt64() > 0);
            Assert.True(details.GetProperty("durationMs").GetDouble() >= 0);
            Assert.True(details.TryGetProperty("before", out _));
            Assert.True(details.TryGetProperty("after", out _));
            await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
            await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
            var final = (await ReadEvents(root, now))[^1];
            Assert.Equal(3, final.GetProperty("totalDurablyPersistedTrades").GetInt64());
            Assert.Equal(0, final.GetProperty("details").GetProperty("tradesAppended").GetInt64());
            Assert.Equal(0, final.GetProperty("details").GetProperty("pendingTrades").GetInt64());
        }
        finally
        {
            Directory.Delete(root, true);
        }
    }

    [Fact]
    public async Task DiagnosticFileFailureDoesNotInterruptTradePersistence()
    {
        var root = CreateRoot();
        try
        {
            await File.WriteAllTextAsync(Path.Combine(root, "diagnostics"), "blocked", TestContext.Current.CancellationToken);
            var log = new Mock<ILogMachina<TradeRecorderDiagnostics>>();
            var diagnostics = CreateDiagnostics(root, true, new TradePipelineStats(), () => DateTimeOffset.UtcNow, log.Object);
            diagnostics.Write("STARTUP");
            var lifecycle = CreateLifecycle(root, diagnostics);
            await lifecycle.TrackAppendedTrades([CreateTrade("1", DateTimeOffset.UtcNow)], TestContext.Current.CancellationToken);
            await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
            var path = TradeLocalDailyFilePath.BuildScratch(root, new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"));
            Assert.Single(await TradeJsonlFile.ReadTrades(path, TestContext.Current.CancellationToken));
            log.Verify(value => value.Warn(It.Is<string>(message => message.Contains("diagnostics could not be written"))), Times.AtLeastOnce);
            log.Verify(value => value.Error(It.IsAny<Exception>()), Times.AtLeastOnce);
            log.Verify(value => value.Debug(It.Is<string>(message => message.Contains("outputDirectory=" + root))), Times.AtLeastOnce);
        }
        finally
        {
            Directory.Delete(root, true);
        }
    }

    [Fact]
    public async Task RolloverAndCheckpointFailuresIncludeErrorDetails()
    {
        var root = CreateRoot();
        try
        {
            var now = new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero);
            var diagnostics = CreateDiagnostics(root, true, new TradePipelineStats(), () => now);
            var lifecycle = CreateLifecycle(root, diagnostics);
            await lifecycle.TrackAppendedTrades([CreateTrade("1", now), CreateTrade("2", now.AddSeconds(1))], TestContext.Current.CancellationToken);
            await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
            var completed = (await ReadEvents(root, now)).Single(record => record.GetProperty("eventName").GetString() == "ROLLOVER_COMPLETED");
            Assert.True(completed.GetProperty("details").GetProperty("finalizedSizeBytes").GetInt64() > 0);
            Assert.Equal("notConfigured", completed.GetProperty("details").GetProperty("healingOutcome").GetString());

            var scratch = TradeLocalDailyFilePath.BuildScratch(root, new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"));
            using (var locked = new FileStream(scratch, FileMode.Open, FileAccess.ReadWrite, FileShare.None))
            {
                await lifecycle.TrackAppendedTrades([CreateTrade("3", now.AddSeconds(2))], TestContext.Current.CancellationToken);
                await Assert.ThrowsAsync<IOException>(() => lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken).AsTask());
            }

            var failed = (await ReadEvents(root, now))[^1];
            Assert.Equal("CHECKPOINT_FAILED", failed.GetProperty("eventName").GetString());
            Assert.Equal("System.IO.IOException", failed.GetProperty("error").GetProperty("type").GetString());
            Assert.Equal(2, failed.GetProperty("totalDurablyPersistedTrades").GetInt64());
        }
        finally
        {
            Directory.Delete(root, true);
        }
    }
}
