using System.Text.Json;

using LogMachina;

using Moq;

using QuantaCandle.Core;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Pipeline;
using QuantaCandle.Infra.Recording;

namespace QuantaCandle.Infra.Tests.Recording;

/// <summary>
/// Verifies serialized diagnostic events, durable counters, concurrency, and failure isolation.
/// </summary>
public sealed class TradeRecorderDiagnosticsTests
{
    private readonly Mock<ILogMachina<TradeRecorderDiagnosticEvent>> _events = new();

    private static TradeInfo CreateTrade(string id, DateTimeOffset timestamp) =>
        new(new TradeKey(new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"), id), timestamp, 1m, 1m, false);

    private static string CreateRoot()
    {
        var result = ProjectArtifacts.CreateDirectory("QuantaCandle.Diagnostics.Tests-").FullName;
        Directory.CreateDirectory(result);
        return result;
    }

    private TradeRecorderDiagnostics CreateDiagnostics(bool enabled, TradePipelineStats stats, Func<DateTimeOffset> utcNow,
        ILogMachina<TradeRecorderDiagnostics>? log = null)
    {
        var clock = new Mock<IClock>();
        clock.SetupGet(value => value.UtcNow).Returns(utcNow);
        var result = new TradeRecorderDiagnostics(enabled, clock.Object, stats, log ?? Mock.Of<ILogMachina<TradeRecorderDiagnostics>>(), _events.Object);
        return result;
    }

    private static TradeScratchCheckpointLifecycle CreateLifecycle(string root, TradeRecorderDiagnostics diagnostics) =>
        new(Mock.Of<IClock>(), root, new TradeSinkNull(), new TradeSinkNull(), new InMemoryIngestionStateStore(),
            null, null, null, Mock.Of<ILogMachina<TradeScratchCheckpointLifecycle>>(), diagnostics);

    private JsonElement[] ReadEvents()
    {
        var result = _events.Invocations.Select(invocation =>
        {
            Assert.Equal(nameof(ILogMachina.Debug), invocation.Method.Name);
            var message = Assert.IsType<string>(Assert.Single(invocation.Arguments));
            Assert.DoesNotContain("\n", message);
            Assert.DoesNotContain("\r", message);
            return JsonSerializer.Deserialize<JsonElement>(message);
        }).ToArray();
        return result;
    }

    [Fact]
    public async Task ConcurrentEventsRemainSeparateValidJsonlRecords()
    {
        var root = CreateRoot();
        try
        {
            var now = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            var diagnostics = CreateDiagnostics(true, new TradePipelineStats(), () => now);
            await Task.WhenAll(Enumerable.Range(1, 32).Select(index => Task.Run(() => diagnostics.Write("CONNECTED", new { index }),
                TestContext.Current.CancellationToken)));
            var records = ReadEvents();
            Assert.Equal(32, records.Length);
            Assert.Equal(32, records.Select(record => record.GetProperty("details").GetProperty("index").GetInt32()).Distinct().Count());
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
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
            var diagnostics = CreateDiagnostics(true, stats, () => now);
            var lifecycle = CreateLifecycle(root, diagnostics);
            await lifecycle.TrackAppendedTrades([trade], TestContext.Current.CancellationToken);
            await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
            var record = Assert.Single(ReadEvents());
            Assert.Equal(1, record.GetProperty("totalDurablyPersistedTrades").GetInt64());
            Assert.Equal(0, record.GetProperty("newlyPersistedTrades").GetInt64());
            Assert.Equal(0, record.GetProperty("details").GetProperty("tradesAppended").GetInt64());
            Assert.Equal(0, record.GetProperty("details").GetProperty("pendingTrades").GetInt64());
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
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
            var diagnostics = CreateDiagnostics(true, stats, () => now);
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

            var events = ReadEvents().Select(record => record.GetProperty("eventName").GetString()).ToArray();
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
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task FinalizedFileCollisionEmitsRolloverFailure()
    {
        var root = CreateRoot();
        try
        {
            var now = new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero);
            var diagnostics = CreateDiagnostics(true, new TradePipelineStats(), () => now);
            var lifecycle = CreateLifecycle(root, diagnostics);
            await lifecycle.TrackAppendedTrades([CreateTrade("1", now), CreateTrade("2", now.AddSeconds(1))], TestContext.Current.CancellationToken);
            await lifecycle.CheckpointActive(TestContext.Current.CancellationToken);
            var finalized = TradeLocalDailyFilePath.Build(root, new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"), new DateOnly(2026, 3, 12));
            await File.WriteAllTextAsync(finalized, "existing", TestContext.Current.CancellationToken);
            await Assert.ThrowsAsync<InvalidOperationException>(() => lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken).AsTask());
            var records = ReadEvents();
            Assert.Contains(records, record => record.GetProperty("eventName").GetString() == "ROLLOVER_FAILED");
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Fact]
    public void DisabledDiagnosticsDoesNotEmitEventsOrCaptureMemory()
    {
        var log = new Mock<ILogMachina<TradeRecorderDiagnostics>>(MockBehavior.Strict);
        var diagnostics = CreateDiagnostics(false, new TradePipelineStats(), () => throw new InvalidOperationException(), log.Object);
        diagnostics.Write("STARTUP");
        diagnostics.Write("SHUTDOWN_COMPLETED");
        diagnostics.RecordAlreadyDurable(100);
        diagnostics.RecordDurableAppend(100, 1000);
        diagnostics.CompleteCheckpoint(null, 0, null, null);
        Assert.Null(diagnostics.Capture());
        _events.VerifyNoOtherCalls();
        log.VerifyNoOtherCalls();
    }

    [Theory]
    [InlineData("STARTUP")]
    [InlineData("CONNECTED")]
    [InlineData("RECONNECTED")]
    [InlineData("CHECKPOINT_COMPLETED")]
    [InlineData("CHECKPOINT_FAILED")]
    [InlineData("ROLLOVER_COMPLETED")]
    [InlineData("ROLLOVER_FAILED")]
    [InlineData("ROLLOVER_INTERRUPTED")]
    [InlineData("SHUTDOWN_COMPLETED")]
    [InlineData("SHUTDOWN_FAILED")]
    [InlineData("FATAL_ERROR")]
    public void EachEventPreservesJsonSchemaAndUtcMeasurements(string eventName)
    {
        var now = new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.FromHours(-5));
        var stats = new TradePipelineStats();
        stats.OnTradeReceived(now);
        stats.OnTradeReceived(now);
        stats.OnTradeReceived(now);
        stats.OnTradeReceived(now);
        stats.OnDuplicateDropped();
        var diagnostics = CreateDiagnostics(true, stats, () => now);
        diagnostics.RecordAlreadyDurable(1);
        diagnostics.RecordDurableAppend(2, 123);
        var error = new IOException("Line one\nLine two");
        diagnostics.Write(eventName, new { instrument = "BTC-USDT", note = "Line one\nLine two" }, error);
        var record = Assert.Single(ReadEvents());
        Assert.Equal(new[] { "timestampUtc", "eventName", "uptimeSeconds", "totalAcceptedTrades", "totalDurablyPersistedTrades",
            "newlyPersistedTrades", "persistenceScope", "memory", "gcCollectionDeltas", "details", "error" },
            record.EnumerateObject().Select(property => property.Name));
        Assert.Equal(eventName, record.GetProperty("eventName").GetString());
        Assert.Equal(now.ToUniversalTime(), record.GetProperty("timestampUtc").GetDateTimeOffset());
        Assert.Equal(TimeSpan.Zero, record.GetProperty("timestampUtc").GetDateTimeOffset().Offset);
        Assert.True(record.GetProperty("uptimeSeconds").GetDouble() >= 0);
        Assert.Equal(3, record.GetProperty("totalAcceptedTrades").GetInt64());
        Assert.Equal(3, record.GetProperty("totalDurablyPersistedTrades").GetInt64());
        Assert.Equal(2, record.GetProperty("newlyPersistedTrades").GetInt64());
        Assert.Equal("acceptedThisRun", record.GetProperty("persistenceScope").GetString());
        var memory = record.GetProperty("memory");
        Assert.Equal(new[] { "timestamp", "workingSetMb", "privateMemoryMb", "managedHeapMb", "gen0", "gen1", "gen2", "durableTrades", "appendedBytes" },
            memory.EnumerateObject().Select(property => property.Name));
        Assert.True(memory.GetProperty("workingSetMb").GetDouble() > 0);
        Assert.True(memory.GetProperty("privateMemoryMb").GetDouble() > 0);
        Assert.True(memory.GetProperty("managedHeapMb").GetDouble() > 0);
        Assert.Equal(2, memory.GetProperty("durableTrades").GetInt64());
        Assert.Equal(123, memory.GetProperty("appendedBytes").GetInt64());
        Assert.Equal(new[] { "gen0", "gen1", "gen2" }, record.GetProperty("gcCollectionDeltas").EnumerateObject().Select(property => property.Name));
        Assert.All(record.GetProperty("gcCollectionDeltas").EnumerateObject(), property => Assert.True(property.Value.GetInt32() >= 0));
        Assert.Equal("Line one\nLine two", record.GetProperty("details").GetProperty("note").GetString());
        Assert.Equal(new[] { "type", "message", "stackTrace" }, record.GetProperty("error").EnumerateObject().Select(property => property.Name));
        Assert.Equal(typeof(IOException).FullName, record.GetProperty("error").GetProperty("type").GetString());
        Assert.Equal(error.Message, record.GetProperty("error").GetProperty("message").GetString());
        _events.Verify(value => value.Debug(It.IsAny<string>()), Times.Once);
    }

    [Fact]
    public async Task ConcurrentShutdownEventsAreEmittedExactlyOnce()
    {
        var diagnostics = CreateDiagnostics(true, new TradePipelineStats(), () => DateTimeOffset.UtcNow);
        await Task.WhenAll(Enumerable.Range(0, 32).Select(index => Task.Run(
            () => diagnostics.Write(index % 2 == 0 ? "SHUTDOWN_COMPLETED" : "SHUTDOWN_FAILED"), TestContext.Current.CancellationToken)));
        Assert.Single(ReadEvents());
    }

    [Fact]
    public void FailedShutdownEmissionCanBeRetriedWithoutDuplicatingSuccessfulEmission()
    {
        _events.SetupSequence(value => value.Debug(It.IsAny<string>())).Throws(new IOException("Logging failed")).Pass();
        var diagnostics = CreateDiagnostics(true, new TradePipelineStats(), () => DateTimeOffset.UtcNow);
        diagnostics.Write("SHUTDOWN_COMPLETED");
        diagnostics.Write("SHUTDOWN_COMPLETED");
        diagnostics.Write("SHUTDOWN_FAILED");
        _events.Verify(value => value.Debug(It.IsAny<string>()), Times.Exactly(2));
    }

    [Fact]
    public void SerializationFailureDoesNotPreventLaterEvents()
    {
        var log = new Mock<ILogMachina<TradeRecorderDiagnostics>>();
        var diagnostics = CreateDiagnostics(true, new TradePipelineStats(), () => DateTimeOffset.UtcNow, log.Object);
        diagnostics.Write("CONNECTED", new { invalidNumber = double.NaN });
        diagnostics.Write("RECONNECTED");
        Assert.Equal("RECONNECTED", Assert.Single(ReadEvents()).GetProperty("eventName").GetString());
        log.Verify(value => value.Warn(It.IsAny<string>()), Times.Once);
        log.Verify(value => value.Error(It.IsAny<Exception>()), Times.Once);
    }

    [Fact]
    public async Task CheckpointCountersSeparateAcceptedBufferedAndDurableTradesWithoutRetryDoubleCounting()
    {
        var root = CreateRoot();
        try
        {
            var now = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            var stats = new TradePipelineStats();
            var diagnostics = CreateDiagnostics(true, stats, () => now);
            var lifecycle = CreateLifecycle(root, diagnostics);
            foreach (var trade in Enumerable.Range(1, 3).Select(index => CreateTrade(index.ToString(), now.AddSeconds(index))))
            {
                stats.OnTradeReceived(trade.Timestamp);
            }

            stats.OnBatchFlushed(3);
            await lifecycle.TrackAppendedTrades(Enumerable.Range(1, 3).Select(index => CreateTrade(index.ToString(), now.AddSeconds(index))).ToArray(),
                TestContext.Current.CancellationToken);
            await lifecycle.CheckpointActive(TestContext.Current.CancellationToken);
            var checkpoint = Assert.Single(ReadEvents());
            Assert.Equal(3, checkpoint.GetProperty("totalAcceptedTrades").GetInt64());
            Assert.Equal(2, checkpoint.GetProperty("totalDurablyPersistedTrades").GetInt64());
            var details = checkpoint.GetProperty("details");
            Assert.Equal(1, details.GetProperty("pendingTrades").GetInt64());
            Assert.Equal(2, details.GetProperty("tradesAppended").GetInt64());
            Assert.True(details.GetProperty("bytesAppended").GetInt64() > 0);
            Assert.True(details.GetProperty("durationMs").GetDouble() >= 0);
            Assert.True(details.GetProperty("acceptedTradesPerSecond").GetDouble() > 0);
            var before = details.GetProperty("before");
            var after = details.GetProperty("after");
            Assert.Equal(0, before.GetProperty("durableTrades").GetInt64());
            Assert.Equal(2, after.GetProperty("durableTrades").GetInt64());
            Assert.Equal(after.GetProperty("appendedBytes").GetInt64() - before.GetProperty("appendedBytes").GetInt64(),
                details.GetProperty("bytesAppended").GetInt64());
            Assert.Equal(after.GetProperty("workingSetMb").GetDouble() - before.GetProperty("workingSetMb").GetDouble(),
                details.GetProperty("workingSetDeltaMb").GetDouble());
            Assert.Equal(after.GetProperty("privateMemoryMb").GetDouble() - before.GetProperty("privateMemoryMb").GetDouble(),
                details.GetProperty("privateMemoryDeltaMb").GetDouble());
            Assert.Equal(after.GetProperty("managedHeapMb").GetDouble() - before.GetProperty("managedHeapMb").GetDouble(),
                details.GetProperty("managedHeapDeltaMb").GetDouble());
            await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
            await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
            var final = ReadEvents()[^1];
            Assert.Equal(3, final.GetProperty("totalDurablyPersistedTrades").GetInt64());
            Assert.Equal(0, final.GetProperty("details").GetProperty("tradesAppended").GetInt64());
            Assert.Equal(0, final.GetProperty("details").GetProperty("pendingTrades").GetInt64());
            Assert.Equal(0, final.GetProperty("details").GetProperty("acceptedTradesPerSecond").GetDouble());
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DiagnosticLoggerFailureDoesNotInterruptTradePersistence(bool operationalLoggerThrows)
    {
        var root = CreateRoot();
        try
        {
            var log = new Mock<ILogMachina<TradeRecorderDiagnostics>>();
            if (operationalLoggerThrows)
            {
                log.Setup(value => value.Warn(It.IsAny<string>())).Throws(new IOException("Operational logging failed"));
            }
            _events.Setup(value => value.Debug(It.IsAny<string>())).Throws(new IOException("Diagnostic logging failed"));
            var diagnostics = CreateDiagnostics(true, new TradePipelineStats(), () => DateTimeOffset.UtcNow, log.Object);
            diagnostics.Write("STARTUP");
            var lifecycle = CreateLifecycle(root, diagnostics);
            await lifecycle.TrackAppendedTrades([CreateTrade("1", DateTimeOffset.UtcNow)], TestContext.Current.CancellationToken);
            await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
            var path = TradeLocalDailyFilePath.BuildScratch(root, new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"));
            Assert.Single(await TradeJsonlFile.ReadTrades(path, TestContext.Current.CancellationToken));
            log.Verify(value => value.Warn(It.Is<string>(message => message.Contains("diagnostics could not be written"))), Times.AtLeastOnce);
            if (!operationalLoggerThrows)
            {
                log.Verify(value => value.Error(It.IsAny<Exception>()), Times.AtLeastOnce);
                log.Verify(value => value.Debug(It.Is<string>(message => message.Contains("event=CHECKPOINT_COMPLETED"))), Times.Once);
            }
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task RolloverAndCheckpointFailuresIncludeErrorDetails()
    {
        var root = CreateRoot();
        try
        {
            var now = new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero);
            var diagnostics = CreateDiagnostics(true, new TradePipelineStats(), () => now);
            var lifecycle = CreateLifecycle(root, diagnostics);
            await lifecycle.TrackAppendedTrades([CreateTrade("1", now), CreateTrade("2", now.AddSeconds(1))], TestContext.Current.CancellationToken);
            await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
            var completed = ReadEvents().Single(record => record.GetProperty("eventName").GetString() == "ROLLOVER_COMPLETED");
            Assert.True(completed.GetProperty("details").GetProperty("finalizedSizeBytes").GetInt64() > 0);
            Assert.Equal("notConfigured", completed.GetProperty("details").GetProperty("healingOutcome").GetString());

            var scratch = TradeLocalDailyFilePath.BuildScratch(root, new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"));
            using (var locked = new FileStream(scratch, FileMode.Open, FileAccess.ReadWrite, FileShare.None))
            {
                await lifecycle.TrackAppendedTrades([CreateTrade("3", now.AddSeconds(2))], TestContext.Current.CancellationToken);
                await Assert.ThrowsAsync<IOException>(() => lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken).AsTask());
            }

            var failed = ReadEvents()[^1];
            Assert.Equal("CHECKPOINT_FAILED", failed.GetProperty("eventName").GetString());
            Assert.Equal("System.IO.IOException", failed.GetProperty("error").GetProperty("type").GetString());
            Assert.Equal(2, failed.GetProperty("totalDurablyPersistedTrades").GetInt64());
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }
}
