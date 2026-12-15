using System.Text.Json;

using LogMachina;

using Moq;

using QuantaCandle.Core;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Pipeline;
using QuantaCandle.Infra.Storage;

namespace QuantaCandle.Infra.Tests.Pipeline;

/// <summary>
/// Verifies recorder-owned scratch checkpoint persistence and UTC day rollover behavior.
/// </summary>
public sealed class TradeScratchCheckpointLifecycleTests
{
    private static readonly ExchangeId StubExchange = new("Stub");

    [Fact]
    public async Task GapSplitAcrossNormalCheckpointAndShutdownIsRecorded()
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var (lifecycle, store, _) = CreateLifecycle(localRoot);
            var timestamp = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            await lifecycle.TrackAppendedTrades([CreateTrade("1", timestamp), CreateTrade("3", timestamp.AddSeconds(1))], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);
            Assert.Empty(await store.GetGapsAsync(StubExchange, Instrument.Parse("BTC-USDT"), CancellationToken.None));
            await lifecycle.FlushOnShutdown(CancellationToken.None);
            var gap = Assert.Single(await store.GetGapsAsync(StubExchange, Instrument.Parse("BTC-USDT"), CancellationToken.None));
            Assert.Equal(new MissingTradeIdRange(2, 2), gap.MissingTradeIds);
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    /// <summary>Checks bounded startup recovery without relying on a live exchange or consumer.</summary>
    [Theory]
    [InlineData(400, true, true)]
    [InlineData(400, false, true)]
    [InlineData(401, true, false)]
    public async Task RestartBackfillsOnlyCompleteBoundedBinanceGaps(int missing, bool complete, bool fetchExpected)
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var token = TestContext.Current.CancellationToken;
            var exchange = new ExchangeId("Binance");
            var instrument = Instrument.Parse("BTC-USDT");
            var time = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);

            TradeInfo Trade(int id, DateTimeOffset timestamp) =>
                new(new(exchange, instrument, id.ToString(System.Globalization.CultureInfo.InvariantCulture)), timestamp, 1, 1, false);

            var scratch = TradeLocalDailyFilePath.BuildScratch(localRoot, exchange, instrument);
            await TradeJsonlFile.AppendTrades(scratch, [Trade(1, time)], token);
            var fetcher = new Mock<ITradeGapFetchClient>(MockBehavior.Strict);
            if (fetchExpected)
            {
                var page = Enumerable.Range(2, complete ? missing : missing - 1).Select(id => Trade(id, time.AddSeconds(1))).ToArray();
                fetcher.Setup(client => client.Fetch(instrument, 2, missing + 1, It.IsAny<ITradeGapFetchedPageSink>(),
                        null, It.IsAny<CancellationToken>()))
                    .Returns((Instrument _, long _, long _, ITradeGapFetchedPageSink sink, ITradeGapProgressReporter? _, CancellationToken ct) =>
                        sink.AcceptPage(page, ct));
            }

            var (lifecycle, _, _) = CreateLifecycle(localRoot, openDayGapFetchClient: fetcher.Object);
            await lifecycle.TrackAppendedTrades([Trade(missing + 2, time.AddSeconds(2)), Trade(missing + 3, time.AddSeconds(3))], token);
            await lifecycle.CheckpointActive(token);

            var rows = await TradeJsonlFile.ReadTrades(scratch, token);
            Assert.Equal(complete && fetchExpected ? missing + 2 : 2, rows.Count);
            Assert.Equal(Trade(missing + 2, time.AddSeconds(2)).Key, rows.Last().Key);
            fetcher.Verify(client => client.Fetch(instrument, 2, missing + 1, It.IsAny<ITradeGapFetchedPageSink>(),
                null, It.IsAny<CancellationToken>()), fetchExpected ? Times.Once() : Times.Never());
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    /// <summary>
    /// Poisons a persisted prefix at unchanged length so any historical row parsing during new checkpoints fails.
    /// </summary>
    [Fact]
    public async Task NormalCheckpointsDoNotRereadGrowingScratchHistory()
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var (lifecycle, _, _) = CreateLifecycle(localRoot);
            var timestamp = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            var trades = Enumerable.Range(1, 1001).Select(index => CreateTrade(index.ToString(), timestamp)).ToArray();
            await lifecycle.TrackAppendedTrades(trades, CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);
            var path = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("BTC-USDT"));
            using (var prefix = new FileStream(path, FileMode.Open, FileAccess.Write))
            {
                prefix.WriteByte((byte)'!');
            }

            foreach (var index in Enumerable.Range(1002, 20))
            {
                await lifecycle.TrackAppendedTrades([CreateTrade(index.ToString(), timestamp)], CancellationToken.None);
                await lifecycle.CheckpointActive(CancellationToken.None);
            }

            await lifecycle.FlushOnShutdown(CancellationToken.None);
            using (var prefix = new FileStream(path, FileMode.Open, FileAccess.Write))
            {
                prefix.WriteByte((byte)'{');
            }

            Assert.Equal(1021, (await TradeJsonlFile.ReadTrades(path, CancellationToken.None)).Count);
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Theory]
    [InlineData("1", "3", "2")]
    [InlineData("alpha", "gamma", "beta")]
    public async Task OutOfOrderReplayPreservesUnseenOlderTradesAcrossRestart(string firstId, string lastId, string lateId)
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var (lifecycle, _, _) = CreateLifecycle(localRoot);
            var timestamp = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            var first = CreateTrade(firstId, timestamp);
            var last = CreateTrade(lastId, timestamp.AddSeconds(2));
            await lifecycle.TrackAppendedTrades([last, first], CancellationToken.None);
            await lifecycle.FlushOnShutdown(CancellationToken.None);
            await lifecycle.TrackAppendedTrades([first, CreateTrade(lateId, timestamp.AddSeconds(1)), last], CancellationToken.None);
            await lifecycle.FlushOnShutdown(CancellationToken.None);
            var (restarted, _, _) = CreateLifecycle(localRoot);
            await restarted.TrackAppendedTrades([last, first, CreateTrade(lateId, timestamp.AddSeconds(1))], CancellationToken.None);
            await restarted.FlushOnShutdown(CancellationToken.None);
            var path = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("BTC-USDT"));
            Assert.Equal([firstId, lastId, lateId], ParseTradeIds(await File.ReadAllTextAsync(path, TestContext.Current.CancellationToken)));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task FailedDispatchRetriesFrozenSliceBeforeAcceptingNewTradesForThatDay()
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var dispatcher = new Mock<ITradeFinalizedFileDispatcher>();
            dispatcher.SetupSequence(value => value.DispatchAsync(It.IsAny<ExchangeId>(), It.IsAny<Instrument>(), It.IsAny<DateOnly>(),
                    It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Throws(new IOException("Dispatch unavailable"))
                .Returns(ValueTask.CompletedTask);
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher.Object);
            var timestamp = new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero);
            await lifecycle.TrackAppendedTrades([CreateTrade("1", timestamp), CreateTrade("3", timestamp.AddSeconds(1))], CancellationToken.None);
            await Assert.ThrowsAsync<IOException>(() => lifecycle.FlushOnShutdown(CancellationToken.None).AsTask());
            await lifecycle.TrackAppendedTrades([CreateTrade("2", timestamp)], CancellationToken.None);
            await Assert.ThrowsAsync<InvalidOperationException>(() => lifecycle.FlushOnShutdown(CancellationToken.None).AsTask());
            dispatcher.Verify(value => value.DispatchAsync(It.IsAny<ExchangeId>(), It.IsAny<Instrument>(), It.IsAny<DateOnly>(),
                It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Exactly(2));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task SameDayCheckpointAppendsOnlyToQcScratchJsonl()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var dispatcher = new RecordingTradeFinalizedFileDispatcher();
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("2", new DateTimeOffset(2026, 3, 12, 0, 0, 1, TimeSpan.Zero)),
                CreateTrade("3", new DateTimeOffset(2026, 3, 12, 0, 0, 2, TimeSpan.Zero)),
            ], CancellationToken.None);

            await lifecycle.CheckpointActive(CancellationToken.None);

            var instrument = Instrument.Parse("BTC-USDT");
            var scratchPath = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, instrument);
            var finalizedPath = TradeLocalDailyFilePath.Build(localRoot, StubExchange, instrument, new DateOnly(2026, 3, 12));
            var payload = await File.ReadAllTextAsync(scratchPath, CancellationToken.None);

            Assert.True(File.Exists(scratchPath));
            Assert.False(File.Exists(finalizedPath));
            Assert.Equal(["1", "2"], ParseTradeIds(payload));
            Assert.Empty(dispatcher.Dispatches);
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task SameDayCheckpointWritesIsBuyerMakerIntoScratchJsonl()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var (lifecycle, _, _) = CreateLifecycle(localRoot);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 0, 0, 0, TimeSpan.Zero), buyerIsMaker: true),
                CreateTrade("2", new DateTimeOffset(2026, 3, 12, 0, 0, 1, TimeSpan.Zero), buyerIsMaker: false),
                CreateTrade("3", new DateTimeOffset(2026, 3, 12, 0, 0, 2, TimeSpan.Zero), buyerIsMaker: true),
            ], CancellationToken.None);

            await lifecycle.CheckpointActive(CancellationToken.None);

            var scratchPath = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("BTC-USDT"));
            var payload = await File.ReadAllTextAsync(scratchPath, CancellationToken.None);

            Assert.Equal([true, false], ParseBuyerIsMakerValues(payload));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task RestartCheckpointFinalizesRecoveredScratchBeforeStartingNewDay()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var instrument = Instrument.Parse("BTC-USDT");
            var scratchPath = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, instrument);
            var priorDayTrades = new[]
            {
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 23, 59, 58, TimeSpan.Zero)),
                CreateTrade("2", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero)),
            };

            Directory.CreateDirectory(Path.GetDirectoryName(scratchPath)!);
            await File.WriteAllTextAsync(scratchPath, TradeJsonlFile.BuildPayload(priorDayTrades), CancellationToken.None);

            var dispatcher = new RecordingTradeFinalizedFileDispatcher();
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("3", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("4", new DateTimeOffset(2026, 3, 13, 0, 0, 1, TimeSpan.Zero)),
            ], CancellationToken.None);

            await lifecycle.CheckpointActive(CancellationToken.None);

            var finalizedPath = TradeLocalDailyFilePath.Build(localRoot, StubExchange, instrument, new DateOnly(2026, 3, 12));
            var finalizedPayload = await File.ReadAllTextAsync(finalizedPath, CancellationToken.None);
            var scratchPayload = await File.ReadAllTextAsync(scratchPath, CancellationToken.None);
            var dispatch = Assert.Single(dispatcher.Dispatches);

            Assert.Equal(["1", "2"], ParseTradeIds(finalizedPayload));
            Assert.Equal(["3"], ParseTradeIds(scratchPayload));
            Assert.Equal(finalizedPath, dispatch.FinalizedFilePath);
            Assert.True(dispatch.FileExistedAtDispatch);
            Assert.Equal(new DateOnly(2026, 3, 12), dispatch.UtcDate);
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task CrossMidnightCheckpointFinalizesOlderScratchThenStartsNewScratch()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var dispatcher = new RecordingTradeFinalizedFileDispatcher();
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 23, 59, 58, TimeSpan.Zero)),
                CreateTrade("2", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero)),
                CreateTrade("3", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("4", new DateTimeOffset(2026, 3, 13, 0, 0, 1, TimeSpan.Zero)),
            ], CancellationToken.None);

            await lifecycle.CheckpointActive(CancellationToken.None);

            var instrument = Instrument.Parse("BTC-USDT");
            var finalizedPath = TradeLocalDailyFilePath.Build(localRoot, StubExchange, instrument, new DateOnly(2026, 3, 12));
            var scratchPath = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, instrument);
            var finalizedPayload = await File.ReadAllTextAsync(finalizedPath, CancellationToken.None);
            var scratchPayload = await File.ReadAllTextAsync(scratchPath, CancellationToken.None);
            var dispatch = Assert.Single(dispatcher.Dispatches);

            Assert.Equal(["1", "2"], ParseTradeIds(finalizedPayload));
            Assert.Equal(["3"], ParseTradeIds(scratchPayload));
            Assert.Equal(finalizedPath, dispatch.FinalizedFilePath);
            Assert.True(dispatch.FileExistedAtDispatch);
            Assert.Equal(new DateOnly(2026, 3, 12), dispatch.UtcDate);
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task CrossMidnightCheckpointPreservesIsBuyerMakerInFinalizedAndScratchJsonl()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var dispatcher = new RecordingTradeFinalizedFileDispatcher();
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 23, 59, 58, TimeSpan.Zero), buyerIsMaker: true),
                CreateTrade("2", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero), buyerIsMaker: false),
                CreateTrade("3", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero), buyerIsMaker: true),
                CreateTrade("4", new DateTimeOffset(2026, 3, 13, 0, 0, 1, TimeSpan.Zero), buyerIsMaker: false),
            ], CancellationToken.None);

            await lifecycle.CheckpointActive(CancellationToken.None);

            var instrument = Instrument.Parse("BTC-USDT");
            var finalizedPath = TradeLocalDailyFilePath.Build(localRoot, StubExchange, instrument, new DateOnly(2026, 3, 12));
            var scratchPath = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, instrument);
            var finalizedPayload = await File.ReadAllTextAsync(finalizedPath, CancellationToken.None);
            var scratchPayload = await File.ReadAllTextAsync(scratchPath, CancellationToken.None);

            Assert.Equal([true, false], ParseBuyerIsMakerValues(finalizedPayload));
            Assert.Equal([true], ParseBuyerIsMakerValues(scratchPayload));
            Assert.Single(dispatcher.Dispatches);
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task DispatcherReceivesOnlyFinalizedDailyFiles()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var dispatcher = new RecordingTradeFinalizedFileDispatcher();
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("2", new DateTimeOffset(2026, 3, 12, 0, 0, 1, TimeSpan.Zero)),
            ], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);

            Assert.Empty(dispatcher.Dispatches);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("3", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero)),
                CreateTrade("4", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("5", new DateTimeOffset(2026, 3, 13, 0, 0, 1, TimeSpan.Zero)),
            ], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);

            var dispatch = Assert.Single(dispatcher.Dispatches);

            Assert.Equal("2026-03-12.jsonl", Path.GetFileName(dispatch.FinalizedFilePath));
            Assert.DoesNotContain("qc-scratch", dispatch.FinalizedFilePath, StringComparison.OrdinalIgnoreCase);
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task RolloverHealsMissingStartBoundaryAndFinalizesJsonlWhenComplete()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var dispatcher = new RecordingTradeFinalizedFileDispatcher();
            var resolverMoq = CreateBoundaryResolverMock(new TradeDayBoundary(StubExchange, Instrument.Parse("BTC-USDT"), new DateOnly(2026, 3, 12), 100, 102, null));
            var fetchClient = new RecordingTradeGapFetchClient([CreateTrade("100", new DateTimeOffset(2026, 3, 12, 23, 59, 57, TimeSpan.Zero))]);
            var healer = new LocalFileTradeGapHealer(fetchClient, new Mock<ILogMachina<LocalFileTradeGapHealer>>().Object);
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher, tradeGapHealer: healer, tradeDayBoundaryResolver: resolverMoq.Object);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("101", new DateTimeOffset(2026, 3, 12, 23, 59, 58, TimeSpan.Zero)),
                CreateTrade("102", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero)),
                CreateTrade("103", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("104", new DateTimeOffset(2026, 3, 13, 0, 0, 1, TimeSpan.Zero)),
            ], CancellationToken.None);

            await lifecycle.CheckpointActive(CancellationToken.None);
            await ProcessPendingRollover(lifecycle, dispatcher);

            var finalizedPath = TradeLocalDailyFilePath.Build(localRoot, StubExchange, Instrument.Parse("BTC-USDT"), new DateOnly(2026, 3, 12));
            var payload = await File.ReadAllTextAsync(finalizedPath, CancellationToken.None);

            Assert.True(File.Exists(finalizedPath));
            Assert.False(File.Exists(TradeLocalDailyFilePath.BuildPartial(localRoot, StubExchange, Instrument.Parse("BTC-USDT"), new DateOnly(2026, 3, 12))));
            Assert.Equal(["100", "101", "102"], ParseTradeIds(payload));
            Assert.Equal(1, fetchClient.FetchCallCount);
            Assert.Equal("2026-03-12.jsonl", Path.GetFileName(Assert.Single(dispatcher.Dispatches).FinalizedFilePath));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task RolloverHealsMissingEndBoundaryAndFinalizesJsonlWhenComplete()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var dispatcher = new RecordingTradeFinalizedFileDispatcher();
            var resolverMoq = CreateBoundaryResolverMock(new TradeDayBoundary(StubExchange, Instrument.Parse("BTC-USDT"), new DateOnly(2026, 3, 12), 100, 102, null));
            var fetchClient = new RecordingTradeGapFetchClient([CreateTrade("102", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero))]);
            var healer = new LocalFileTradeGapHealer(fetchClient, new Mock<ILogMachina<LocalFileTradeGapHealer>>().Object);
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher, tradeGapHealer: healer, tradeDayBoundaryResolver: resolverMoq.Object);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("100", new DateTimeOffset(2026, 3, 12, 23, 59, 57, TimeSpan.Zero)),
                CreateTrade("101", new DateTimeOffset(2026, 3, 12, 23, 59, 58, TimeSpan.Zero)),
                CreateTrade("103", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("104", new DateTimeOffset(2026, 3, 13, 0, 0, 1, TimeSpan.Zero)),
            ], CancellationToken.None);

            await lifecycle.CheckpointActive(CancellationToken.None);
            await ProcessPendingRollover(lifecycle, dispatcher);

            var finalizedPath = TradeLocalDailyFilePath.Build(localRoot, StubExchange, Instrument.Parse("BTC-USDT"), new DateOnly(2026, 3, 12));
            var payload = await File.ReadAllTextAsync(finalizedPath, CancellationToken.None);

            Assert.True(File.Exists(finalizedPath));
            Assert.Equal(["100", "101", "102"], ParseTradeIds(payload));
            Assert.Equal(1, fetchClient.FetchCallCount);
            Assert.Equal("2026-03-12.jsonl", Path.GetFileName(Assert.Single(dispatcher.Dispatches).FinalizedFilePath));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task RolloverLeavesPartialJsonlWhenGapsRemainAfterOneHealAttempt()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var dispatcher = new RecordingTradeFinalizedFileDispatcher();
            var resolverMoq = CreateBoundaryResolverMock(new TradeDayBoundary(StubExchange, Instrument.Parse("BTC-USDT"), new DateOnly(2026, 3, 12), 100, 102, null));
            var fetchClient = new RecordingTradeGapFetchClient([]);
            var healer = new LocalFileTradeGapHealer(fetchClient, new Mock<ILogMachina<LocalFileTradeGapHealer>>().Object);
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher, tradeGapHealer: healer, tradeDayBoundaryResolver: resolverMoq.Object);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("101", new DateTimeOffset(2026, 3, 12, 23, 59, 58, TimeSpan.Zero)),
                CreateTrade("102", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero)),
                CreateTrade("103", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("104", new DateTimeOffset(2026, 3, 13, 0, 0, 1, TimeSpan.Zero)),
            ], CancellationToken.None);

            await lifecycle.CheckpointActive(CancellationToken.None);
            await ProcessPendingRollover(lifecycle, dispatcher);

            var partialPath = TradeLocalDailyFilePath.BuildPartial(localRoot, StubExchange, Instrument.Parse("BTC-USDT"), new DateOnly(2026, 3, 12));
            var payload = await File.ReadAllTextAsync(partialPath, CancellationToken.None);

            Assert.True(File.Exists(partialPath));
            Assert.False(File.Exists(TradeLocalDailyFilePath.Build(localRoot, StubExchange, Instrument.Parse("BTC-USDT"), new DateOnly(2026, 3, 12))));
            Assert.Equal(["101", "102"], ParseTradeIds(payload));
            Assert.Equal(1, fetchClient.FetchCallCount);
            Assert.Equal("2026-03-12.partial.jsonl", Path.GetFileName(Assert.Single(dispatcher.Dispatches).FinalizedFilePath));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task BoundaryVerificationInconsistencyInBestEffortLogsWarningAndDoesNotCrash()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var instrument = Instrument.Parse("BTC-USDT");
            var dispatcher = new RecordingTradeFinalizedFileDispatcher();
            var warning = "Unable to verify Binance raw candidate last trade id 102 for BTC-USDT on 2026-03-12.";
            var resolverMoq = CreateBoundaryResolverMock(new TradeDayBoundary(StubExchange, instrument, new DateOnly(2026, 3, 12), 100, null, warning));
            var healer = new LocalFileTradeGapHealer(new RecordingTradeGapFetchClient([]), new Mock<ILogMachina<LocalFileTradeGapHealer>>().Object);
            var (lifecycle, _, logMoq) = CreateLifecycle(localRoot, dispatcher, tradeGapHealer: healer, tradeDayBoundaryResolver: resolverMoq.Object);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("100", new DateTimeOffset(2026, 3, 12, 23, 59, 58, TimeSpan.Zero)),
                CreateTrade("101", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero)),
                CreateTrade("103", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("104", new DateTimeOffset(2026, 3, 13, 0, 0, 1, TimeSpan.Zero)),
            ], CancellationToken.None);

            await lifecycle.CheckpointActive(CancellationToken.None);
            await ProcessPendingRollover(lifecycle, dispatcher);

            var finalizedPath = TradeLocalDailyFilePath.Build(localRoot, StubExchange, instrument, new DateOnly(2026, 3, 12));

            Assert.True(File.Exists(finalizedPath));
            Assert.Single(dispatcher.Dispatches);
            logMoq.Verify(log => log.Warn(It.Is<string>(message => message.Contains("boundary verification inconsistency", StringComparison.Ordinal) && message.Contains(warning, StringComparison.Ordinal))), Times.Exactly(2));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task InteriorAndBoundaryGapsStillUseOneRolloverRepairPassAndChooseCorrectFilename()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var instrument = Instrument.Parse("BTC-USDT");
            var dispatcher = new RecordingTradeFinalizedFileDispatcher();
            var resolverMoq = CreateBoundaryResolverMock(new TradeDayBoundary(StubExchange, instrument, new DateOnly(2026, 3, 12), 100, 104, null));
            var fetchClient = new RecordingTradeGapFetchClient([
                CreateTrade("100", new DateTimeOffset(2026, 3, 12, 23, 59, 56, TimeSpan.Zero)),
                CreateTrade("102", new DateTimeOffset(2026, 3, 12, 23, 59, 58, TimeSpan.Zero)),
            ]);
            var healer = new LocalFileTradeGapHealer(fetchClient, new Mock<ILogMachina<LocalFileTradeGapHealer>>().Object);
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher, tradeGapHealer: healer, tradeDayBoundaryResolver: resolverMoq.Object);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("101", new DateTimeOffset(2026, 3, 12, 23, 59, 57, TimeSpan.Zero)),
                CreateTrade("103", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero)),
                CreateTrade("105", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("106", new DateTimeOffset(2026, 3, 13, 0, 0, 1, TimeSpan.Zero)),
            ], CancellationToken.None);

            await lifecycle.CheckpointActive(CancellationToken.None);
            await ProcessPendingRollover(lifecycle, dispatcher);

            var partialPath = TradeLocalDailyFilePath.BuildPartial(localRoot, StubExchange, instrument, new DateOnly(2026, 3, 12));
            var payload = await File.ReadAllTextAsync(partialPath, CancellationToken.None);

            Assert.True(File.Exists(partialPath));
            Assert.Equal(["100", "101", "102", "103"], ParseTradeIds(payload));
            Assert.Equal(3, fetchClient.FetchCallCount);
            Assert.Equal("2026-03-12.partial.jsonl", Path.GetFileName(Assert.Single(dispatcher.Dispatches).FinalizedFilePath));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task CompleteDayWithoutGapsKeepsExistingRolloverBehavior()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var instrument = Instrument.Parse("BTC-USDT");
            var dispatcher = new RecordingTradeFinalizedFileDispatcher();
            var resolverMoq = CreateBoundaryResolverMock(new TradeDayBoundary(StubExchange, instrument, new DateOnly(2026, 3, 12), 100, 102, null));
            var healerMoq = new Mock<ITradeGapHealer>(MockBehavior.Strict);
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher, tradeGapHealer: healerMoq.Object, tradeDayBoundaryResolver: resolverMoq.Object);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("100", new DateTimeOffset(2026, 3, 12, 23, 59, 57, TimeSpan.Zero)),
                CreateTrade("101", new DateTimeOffset(2026, 3, 12, 23, 59, 58, TimeSpan.Zero)),
                CreateTrade("102", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero)),
                CreateTrade("103", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("104", new DateTimeOffset(2026, 3, 13, 0, 0, 1, TimeSpan.Zero)),
            ], CancellationToken.None);

            await lifecycle.CheckpointActive(CancellationToken.None);
            await ProcessPendingRollover(lifecycle, dispatcher);

            var finalizedPath = TradeLocalDailyFilePath.Build(localRoot, StubExchange, instrument, new DateOnly(2026, 3, 12));
            var payload = await File.ReadAllTextAsync(finalizedPath, CancellationToken.None);

            Assert.True(File.Exists(finalizedPath));
            Assert.Equal(["100", "101", "102"], ParseTradeIds(payload));
            Assert.Equal("2026-03-12.jsonl", Path.GetFileName(Assert.Single(dispatcher.Dispatches).FinalizedFilePath));
            healerMoq.VerifyNoOtherCalls();
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task LatestTradeRetentionStillWorksAcrossRepeatedSameDayCheckpoints()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var (lifecycle, _, _) = CreateLifecycle(localRoot);
            var scratchPath = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("BTC-USDT"));

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("2", new DateTimeOffset(2026, 3, 12, 0, 0, 1, TimeSpan.Zero)),
                CreateTrade("3", new DateTimeOffset(2026, 3, 12, 0, 0, 2, TimeSpan.Zero)),
            ], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("3", new DateTimeOffset(2026, 3, 12, 0, 0, 2, TimeSpan.Zero)),
                CreateTrade("4", new DateTimeOffset(2026, 3, 12, 0, 0, 3, TimeSpan.Zero)),
            ], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);

            var payload = await File.ReadAllTextAsync(scratchPath, CancellationToken.None);

            Assert.Equal(["1", "2", "3"], ParseTradeIds(payload));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task NewDayScratchContinuesAfterRollover()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var (lifecycle, _, _) = CreateLifecycle(localRoot);
            var instrument = Instrument.Parse("BTC-USDT");
            var scratchPath = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, instrument);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 23, 59, 58, TimeSpan.Zero)),
                CreateTrade("2", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero)),
                CreateTrade("3", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("4", new DateTimeOffset(2026, 3, 13, 0, 0, 1, TimeSpan.Zero)),
            ], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);

            var firstPayload = await File.ReadAllTextAsync(scratchPath, CancellationToken.None);

            Assert.Equal(["3"], ParseTradeIds(firstPayload));

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("4", new DateTimeOffset(2026, 3, 13, 0, 0, 1, TimeSpan.Zero)),
                CreateTrade("5", new DateTimeOffset(2026, 3, 13, 0, 0, 2, TimeSpan.Zero)),
            ], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);

            var payload = await File.ReadAllTextAsync(scratchPath, CancellationToken.None);

            Assert.Equal(["3", "4"], ParseTradeIds(payload));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task GapTracingUsesOnlyCurrentBatchBeingFlushed()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var (lifecycle, stateStore, _) = CreateLifecycle(localRoot);
            var scratchPath = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, "BTC-USDT");

            Directory.CreateDirectory(Path.GetDirectoryName(scratchPath)!);
            var payload = TradeJsonlFile.BuildPayload(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("4", new DateTimeOffset(2026, 3, 12, 0, 0, 3, TimeSpan.Zero)),
            ]);

            await File.WriteAllTextAsync(scratchPath, payload, CancellationToken.None);

            var appendedTrades = new TradeInfo[] {
                CreateTrade("5", new DateTimeOffset(2026, 3, 12, 0, 0, 4, TimeSpan.Zero)),
                CreateTrade("6", new DateTimeOffset(2026, 3, 12, 0, 0, 5, TimeSpan.Zero)),
            };

            await lifecycle.TrackAppendedTrades(appendedTrades, CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);

            var gaps = await stateStore.GetGapsAsync(StubExchange, Instrument.Parse("BTC-USDT"), CancellationToken.None);

            Assert.Empty(gaps);
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task GapTracingStillRecordsMissingIdsInsideCurrentCheckpointBatch()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var (lifecycle, stateStore, _) = CreateLifecycle(localRoot);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("4", new DateTimeOffset(2026, 3, 12, 0, 0, 3, TimeSpan.Zero)),
                CreateTrade("5", new DateTimeOffset(2026, 3, 12, 0, 0, 4, TimeSpan.Zero)),
            ], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);

            var scratchPath = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("BTC-USDT"));
            var payload = await File.ReadAllTextAsync(scratchPath, CancellationToken.None);
            var gaps = await stateStore.GetGapsAsync(StubExchange, Instrument.Parse("BTC-USDT"), CancellationToken.None);
            var gap = Assert.Single(gaps);

            Assert.Equal(["1", "4"], ParseTradeIds(payload));
            Assert.Equal(TradeGapStatus.Bounded, gap.Status);
            Assert.Equal(new MissingTradeIdRange(2, 3), gap.MissingTradeIds);
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task SnapshotDispatchCopiesPersistedScratchAfterCheckpointWithoutMutatingScratch()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var snapshotDispatcher = new RecordingTradeSnapshotFileDispatcher();
            var clock = new StubClock(new DateTimeOffset(2026, 3, 12, 14, 15, 16, 789, TimeSpan.Zero));
            var (lifecycle, _, _) = CreateLifecycle(localRoot, tradeSnapshotFileDispatcher: snapshotDispatcher, clock: clock);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("2", new DateTimeOffset(2026, 3, 12, 0, 0, 1, TimeSpan.Zero)),
                CreateTrade("3", new DateTimeOffset(2026, 3, 12, 0, 0, 2, TimeSpan.Zero)),
            ], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);

            var instrument = Instrument.Parse("BTC-USDT");
            var scratchPath = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, instrument);
            var scratchPayloadBeforeSnapshot = await File.ReadAllTextAsync(scratchPath, CancellationToken.None);

            var snapshotDispatched = await lifecycle.DispatchActiveSnapshot(CancellationToken.None);

            var dispatch = Assert.Single(snapshotDispatcher.Dispatches);
            var snapshotPayload = await File.ReadAllTextAsync(dispatch.SnapshotFilePath, CancellationToken.None);
            var scratchPayloadAfterSnapshot = await File.ReadAllTextAsync(scratchPath, CancellationToken.None);

            Assert.True(snapshotDispatched);
            Assert.Equal("2026-03-12.141516789.jsonl", Path.GetFileName(dispatch.SnapshotFilePath));
            Assert.Equal(["1", "2"], ParseTradeIds(snapshotPayload));
            Assert.Equal(scratchPayloadBeforeSnapshot, snapshotPayload);
            Assert.Equal(scratchPayloadBeforeSnapshot, scratchPayloadAfterSnapshot);
            Assert.True(File.Exists(scratchPath));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task SnapshotDispatchPreservesIsBuyerMakerInSnapshotJsonl()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var snapshotDispatcher = new RecordingTradeSnapshotFileDispatcher();
            var clock = new StubClock(new DateTimeOffset(2026, 3, 12, 14, 15, 16, 789, TimeSpan.Zero));
            var (lifecycle, _, _) = CreateLifecycle(localRoot, tradeSnapshotFileDispatcher: snapshotDispatcher, clock: clock);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 0, 0, 0, TimeSpan.Zero), buyerIsMaker: true),
                CreateTrade("2", new DateTimeOffset(2026, 3, 12, 0, 0, 1, TimeSpan.Zero), buyerIsMaker: false),
                CreateTrade("3", new DateTimeOffset(2026, 3, 12, 0, 0, 2, TimeSpan.Zero), buyerIsMaker: true),
            ], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);

            await lifecycle.DispatchActiveSnapshot(CancellationToken.None);

            var dispatch = Assert.Single(snapshotDispatcher.Dispatches);
            var snapshotPayload = await File.ReadAllTextAsync(dispatch.SnapshotFilePath, CancellationToken.None);

            Assert.Equal([true, false], ParseBuyerIsMakerValues(snapshotPayload));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task SnapshotDispatchIgnoresOtherScratchFilesUnderSameLocalRoot()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var snapshotDispatcher = new RecordingTradeSnapshotFileDispatcher();
            var clock = new StubClock(new DateTimeOffset(2026, 3, 12, 14, 15, 16, 789, TimeSpan.Zero));
            var (lifecycle, _, _) = CreateLifecycle(localRoot, tradeSnapshotFileDispatcher: snapshotDispatcher, clock: clock);
            var ignoredScratchPath = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("ETH-USDT"));

            Directory.CreateDirectory(Path.GetDirectoryName(ignoredScratchPath)!);
            await File.WriteAllTextAsync(
                ignoredScratchPath,
                TradeJsonlFile.BuildPayload(
                [
                    CreateTrade("999", new DateTimeOffset(2026, 3, 12, 0, 0, 0, TimeSpan.Zero), "ETH-USDT"),
                ]),
                CancellationToken.None);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("2", new DateTimeOffset(2026, 3, 12, 0, 0, 1, TimeSpan.Zero)),
                CreateTrade("3", new DateTimeOffset(2026, 3, 12, 0, 0, 2, TimeSpan.Zero)),
            ], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);

            await lifecycle.DispatchActiveSnapshot(CancellationToken.None);

            var dispatch = Assert.Single(snapshotDispatcher.Dispatches);

            Assert.Equal(StubExchange, dispatch.Exchange);
            Assert.Equal("BTC-USDT", dispatch.Instrument.ToString());
            Assert.DoesNotContain("ETH-USDT", dispatch.SnapshotFilePath, StringComparison.Ordinal);
            Assert.True(File.Exists(ignoredScratchPath));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task SnapshotDispatchDoesNotUseFinalizedDispatcher()
    {
        var localRoot = CreateTempDirectory();

        try
        {
            var finalizedDispatcher = new RecordingTradeFinalizedFileDispatcher();
            var snapshotDispatcher = new RecordingTradeSnapshotFileDispatcher();
            var clock = new StubClock(new DateTimeOffset(2026, 3, 12, 14, 15, 16, 789, TimeSpan.Zero));
            var (lifecycle, _, _) = CreateLifecycle(localRoot, finalizedDispatcher, snapshotDispatcher, clock);

            await lifecycle.TrackAppendedTrades(
            [
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 0, 0, 0, TimeSpan.Zero)),
                CreateTrade("2", new DateTimeOffset(2026, 3, 12, 0, 0, 1, TimeSpan.Zero)),
                CreateTrade("3", new DateTimeOffset(2026, 3, 12, 0, 0, 2, TimeSpan.Zero)),
            ], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);

            await lifecycle.DispatchActiveSnapshot(CancellationToken.None);

            Assert.Empty(finalizedDispatcher.Dispatches);
            Assert.Single(snapshotDispatcher.Dispatches);
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task LockedScratchDoesNotLosePendingTradeOnShutdownRetry()
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var (lifecycle, _, _) = CreateLifecycle(localRoot);
            var path = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("BTC-USDT"));
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            await lifecycle.TrackAppendedTrades([CreateTrade("1", DateTimeOffset.UtcNow)], CancellationToken.None);
            using (var lockedFile = new FileStream(path, FileMode.Create, FileAccess.ReadWrite, FileShare.None))
            {
                await Assert.ThrowsAsync<IOException>(() => lifecycle.FlushOnShutdown(CancellationToken.None).AsTask());
            }

            await lifecycle.FlushOnShutdown(CancellationToken.None);
            Assert.Equal(["1"], ParseTradeIds(await File.ReadAllTextAsync(path, TestContext.Current.CancellationToken)));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task IngestShutdownPersistsAll1702AcceptedTrades()
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var (lifecycle, store, _) = CreateLifecycle(localRoot);
            var options = new QuantaCandle.Infra.Options.CollectorOptions(
                ["BTC-USDT"], ChannelCapacity: 2048, BatchSize: 100, FlushInterval: TimeSpan.FromHours(1), CheckpointInterval: TimeSpan.FromHours(1));
            var stats = new TradePipelineStats();
            var worker = new TradeIngestWorker(store, new CheckpointSignal(), lifecycle, new TradeCheckpointTriggerOptions(10000),
                new InMemoryTradeDeduplicator(options), stats, Mock.Of<ILogMachina<TradeIngestWorker>>());
            var channel = System.Threading.Channels.Channel.CreateUnbounded<TradeInfo>();
            var timestamp = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            foreach (var index in Enumerable.Range(1, 1702))
            {
                Assert.True(channel.Writer.TryWrite(CreateTrade(index.ToString(), timestamp.AddMilliseconds(index))));
            }

            channel.Writer.Complete();
            await worker.Run(channel.Reader, options, CancellationToken.None);
            var path = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("BTC-USDT"));
            var trades = await TradeJsonlFile.ReadTrades(path, CancellationToken.None);
            Assert.Equal(1702, stats.GetSnapshot().TradesReceived);
            Assert.Equal(1702, trades.Count);
            Assert.Equal(1702, trades.Select(trade => trade.Key).Distinct().Count());
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task RetryAfterSuccessfulUploadAndFailedGapRecordingDoesNotUploadDayAgain()
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var dispatcher = new Mock<ITradeFinalizedFileDispatcher>();
            dispatcher.Setup(value => value.DispatchAsync(It.IsAny<ExchangeId>(), It.IsAny<Instrument>(), It.IsAny<DateOnly>(),
                    It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Callback<ExchangeId, Instrument, DateOnly, string, CancellationToken>((exchange, instrument, date, path, token) => File.Delete(path))
                .Returns(ValueTask.CompletedTask);
            var store = new Mock<IIngestionStateStore>();
            store.Setup(value => value.RecordGapAsync(It.IsAny<TradeGap>(), It.IsAny<CancellationToken>())).Throws(new IOException("Gap state unavailable"));
            var lifecycle = new TradeScratchCheckpointLifecycle(new StubClock(DateTimeOffset.UtcNow), localRoot, dispatcher.Object,
                new TradeSinkNull(), store.Object, null, null, null, Mock.Of<ILogMachina<TradeScratchCheckpointLifecycle>>());
            await lifecycle.TrackAppendedTrades([
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero)),
                CreateTrade("3", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero))], CancellationToken.None);
            await Assert.ThrowsAsync<IOException>(() => lifecycle.FlushOnShutdown(CancellationToken.None).AsTask());
            store.Setup(value => value.RecordGapAsync(It.IsAny<TradeGap>(), It.IsAny<CancellationToken>())).Returns(ValueTask.CompletedTask);
            await lifecycle.FlushOnShutdown(CancellationToken.None);
            dispatcher.Verify(value => value.DispatchAsync(It.IsAny<ExchangeId>(), It.IsAny<Instrument>(), It.IsAny<DateOnly>(),
                It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Once);
            var path = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("BTC-USDT"));
            Assert.Equal(["3"], ParseTradeIds(await File.ReadAllTextAsync(path, TestContext.Current.CancellationToken)));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(1702)]
    public async Task ShutdownPersistsEveryTradeExactlyOnceAcrossRepeatedFlushAndRestart(int tradeCount)
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var (lifecycle, _, _) = CreateLifecycle(localRoot);
            var timestamp = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            var trades = Enumerable.Range(1, tradeCount).Select(index => CreateTrade(index.ToString(), timestamp.AddMilliseconds(index))).ToArray();
            await lifecycle.TrackAppendedTrades(trades, CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);
            await Task.WhenAll(lifecycle.FlushOnShutdown(CancellationToken.None).AsTask(), lifecycle.FlushOnShutdown(CancellationToken.None).AsTask());

            var (restarted, _, _) = CreateLifecycle(localRoot);
            await restarted.TrackAppendedTrades(trades, CancellationToken.None);
            await restarted.FlushOnShutdown(CancellationToken.None);
            var path = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("BTC-USDT"));
            var recorded = await TradeJsonlFile.ReadTrades(path, CancellationToken.None);
            Assert.Equal(trades.Select(trade => trade.Key), recorded.Select(trade => trade.Key));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task ShutdownPersistsRetainedFirstTradeOfNewUtcDay()
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var dispatcher = new RecordingTradeFinalizedFileDispatcher();
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher);
            await lifecycle.TrackAppendedTrades([
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero)),
                CreateTrade("2", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero))], CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);
            Assert.Empty(dispatcher.Dispatches);
            await lifecycle.FlushOnShutdown(CancellationToken.None);
            await lifecycle.FlushOnShutdown(CancellationToken.None);
            var instrument = Instrument.Parse("BTC-USDT");
            var finalized = TradeLocalDailyFilePath.Build(localRoot, StubExchange, instrument, new DateOnly(2026, 3, 12));
            var scratch = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, instrument);
            Assert.Equal(["1"], ParseTradeIds(await File.ReadAllTextAsync(finalized, TestContext.Current.CancellationToken)));
            Assert.Equal(["2"], ParseTradeIds(await File.ReadAllTextAsync(scratch, TestContext.Current.CancellationToken)));
            Assert.Single(dispatcher.Dispatches);
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task RestartAfterCheckpointReplaysPersistedOverlapAndUnpersistedTailWithoutDuplicates()
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var (lifecycle, _, _) = CreateLifecycle(localRoot);
            var timestamp = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            var trades = Enumerable.Range(1, 3).Select(index => CreateTrade(index.ToString(), timestamp.AddSeconds(index))).ToArray();
            await lifecycle.TrackAppendedTrades(trades, CancellationToken.None);
            await lifecycle.CheckpointActive(CancellationToken.None);
            var path = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("BTC-USDT"));
            Assert.Equal(["1", "2"], ParseTradeIds(await File.ReadAllTextAsync(path, TestContext.Current.CancellationToken)));
            var (restarted, _, _) = CreateLifecycle(localRoot);
            await restarted.TrackAppendedTrades(trades, CancellationToken.None);
            await restarted.FlushOnShutdown(CancellationToken.None);
            Assert.Equal(["1", "2", "3"], ParseTradeIds(await File.ReadAllTextAsync(path, TestContext.Current.CancellationToken)));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task FailedGapRecordingAfterAppendCanRetryShutdownWithoutDuplicates()
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var stateStore = new Mock<IIngestionStateStore>();
            stateStore.Setup(store => store.RecordGapAsync(It.IsAny<TradeGap>(), It.IsAny<CancellationToken>()))
                .Throws(new IOException("Gap state unavailable"));
            var lifecycle = new TradeScratchCheckpointLifecycle(
                new StubClock(DateTimeOffset.UtcNow), localRoot, new TradeSinkNull(), new TradeSinkNull(), stateStore.Object,
                null, null, null, Mock.Of<ILogMachina<TradeScratchCheckpointLifecycle>>());
            var timestamp = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            await lifecycle.TrackAppendedTrades([CreateTrade("1", timestamp), CreateTrade("3", timestamp.AddSeconds(1))], CancellationToken.None);
            await Assert.ThrowsAsync<IOException>(() => lifecycle.FlushOnShutdown(CancellationToken.None).AsTask());
            stateStore.Setup(store => store.RecordGapAsync(It.IsAny<TradeGap>(), It.IsAny<CancellationToken>())).Returns(ValueTask.CompletedTask);
            await lifecycle.FlushOnShutdown(CancellationToken.None);
            var path = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("BTC-USDT"));
            Assert.Equal(["1", "3"], ParseTradeIds(await File.ReadAllTextAsync(path, TestContext.Current.CancellationToken)));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task FailedRolloverDispatchCanRetryShutdownWithoutRecreatingFinalizedDay()
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var dispatcher = new Mock<ITradeFinalizedFileDispatcher>();
            dispatcher.SetupSequence(value => value.DispatchAsync(It.IsAny<ExchangeId>(), It.IsAny<Instrument>(), It.IsAny<DateOnly>(),
                    It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Throws(new IOException("Dispatch unavailable"))
                .Returns(ValueTask.CompletedTask);
            var (lifecycle, _, _) = CreateLifecycle(localRoot, dispatcher.Object);
            await lifecycle.TrackAppendedTrades([
                CreateTrade("1", new DateTimeOffset(2026, 3, 12, 23, 59, 59, TimeSpan.Zero)),
                CreateTrade("2", new DateTimeOffset(2026, 3, 13, 0, 0, 0, TimeSpan.Zero))], CancellationToken.None);
            await Assert.ThrowsAsync<IOException>(() => lifecycle.FlushOnShutdown(CancellationToken.None).AsTask());
            await lifecycle.FlushOnShutdown(CancellationToken.None);
            var instrument = Instrument.Parse("BTC-USDT");
            var finalized = TradeLocalDailyFilePath.Build(localRoot, StubExchange, instrument, new DateOnly(2026, 3, 12));
            var scratch = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, instrument);
            Assert.Equal(["1"], ParseTradeIds(await File.ReadAllTextAsync(finalized, TestContext.Current.CancellationToken)));
            Assert.Equal(["2"], ParseTradeIds(await File.ReadAllTextAsync(scratch, TestContext.Current.CancellationToken)));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    [Fact]
    public async Task CancelledShutdownKeepsPendingTradeForRetry()
    {
        var localRoot = CreateTempDirectory();
        try
        {
            var (lifecycle, _, _) = CreateLifecycle(localRoot);
            await lifecycle.TrackAppendedTrades([CreateTrade("1", DateTimeOffset.UtcNow)], CancellationToken.None);
            using var cancellation = new CancellationTokenSource();
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => lifecycle.FlushOnShutdown(cancellation.Token).AsTask());
            await lifecycle.FlushOnShutdown(CancellationToken.None);
            var path = TradeLocalDailyFilePath.BuildScratch(localRoot, StubExchange, Instrument.Parse("BTC-USDT"));
            Assert.Equal(["1"], ParseTradeIds(await File.ReadAllTextAsync(path, TestContext.Current.CancellationToken)));
        }
        finally
        {
            DeleteDirectory(localRoot);
        }
    }

    private static (TradeScratchCheckpointLifecycle Lifecycle, InMemoryIngestionStateStore StateStore, Mock<ILogMachina<TradeScratchCheckpointLifecycle>> LogMoq) CreateLifecycle(
        string localRoot,
        ITradeFinalizedFileDispatcher? tradeFinalizedFileDispatcher = null,
        ITradeSnapshotFileDispatcher? tradeSnapshotFileDispatcher = null,
        IClock? clock = null,
        ITradeGapScanner? tradeGapScanner = null,
        ITradeGapHealer? tradeGapHealer = null,
        ITradeDayBoundaryResolver? tradeDayBoundaryResolver = null,
        ITradeGapFetchClient? openDayGapFetchClient = null)
    {
        var logMoq = new Mock<ILogMachina<TradeScratchCheckpointLifecycle>>();
        var stateStore = new InMemoryIngestionStateStore();
        var result = new TradeScratchCheckpointLifecycle(
            clock ?? new StubClock(new DateTimeOffset(2026, 3, 12, 0, 0, 0, TimeSpan.Zero)),
            localRoot,
            tradeFinalizedFileDispatcher ?? new TradeSinkNull(),
            tradeSnapshotFileDispatcher ?? new TradeSinkNull(),
            stateStore,
            tradeGapScanner ?? new LocalFileTradeGapScanner(),
            tradeGapHealer,
            tradeDayBoundaryResolver,
            logMoq.Object, openDayGapFetchClient: openDayGapFetchClient);
        return (result, stateStore, logMoq);
    }

    /// <summary>
    /// Waits for background publication before asserting the healed file and stops the historical worker deterministically.
    /// </summary>
    private static async Task ProcessPendingRollover(TradeScratchCheckpointLifecycle lifecycle, RecordingTradeFinalizedFileDispatcher dispatcher)
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var worker = lifecycle.RunFinalizedFiles(StubExchange, [Instrument.Parse("BTC-USDT")], cancellation.Token);
        try
        {
            await dispatcher.NextDispatch.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        }
        finally
        {
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => worker);
        }
    }

    private static Mock<ITradeDayBoundaryResolver> CreateBoundaryResolverMock(TradeDayBoundary boundary)
    {
        var result = new Mock<ITradeDayBoundaryResolver>(MockBehavior.Strict);
        result
            .Setup(resolver => resolver.Resolve(StubExchange, boundary.Symbol, boundary.UtcDate, TradeDayBoundaryResolutionMode.BestEffort, It.IsAny<CancellationToken>()))
            .ReturnsAsync(boundary);
        return result;
    }

    private static TradeInfo CreateTrade(string tradeId, DateTimeOffset timestamp, string instrumentText = "BTC-USDT", bool buyerIsMaker = false)
    {
        var key = new TradeKey(StubExchange, Instrument.Parse(instrumentText), tradeId);
        var result = new TradeInfo(key, timestamp, 1m, 1m, buyerIsMaker);
        return result;
    }

    private static List<string?> ParseTradeIds(string payload)
    {
        var result = new List<string?>();
        var lines = payload.Split(Environment.NewLine, StringSplitOptions.RemoveEmptyEntries);

        foreach (var line in lines)
        {
            if (!line.StartsWith("{", StringComparison.Ordinal))
            {
                continue;
            }

            using var document = JsonDocument.Parse(line);
            result.Add(document.RootElement.GetProperty("tradeId").GetString());
        }

        return result;
    }

    private static List<bool> ParseBuyerIsMakerValues(string payload)
    {
        var result = new List<bool>();
        var lines = payload.Split(Environment.NewLine, StringSplitOptions.RemoveEmptyEntries);

        foreach (var line in lines)
        {
            if (!line.StartsWith("{", StringComparison.Ordinal))
            {
                continue;
            }

            using var document = JsonDocument.Parse(line);
            result.Add(document.RootElement.GetProperty("isBuyerMaker").GetBoolean());
        }

        return result;
    }

    private static string CreateTempDirectory()
    {
        var result = ProjectArtifacts.CreateDirectory("QuantaCandle.Infra.Tests-").FullName;
        Directory.CreateDirectory(result);
        return result;
    }

    private static void DeleteDirectory(string path)
    {
        if (Directory.Exists(path))
        {
            ProjectArtifacts.DeleteDirectory(path);
        }
    }

    private sealed class RecordingTradeFinalizedFileDispatcher : ITradeFinalizedFileDispatcher
    {
        public List<DispatchCall> Dispatches { get; } = [];

        public TaskCompletionSource<DispatchCall> NextDispatch { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask DispatchAsync(ExchangeId exchange, Instrument instrument, DateOnly utcDate, string finalizedFilePath, CancellationToken cancellationToken)
        {
            var call = new DispatchCall(exchange, instrument, utcDate, finalizedFilePath, File.Exists(finalizedFilePath));
            Dispatches.Add(call);
            NextDispatch.TrySetResult(call);
            return ValueTask.CompletedTask;
        }
    }

    private sealed record DispatchCall(ExchangeId Exchange, Instrument Instrument, DateOnly UtcDate, string FinalizedFilePath, bool FileExistedAtDispatch);

    private sealed class RecordingTradeSnapshotFileDispatcher : ITradeSnapshotFileDispatcher
    {
        public List<SnapshotDispatchCall> Dispatches { get; } = [];

        public ValueTask DispatchAsync(ExchangeId exchange, Instrument instrument, string snapshotFilePath, CancellationToken cancellationToken)
        {
            Dispatches.Add(new SnapshotDispatchCall(exchange, instrument, snapshotFilePath, File.Exists(snapshotFilePath)));
            return ValueTask.CompletedTask;
        }
    }

    private sealed class StubClock(DateTimeOffset utcNow) : IClock
    {
        public DateTimeOffset UtcNow { get; } = utcNow;
    }

    private sealed record SnapshotDispatchCall(ExchangeId Exchange, Instrument Instrument, string SnapshotFilePath, bool FileExistedAtDispatch);

    private sealed class RecordingTradeGapFetchClient(IReadOnlyList<TradeInfo> trades) : ITradeGapFetchClient
    {
        public int FetchCallCount { get; private set; }

        public async ValueTask Fetch(
            Instrument instrument,
            long startId,
            long endId,
            ITradeGapFetchedPageSink pageSink,
            ITradeGapProgressReporter? progressReporter,
            CancellationToken terminator)
        {
            terminator.ThrowIfCancellationRequested();
            FetchCallCount++;

            var matchingTrades = trades
                .Where(trade => trade.Key.Symbol == instrument)
                .Where(trade => long.Parse(trade.Key.TradeId) >= startId && long.Parse(trade.Key.TradeId) <= endId)
                .OrderBy(trade => long.Parse(trade.Key.TradeId))
                .ToArray();

            if (matchingTrades.Length > 0)
            {
                await pageSink.AcceptPage(matchingTrades, terminator);
            }
        }
    }
}
