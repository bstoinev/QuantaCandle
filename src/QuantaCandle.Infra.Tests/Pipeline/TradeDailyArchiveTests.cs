using LogMachina;

using Moq;

using QuantaCandle.Core;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Pipeline;
using QuantaCandle.Infra.Recording;
using QuantaCandle.Infra.Storage;

using SimpleInjector;

namespace QuantaCandle.Infra.Tests.Pipeline;

/// <summary>
/// Exercises ZIP archiving and archive-independent replay through the historical worker and real local day files.
/// </summary>
public sealed class TradeDailyArchiveTests
{
    private static readonly ExchangeId Exchange = new("Binance");
    private static readonly Instrument Symbol = Instrument.Parse("BTC-USDT");
    private static readonly DateOnly Day = new(2026, 3, 12);

    private static TradeInfo CreateTrade(int id, DateOnly day) =>
        new(new TradeKey(Exchange, Symbol, id.ToString(System.Globalization.CultureInfo.InvariantCulture)),
            new DateTimeOffset(day, new TimeOnly(12, 0), TimeSpan.Zero).AddSeconds(id), 100m, 1m, true);

    private static TradeInfo WithTradeId(TradeInfo trade, string id) =>
        new(new TradeKey(trade.Key.Exchange, trade.Key.Symbol, id), trade.Timestamp, trade.Price, trade.Quantity, trade.BuyerIsMaker);

    [Fact]
    public async Task RolloverArchivesThePriorCertifiedDayAndReplaySurvivesRestart()
    {
        if (!OperatingSystem.IsWindows()) { Assert.Skip("Native archive removal uses a Windows file handle."); }

        var root = ProjectArtifacts.CreateDirectory("native-trade-archive-").FullName;
        var rawRoot = Path.Combine(root, "raw trade data");
        var options = TradeRecorderCommand.Parse(["BTCUSDT", "-x", "Binance", "--outDir", rawRoot]);
        var token = TestContext.Current.CancellationToken;
        var sink = new TradeSinkFileSimple(new TradeSinkFileSimpleOptions(rawRoot));
        var scanner = new LocalFileTradeGapScanner();
        var healer = Mock.Of<ITradeGapHealer>();
        var boundary = new Mock<ITradeDayBoundaryResolver>();
        var archiveLog = new Mock<ILogMachina<TradeDailyArchive>>();
        var checkpointLog = new Mock<ILogMachina<TradeScratchCheckpointLifecycle>>();
        var archive = new TradeDailyArchive(archiveLog.Object);

        string Raw(DateOnly date) => TradeLocalDailyFilePath.Build(rawRoot, Exchange, Symbol, date);
        string Zip(DateOnly date) => Raw(date) + ".zip";

        async Task Finalize(DateOnly date, int id, string scenario = "complete")
        {
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
            var completed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            archiveLog.Setup(value => value.Info(It.IsAny<string>())).Callback<string>(_ => completed.TrySetResult());
            archiveLog.Setup(value => value.Warn(It.IsAny<string>())).Callback<string>(_ => completed.TrySetResult());
            checkpointLog.Setup(value => value.Warn(It.Is<string>(message => message.StartsWith("Trade archiving skipped", StringComparison.Ordinal))))
                .Callback<string>(_ => completed.TrySetResult());
            boundary.Setup(value => value.Resolve(Exchange, Symbol, date, TradeDayBoundaryResolutionMode.BestEffort, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new TradeDayBoundary(Exchange, Symbol, date, id, scenario == "unverified" ? null : id,
                    scenario == "unverified" ? "missing boundary" : null));
            using var container = new Container();
            container.Options.AllowOverridingRegistrations = true;
            TradeRecorderCompositionRoot.Configure(container, options);
            container.RegisterInstance(healer);
            container.RegisterInstance(boundary.Object);
            container.Options.RegisterResolveInterceptor((_, _) => archiveLog.Object,
                context => context.Producer.ServiceType == typeof(ILogMachina<TradeDailyArchive>));
            container.Options.RegisterResolveInterceptor((_, _) => checkpointLog.Object,
                context => context.Producer.ServiceType == typeof(ILogMachina<TradeScratchCheckpointLifecycle>));
            var lifecycle = container.GetInstance<ITradeCheckpointLifecycle>();

            var pending = TradeLocalDailyFilePath.BuildPending(rawRoot, Exchange, Symbol, date);
            Directory.CreateDirectory(Path.GetDirectoryName(pending)!);
            var trade = CreateTrade(id, date);
            var rows = scenario == "duplicate" ? new[] { trade, trade } : [trade];
            await File.WriteAllTextAsync(pending, TradeJsonlFile.BuildPayload(rows), token);

            var worker = lifecycle.RunFinalizedFiles(Exchange, [Symbol], stop.Token);
            try
            {
                var winner = await Task.WhenAny(worker, completed.Task).WaitAsync(TimeSpan.FromSeconds(15), token);
                if (winner == worker) await worker;
            }
            finally
            {
                stop.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => worker);
            }
        }

        try
        {
            var second = Day.AddDays(1);
            var third = Day.AddDays(2);
            await Finalize(Day, 1);
            Assert.True(File.Exists(Raw(Day)));
            Assert.False(File.Exists(Zip(Day)));

            await Finalize(Day.AddDays(4), 5, "unverified");
            await Finalize(Day.AddDays(5), 6, "duplicate");
            Assert.True(File.Exists(Raw(Day)));
            Assert.False(File.Exists(Path.ChangeExtension(Raw(Day.AddDays(4)), ".closed-day.json")));
            Assert.False(File.Exists(Path.ChangeExtension(Raw(Day.AddDays(5)), ".closed-day.json")));

            File.SetAttributes(Raw(Day), FileAttributes.ReadOnly);
            try
            {
                await Finalize(second, 2);
                // Windows refuses delete disposition on a read-only file after the ZIP has been published.
                Assert.True(File.Exists(Raw(Day)));
                Assert.True(File.Exists(Zip(Day)));
            }
            finally
            {
                File.SetAttributes(Raw(Day), FileAttributes.Normal);
            }

            await archive.Run(Raw(second), Exchange, Symbol, token);
            Assert.True(File.Exists(Raw(second)));
            Assert.False(File.Exists(Raw(Day)));
            using (var zip = System.IO.Compression.ZipFile.OpenRead(Zip(Day)))
            {
                var entry = Assert.Single(zip.Entries);
                Assert.Equal(Path.GetFileName(Raw(Day)), entry.FullName);
                using var reader = new StreamReader(entry.Open());
                Assert.Equal(TradeJsonlFile.BuildPayload([CreateTrade(1, Day)]), await reader.ReadToEndAsync(token));
            }

            await Finalize(third, 3);
            Assert.True(File.Exists(Raw(third)));
            Assert.True(File.Exists(Zip(second)));
            Assert.False(File.Exists(Raw(second)));
            Assert.False(File.Exists(Zip(third)));

            var restarted = new TradeScratchCheckpointLifecycle(Mock.Of<IClock>(), rawRoot, sink, sink,
                new InMemoryIngestionStateStore(), scanner, healer, boundary.Object, checkpointLog.Object);
            await restarted.TrackAppendedTrades([CreateTrade(1, Day), CreateTrade(2, second)], token);
            await restarted.FlushOnShutdown(token);
            Assert.False(File.Exists(TradeLocalDailyFilePath.BuildScratch(rawRoot, Exchange, Symbol)));
            Assert.False(File.Exists(Raw(Day)));
            Assert.False(File.Exists(Raw(second)));

            // The older raw file can coexist with an already published ZIP after an interruption.
            var original = TradeJsonlFile.BuildPayload([CreateTrade(2, second)]);
            await File.WriteAllTextAsync(Raw(second), original, token);
            using (var canceled = new CancellationTokenSource())
            {
                canceled.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => archive.Run(Raw(third), Exchange, Symbol, canceled.Token));
            }
            Assert.True(File.Exists(Raw(second)));

            var conflicting = original.Replace("100", "101", StringComparison.Ordinal);
            Assert.NotEqual(original, conflicting);
            await File.WriteAllTextAsync(Raw(second), conflicting, token);
            var originalZip = await File.ReadAllBytesAsync(Zip(second), token);
            await archive.Run(Raw(third), Exchange, Symbol, token);
            Assert.Equal(conflicting, await File.ReadAllTextAsync(Raw(second), token));
            Assert.Equal(originalZip, await File.ReadAllBytesAsync(Zip(second), token));

            await File.WriteAllTextAsync(Raw(second), original, token);
            using (File.Open(Raw(second), FileMode.Open, FileAccess.ReadWrite, FileShare.None))
            {
                await archive.Run(Raw(third), Exchange, Symbol, token);
            }
            Assert.Equal(original, await File.ReadAllTextAsync(Raw(second), token));

            await archive.Run(Raw(third), Exchange, Symbol, token);
            Assert.False(File.Exists(Raw(second)));
            Assert.Equal(originalZip, await File.ReadAllBytesAsync(Zip(second), token));
            Assert.True(File.Exists(Raw(third)));
            Assert.Empty(Directory.EnumerateFiles(rawRoot, "*.tmp", SearchOption.AllDirectories));
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Theory]
    [InlineData("malformed")]
    [InlineData("unknown version")]
    [InlineData("other venue")]
    [InlineData("other instrument")]
    [InlineData("other day")]
    [InlineData("wrong count")]
    [InlineData("pending conflict")]
    [InlineData("partial conflict")]
    [InlineData("prefer raw")]
    [InlineData("certified replay without scratch")]
    [InlineData("raw removal in progress")]
    [InlineData("unreadable raw without evidence")]
    [InlineData("noncanonical replay")]
    [InlineData("unrelated filename")]
    public async Task ReplayUsesOnlyMatchingValidEvidenceAndPrefersRaw(string scenario)
    {
        if (!OperatingSystem.IsWindows() && (scenario is "raw removal in progress" or "unreadable raw without evidence"))
        {
            Assert.Skip("Uses Windows file sharing to make the raw file unavailable.");
        }

        var root = ProjectArtifacts.CreateDirectory("closed-day-evidence-").FullName;
        var token = TestContext.Current.CancellationToken;
        var finalized = TradeLocalDailyFilePath.Build(root, Exchange, Symbol, Day);
        var evidencePath = Path.ChangeExtension(finalized, ".closed-day.json");
        var sink = new TradeSinkFileSimple(new TradeSinkFileSimpleOptions(root));
        var lifecycle = new TradeScratchCheckpointLifecycle(Mock.Of<IClock>(), root, sink, sink,
            new InMemoryIngestionStateStore(), null, null, null, Mock.Of<ILogMachina<TradeScratchCheckpointLifecycle>>());

        try
        {
            Directory.CreateDirectory(Path.GetDirectoryName(finalized)!);
            const string valid = """{"Version":1,"Exchange":"Binance","Instrument":"BTC-USDT","UtcDate":"2026-03-12","FirstId":1,"LastId":3,"Count":3}""";
            var body = scenario switch
            {
                "malformed" => "{",
                "unknown version" => valid.Replace("\"Version\":1", "\"Version\":2", StringComparison.Ordinal),
                "other venue" => valid.Replace("Binance", "Stub", StringComparison.Ordinal),
                "other instrument" => valid.Replace("BTC-USDT", "ETH-USDT", StringComparison.Ordinal),
                "other day" or "unrelated filename" => valid.Replace("2026-03-12", "2026-03-13", StringComparison.Ordinal),
                "wrong count" => valid.Replace("\"Count\":3", "\"Count\":2", StringComparison.Ordinal),
                _ => valid,
            };
            if (scenario == "unrelated filename") evidencePath = Path.Combine(Path.GetDirectoryName(evidencePath)!, "2026-03-13.closed-day.json");
            if (scenario != "unreadable raw without evidence") await File.WriteAllTextAsync(evidencePath, body, token);

            var raw = scenario switch
            {
                "pending conflict" => TradeLocalDailyFilePath.BuildPending(root, Exchange, Symbol, Day),
                "partial conflict" => TradeLocalDailyFilePath.BuildPartial(root, Exchange, Symbol, Day),
                "prefer raw" or "raw removal in progress" or "unreadable raw without evidence" => finalized,
                _ => null,
            };
            if (raw is not null) await File.WriteAllTextAsync(raw, TradeJsonlFile.BuildPayload([CreateTrade(1, Day)]), token);

            using var rawReaderBlock = scenario is "raw removal in progress" or "unreadable raw without evidence"
                ? File.Open(finalized, FileMode.Open, FileAccess.Read, FileShare.None) : null;
            var replay = CreateTrade(2, Day);
            if (scenario == "noncanonical replay") replay = WithTradeId(replay, "02");
            await lifecycle.TrackAppendedTrades([replay], token);
            var scratch = TradeLocalDailyFilePath.BuildScratch(root, Exchange, Symbol);
            if (scenario == "unrelated filename")
            {
                await lifecycle.FlushOnShutdown(token);
                Assert.Equal([replay], await TradeJsonlFile.ReadTrades(scratch, token));
            }
            else if (scenario is "certified replay without scratch" or "raw removal in progress")
            {
                await lifecycle.FlushOnShutdown(token);
                Assert.False(File.Exists(scratch));
                Assert.Equal(scenario == "raw removal in progress", File.Exists(finalized));
                Assert.False(File.Exists(TradeLocalDailyFilePath.BuildPending(root, Exchange, Symbol, Day)));
            }
            else if (scenario is "prefer raw" or "noncanonical replay" or "unreadable raw without evidence")
            {
                var error = await Assert.ThrowsAsync<InvalidOperationException>(async () => await lifecycle.FlushOnShutdown(token));
                Assert.Contains(scenario switch
                {
                    "prefer raw" => "already exists",
                    "noncanonical replay" => "conflicts with closed-day evidence",
                    _ => "without verified evidence",
                }, error.Message);
                Assert.False(File.Exists(scratch));
            }
            else
            {
                var error = await Assert.ThrowsAsync<InvalidDataException>(async () => await lifecycle.FlushOnShutdown(token));
                Assert.Contains("closed-day evidence", error.Message, StringComparison.OrdinalIgnoreCase);
                Assert.False(File.Exists(scratch));
            }
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }
}
