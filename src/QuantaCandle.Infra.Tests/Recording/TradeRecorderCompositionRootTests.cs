using System.Text.Json;

using LogMachina;

using Moq;

using SimpleInjector;

using QuantaCandle.Core;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Options;
using QuantaCandle.Infra.Pipeline;
using QuantaCandle.Infra.Recording;

namespace QuantaCandle.Infra.Tests.Recording;

/// <summary>
/// Verifies Simple Injector can compose the recorder runtime for the S3 sink.
/// </summary>
public sealed class TradeRecorderCompositionRootTests
{
    [Theory]
    [InlineData(true, "--diagnostics")]
    [InlineData(true, "--diagnostics", "true")]
    [InlineData(false, "--diagnostics", "false")]
    [InlineData(false)]
    public async Task ConfiguredDiagnosticsEmitsStartupBeforeCollectionBegins(bool enabled, params string[] diagnosticsArguments)
    {
        var root = ProjectArtifacts.CreateDirectory("QuantaCandle.Diagnostics.Composition.Tests-").FullName;
        Directory.CreateDirectory(root);
        try
        {
            using var container = new Container();
            container.Options.AllowOverridingRegistrations = true;
            var arguments = new[] { "BTCUSDT", "-x", "Stub", "--outDir", root, "--rate", "0", "--checkpointInterval", "5m" }
                .Concat(diagnosticsArguments).ToArray();
            var options = TradeRecorderCommand.Parse(arguments);
            TradeRecorderCompositionRoot.Configure(container, options);
            var events = new Mock<ILogMachina<TradeRecorderDiagnosticEvent>>();
            container.Options.RegisterResolveInterceptor((_, _) => events.Object,
                context => context.Producer.ServiceType == typeof(ILogMachina<TradeRecorderDiagnosticEvent>));
            var clock = new Mock<IClock>();
            clock.SetupGet(value => value.UtcNow).Returns(new DateTimeOffset(2026, 3, 12, 23, 30, 0, TimeSpan.FromHours(-2)));
            container.RegisterInstance(clock.Object);
            var enteredStartup = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseStartup = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var startup = new Mock<ITradeRecorderStartupTask>();
            startup.Setup(value => value.Run(It.IsAny<ExchangeId>(), It.IsAny<IReadOnlyList<Instrument>>(), It.IsAny<CancellationToken>()))
                .Callback(() => enteredStartup.TrySetResult()).Returns(() => new ValueTask(releaseStartup.Task));
            container.RegisterInstance(startup.Object);
            container.RegisterSingleton<TradeCollectorHostedService>();
            container.Verify();
            var diagnostics = container.GetInstance<ITradeRecorderDiagnostics>();
            Assert.Same(container.GetInstance<TradeRecorderDiagnostics>(), diagnostics);
            Assert.Equal(enabled, diagnostics.Enabled);
            var service = container.GetInstance<TradeCollectorHostedService>();
            await service.StartAsync(TestContext.Current.CancellationToken);
            try
            {
                await enteredStartup.Task.WaitAsync(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
                if (enabled)
                {
                    var invocation = Assert.Single(events.Invocations);
                    Assert.Equal(nameof(ILogMachina.Debug), invocation.Method.Name);
                    var record = JsonSerializer.Deserialize<JsonElement>(Assert.IsType<string>(Assert.Single(invocation.Arguments)));
                    Assert.Equal(new DateTimeOffset(2026, 3, 13, 1, 30, 0, TimeSpan.Zero), record.GetProperty("timestampUtc").GetDateTimeOffset());
                    Assert.Equal("STARTUP", record.GetProperty("eventName").GetString());
                }
                else
                {
                    events.VerifyNoOtherCalls();
                }
            }
            finally
            {
                releaseStartup.TrySetResult();
                await service.StopAsync(TestContext.Current.CancellationToken).WaitAsync(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
            }
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Theory]
    [InlineData("Binance", "file")]
    [InlineData("Binance", "null")]
    [InlineData("Stub", "file")]
    public void ConfigureUsesNativeArchiveOnlyForWindowsBinanceFileSink(string exchange, string sink)
    {
        using var container = new Container();
        var options = TradeRecorderCommand.Parse(["BTCUSDT", "-x", exchange, "--sink", sink, "--outDir", "trade data"]);

        TradeRecorderCompositionRoot.Configure(container, options);
        container.Verify();

        var archive = container.GetRegistration(typeof(QuantaCandle.Infra.Storage.TradeDailyArchive), throwOnFailure: false);
        Assert.Equal(OperatingSystem.IsWindows() && exchange == "Binance" && sink == "file", archive is not null);
    }

    [Fact]
    public void ConfigureUsesFileSinkWhenSinkOptionIsOmitted()
    {
        using var container = new Container();
        var options = TradeRecorderCommand.Parse(
        [
            "BTCUSDT",
            "--exchange", "stub",
        ]);

        TradeRecorderCompositionRoot.Configure(container, options);

        container.Verify();

        var checkpointLifecycle = container.GetInstance<ITradeCheckpointLifecycle>();
        var startupTask = container.GetInstance<ITradeRecorderStartupTask>();
        var sink = container.GetInstance<ITradeFinalizedFileDispatcher>();
        var snapshotDispatcher = container.GetInstance<ITradeSnapshotFileDispatcher>();

        Assert.IsType<TradeScratchCheckpointLifecycle>(checkpointLifecycle);
        Assert.IsType<TradeFinalizedFileStartupDispatcher>(startupTask);
        Assert.IsType<TradeSinkFileSimple>(sink);
        Assert.IsType<TradeSinkFileSimple>(snapshotDispatcher);
    }

    [Fact]
    public void ConfigureUsesNullSinkWhenExplicitNullSinkIsRequested()
    {
        using var container = new Container();
        var options = TradeRecorderCommand.Parse(
        [
            "BTCUSDT",
            "--exchange", "stub",
            "--sink", "null",
        ]);

        TradeRecorderCompositionRoot.Configure(container, options);

        container.Verify();

        var checkpointLifecycle = container.GetInstance<ITradeCheckpointLifecycle>();
        var startupTask = container.GetInstance<ITradeRecorderStartupTask>();
        var sink = container.GetInstance<ITradeFinalizedFileDispatcher>();
        var snapshotDispatcher = container.GetInstance<ITradeSnapshotFileDispatcher>();

        Assert.IsType<NullTradeCheckpointLifecycle>(checkpointLifecycle);
        Assert.IsType<NullTradeRecorderStartupTask>(startupTask);
        Assert.IsType<TradeSinkNull>(sink);
        Assert.IsType<TradeSinkNull>(snapshotDispatcher);
    }

    [Fact]
    public void ConfigureAllowsResolvingS3SinkComposition()
    {
        var previousAwsRegion = Environment.GetEnvironmentVariable("AWS_REGION");

        Environment.SetEnvironmentVariable("AWS_REGION", "us-east-1");

        try
        {
            using var container = new Container();
            var options = new TradeRecorderRunOptions(Duration: null,
                CacheSize: 1024,
                new CollectorOptions(Instruments: ["BTC-USDT"], ChannelCapacity: 100, BatchSize: 100, FlushInterval: TimeSpan.FromSeconds(1), CheckpointInterval: TimeSpan.FromHours(1)),
                new RetryOptions(InitialDelay: TimeSpan.FromMilliseconds(100), MaxDelay: TimeSpan.FromSeconds(5)),
                new TradeRecorderSourceRegistration(BinanceOptions: null,
                    StubOptions: new TradeSourceStubOptions(Exchange: new ExchangeId("Stub"), TradesPerSecond: 1, StartPrice: 50_000m, PriceStep: 0.01m, Quantity: 0.001m)),
                new TradeRecorderSinkRegistration(FileOptions: null, S3Options: new TradeSinkS3SimpleOptions(BucketName: "bucket-name", Prefix: "trades", LocalRootDirectory: "trade-data", CheckpointInterval: TimeSpan.FromHours(1))));

            TradeRecorderCompositionRoot.Configure(container, options);

            container.Verify();

            var ingestionStateStore = container.GetInstance<IIngestionStateStore>();
            var checkpointLifecycle = container.GetInstance<ITradeCheckpointLifecycle>();
            var startupTask = container.GetInstance<ITradeRecorderStartupTask>();
            var uploader = container.GetInstance<IS3ObjectUploader>();
            var sink = container.GetInstance<ITradeFinalizedFileDispatcher>();
            var snapshotDispatcher = container.GetInstance<ITradeSnapshotFileDispatcher>();

            Assert.IsType<LocalFileIngestionStateStore>(ingestionStateStore);
            Assert.IsType<TradeScratchCheckpointLifecycle>(checkpointLifecycle);
            Assert.IsType<TradeFinalizedFileStartupDispatcher>(startupTask);
            Assert.IsType<AwsS3Uploader>(uploader);
            Assert.IsType<TradeSinkS3Simple>(sink);
            Assert.IsType<TradeSinkS3Simple>(snapshotDispatcher);
        }
        finally
        {
            Environment.SetEnvironmentVariable("AWS_REGION", previousAwsRegion);
        }
    }
}
