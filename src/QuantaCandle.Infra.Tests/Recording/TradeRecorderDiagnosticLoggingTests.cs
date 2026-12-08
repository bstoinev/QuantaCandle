using System.Globalization;
using System.Reflection;
using System.Text.Json;
using System.Xml.Linq;

using LogMachina.NLog;

using Moq;

using NLog;
using NLog.Config;
using NLog.Targets;
using NLog.Targets.Wrappers;

using QuantaCandle.Core;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Pipeline;
using QuantaCandle.Infra.Recording;

namespace QuantaCandle.Infra.Tests.Recording;

/// <summary>
/// Exercises the shipped NLog configuration through the resolved LogMachina provider, including routing and file archival.
/// </summary>
[Collection("Global logging")]
public sealed class TradeRecorderDiagnosticLoggingTests
{
    private static TradeRecorderDiagnostics CreateDiagnostics(bool enabled = true)
    {
        var clock = new Mock<IClock>();
        clock.SetupGet(value => value.UtcNow).Returns(() => DateTimeOffset.UtcNow);
        var result = new TradeRecorderDiagnostics(enabled, clock.Object, new TradePipelineStats(),
            new NLogLogMachina<TradeRecorderDiagnostics>(), new NLogLogMachina<TradeRecorderDiagnosticEvent>());
        return result;
    }

    private static string ReadLog(string path)
    {
        using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        using var reader = new StreamReader(stream);
        var result = reader.ReadToEnd();
        return result;
    }

    private static JsonElement[] ReadRecords(string path)
    {
        // Read before flush/shutdown to verify that each synchronous event is immediately visible to another file handle.
        using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        using var reader = new StreamReader(stream);
        var records = new List<JsonElement>();
        while (reader.ReadLine() is { } line)
        {
            records.Add(JsonSerializer.Deserialize<JsonElement>(line));
        }
        return records.ToArray();
    }

    /// <summary>
    /// Redirects only test destinations and restores all process-wide settings even when a test fails.
    /// </summary>
    private sealed class LoggingScope : IDisposable
    {
        private readonly LoggingConfiguration? _originalConfiguration = LogManager.Configuration;
        private readonly bool? _originalThrowConfigExceptions = LogManager.ThrowConfigExceptions;
        private readonly bool _originalThrowExceptions = LogManager.ThrowExceptions;

        public LoggingScope()
        {
            Directory.CreateDirectory(Path.Combine(Root, "app"));
            Directory.CreateDirectory(Path.Combine(Root, "logs"));
            LogManager.ThrowExceptions = true;
            LogManager.ThrowConfigExceptions = true;
        }

        public string DiagnosticPath => Path.Combine(Root, "logs", "tr-diag.log");
        public string OperationalPath => Path.Combine(Root, "logs", "trade-recorder.log");
        public string Root { get; } = Path.Combine(Path.GetTempPath(), "QuantaCandle.DiagnosticLogging.Tests", Guid.NewGuid().ToString("N"));

        /// <summary>
        /// Loads the application configuration, retaining rules, layouts, wrappers, and archive policies.
        /// </summary>
        public XmlLoggingConfiguration Configure()
        {
            var document = XDocument.Load(Path.Combine(AppContext.BaseDirectory, "TradeRecorder.nlog.config"));
            document.Root!.SetAttributeValue("autoReload", "false");
            var targets = document.Descendants().Where(element => element.Name.LocalName == "target").ToArray();
            var diagnostic = targets.Single(element => (string?)element.Attribute("name") == "diagnostics");
            Assert.Equal("${basedir}/../logs/tr-diag.log", (string?)diagnostic.Attribute("fileName"));
            diagnostic.SetAttributeValue("fileName", ((string)diagnostic.Attribute("fileName")!)
                .Replace("${basedir}", Path.Combine(Root, "app").Replace('\\', '/'), StringComparison.Ordinal));
            targets.Single(element => (string?)element.Attribute("name") == "file").SetAttributeValue("fileName", OperationalPath);
            var configuration = XmlLoggingConfiguration.CreateFromXmlString(document.ToString(), LogManager.LogFactory);
            LogManager.Configuration = configuration;
            return configuration;
        }

        public void Dispose()
        {
            try
            {
                LogManager.Flush();
            }
            finally
            {
                try
                {
                    LogManager.Configuration = _originalConfiguration;
                }
                finally
                {
                    LogManager.ThrowConfigExceptions = _originalThrowConfigExceptions;
                    LogManager.ThrowExceptions = _originalThrowExceptions;
                    Directory.Delete(Root, true);
                }
            }
        }
    }

    [Fact]
    public async Task ConcurrentEventsRemainReadableWhileTargetIsOpen()
    {
        using var scope = new LoggingScope();
        scope.Configure();
        var diagnostics = CreateDiagnostics();
        diagnostics.Write("STARTUP");
        using var reader = new FileStream(scope.DiagnosticPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        await Task.WhenAll(Enumerable.Range(0, 32).Select(index => Task.Run(
            () => diagnostics.Write("CONNECTED", new { index }), TestContext.Current.CancellationToken)));
        var records = ReadRecords(scope.DiagnosticPath);
        Assert.Equal(33, records.Length);
        Assert.Equal(32, records.Skip(1).Select(record => record.GetProperty("details").GetProperty("index").GetInt32()).Distinct().Count());
    }

    [Fact]
    public void ConfigurationKeepsDiagnosticsSynchronousAndOperationalTargetsAsynchronous()
    {
        using var scope = new LoggingScope();
        var configuration = scope.Configure();
        var diagnostic = Assert.IsType<FileTarget>(configuration.FindTargetByName("diagnostics"));
        Assert.Equal(Path.GetFullPath(scope.DiagnosticPath), Path.GetFullPath(diagnostic.FileName.Render(LogEventInfo.CreateNullEvent())));
        Assert.Equal("${message}", diagnostic.Layout.ToString());
        Assert.True(diagnostic.AutoFlush);
        Assert.Equal(25 * 1024 * 1024, diagnostic.ArchiveAboveSize);
        Assert.True(diagnostic.ArchiveOldFileOnStartup);
        Assert.Equal("_{1:yyyyMMddHHmm}_{0:00}", diagnostic.ArchiveSuffixFormat);
        Assert.IsType<FileTarget>(Assert.IsType<AsyncTargetWrapper>(configuration.FindTargetByName("file")).WrappedTarget);
        Assert.IsType<ColoredConsoleTarget>(Assert.IsType<AsyncTargetWrapper>(configuration.FindTargetByName("console")).WrappedTarget);
        var version = typeof(LogManager).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()!.InformationalVersion;
        Assert.StartsWith("6.1.1", version);
    }

    [Fact]
    public void DiagnosticEventsAreExclusiveAndOperationalFailuresReachRegularTargets()
    {
        var originalOutput = Console.Out;
        using var output = new StringWriter(CultureInfo.InvariantCulture);
        Console.SetOut(output);
        try
        {
            using var scope = new LoggingScope();
            scope.Configure();
            var diagnostics = CreateDiagnostics();
            diagnostics.Write("CONNECTED", new { note = "first\nsecond" });
            var record = Assert.Single(ReadRecords(scope.DiagnosticPath));
            Assert.Equal("CONNECTED", record.GetProperty("eventName").GetString());
            Assert.Equal("first\nsecond", record.GetProperty("details").GetProperty("note").GetString());
            LogManager.Flush();
            Assert.False(File.Exists(scope.OperationalPath));
            Assert.Equal(string.Empty, output.ToString());

            // A serialization failure exercises the diagnostics implementation's actual operational warning/error path.
            diagnostics.Write("CONNECTED", new { invalidNumber = double.NaN });
            LogManager.Flush();
            var regularLog = ReadLog(scope.OperationalPath);
            Assert.Contains("Recorder diagnostics could not be written", regularLog);
            Assert.Contains("ArgumentException", regularLog);
            Assert.Contains("Recorder diagnostics could not be written", output.ToString());
            Assert.Contains("ArgumentException", output.ToString());
            Assert.DoesNotContain("timestampUtc", regularLog);
            Assert.DoesNotContain("timestampUtc", output.ToString());
            Assert.Single(ReadRecords(scope.DiagnosticPath));
        }
        finally
        {
            Console.SetOut(originalOutput);
        }
    }

    [Fact]
    public void DisabledDiagnosticsDoesNotCreateDiagnosticLog()
    {
        using var scope = new LoggingScope();
        scope.Configure();
        var diagnostics = CreateDiagnostics(false);
        diagnostics.Write("STARTUP");
        diagnostics.CompleteCheckpoint(null, 0, null, null);
        diagnostics.Write("SHUTDOWN_COMPLETED");
        Assert.False(File.Exists(scope.DiagnosticPath));
    }

    [Fact]
    public void LogMachinaRoutesByFullTypeNameAndRendersShortLoggerName()
    {
        using var scope = new LoggingScope();
        var configuration = scope.Configure();
        var fullName = new MemoryTarget("fullName") { Layout = "${logger}|${message}" };
        var shortName = new MemoryTarget("shortName") { Layout = "${logger}|${message}" };
        configuration.AddRule(LogLevel.Debug, LogLevel.Fatal, fullName, typeof(TradeRecorderDiagnosticEvent).FullName!, final: true);
        configuration.AddRule(LogLevel.Debug, LogLevel.Fatal, shortName, nameof(TradeRecorderDiagnosticEvent), final: true);
        // Probe before the shipped final rule, without changing its routing identity.
        var fullNameRule = configuration.LoggingRules[^2];
        configuration.LoggingRules.Remove(fullNameRule);
        configuration.LoggingRules.Insert(0, fullNameRule);
        LogManager.ReconfigExistingLoggers();
        new NLogLogMachina<TradeRecorderDiagnosticEvent>().Debug("identity probe");
        Assert.Equal("TradeRecorderDiagnosticEvent|identity probe", Assert.Single(fullName.Logs));
        Assert.Empty(shortName.Logs);
    }

    [Fact]
    public async Task NLogFileFailureDoesNotInterruptTradePersistence()
    {
        using var scope = new LoggingScope();
        scope.Configure();
        // Keep the diagnostic target unusable while leaving the operational targets and trade storage available.
        Directory.CreateDirectory(scope.DiagnosticPath);
        var diagnostics = CreateDiagnostics();
        var lifecycle = new TradeScratchCheckpointLifecycle(Mock.Of<IClock>(), scope.Root, new TradeSinkNull(), new TradeSinkNull(),
            new InMemoryIngestionStateStore(), null, null, null, Mock.Of<LogMachina.ILogMachina<TradeScratchCheckpointLifecycle>>(), diagnostics);
        var trade = new TradeInfo(new TradeKey(new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"), "1"), DateTimeOffset.UtcNow, 1m, 1m, false);
        await lifecycle.TrackAppendedTrades([trade], TestContext.Current.CancellationToken);
        await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
        var path = TradeLocalDailyFilePath.BuildScratch(scope.Root, trade.Key.Exchange, trade.Key.Symbol);
        Assert.Equal(trade, Assert.Single(await TradeJsonlFile.ReadTrades(path, TestContext.Current.CancellationToken)));
        LogManager.Flush();
        Assert.Contains("Recorder diagnostics could not be written", ReadLog(scope.OperationalPath));
    }

    [Fact]
    public void SizeArchivalPreservesRecordsAndKeepsActiveFilename()
    {
        using var scope = new LoggingScope();
        var configuration = scope.Configure();
        var diagnostic = Assert.IsType<FileTarget>(configuration.FindTargetByName("diagnostics"));
        var diagnostics = CreateDiagnostics();
        // Exercise the configured 25 MiB threshold without lowering it for the test.
        diagnostics.Write("CONNECTED", new { payload = new string('x', checked((int)diagnostic.ArchiveAboveSize - 4096)) });
        Assert.Empty(Directory.GetFiles(Path.GetDirectoryName(scope.DiagnosticPath)!, "tr-diag_*.log"));
        diagnostics.Write("RECONNECTED", new { payload = new string('y', 8192) });
        diagnostics.Write("SHUTDOWN_COMPLETED");
        var archives = Directory.GetFiles(Path.GetDirectoryName(scope.DiagnosticPath)!, "tr-diag_*.log");
        var archive = Assert.Single(archives);
        Assert.Matches(@"^tr-diag_\d{12}_\d+\.log$", Path.GetFileName(archive));
        Assert.Equal(Path.GetDirectoryName(scope.DiagnosticPath), Path.GetDirectoryName(archive));
        var records = ReadRecords(archive).Concat(ReadRecords(scope.DiagnosticPath)).ToArray();
        Assert.Equal(new[] { "CONNECTED", "RECONNECTED", "SHUTDOWN_COMPLETED" },
            records.Select(record => record.GetProperty("eventName").GetString()));
        Assert.Contains(ReadRecords(scope.DiagnosticPath), record => record.GetProperty("eventName").GetString() == "SHUTDOWN_COMPLETED");
        Assert.Equal("tr-diag.log", Path.GetFileName(scope.DiagnosticPath));
    }

    [Fact]
    public void StartupArchivesSmallExistingFileAndKeepsActiveFilename()
    {
        using var scope = new LoggingScope();
        File.WriteAllText(scope.DiagnosticPath, "previous run\n");
        for (var restart = 0; restart < 3; restart++)
        {
            scope.Configure();
            CreateDiagnostics().Write("STARTUP", new { restart });
            var record = Assert.Single(ReadRecords(scope.DiagnosticPath));
            Assert.Equal(restart, record.GetProperty("details").GetProperty("restart").GetInt32());
            var archives = Directory.GetFiles(Path.GetDirectoryName(scope.DiagnosticPath)!, "tr-diag_*.log");
            Assert.Equal(restart + 1, archives.Length);
            Assert.All(archives, path => Assert.Matches(@"^tr-diag_\d{12}_\d+\.log$", Path.GetFileName(path)));
        }
        var allArchives = Directory.GetFiles(scope.Root, "tr-diag_*.log", SearchOption.AllDirectories);
        Assert.Equal(3, allArchives.Length);
        Assert.All(allArchives, path => Assert.Equal(Path.GetDirectoryName(scope.DiagnosticPath), Path.GetDirectoryName(path)));
        Assert.Contains(allArchives, path => File.ReadAllText(path) == "previous run\n");
        Assert.Equal(4, Directory.GetFiles(Path.GetDirectoryName(scope.DiagnosticPath)!, "tr-diag*.log").Length);
    }
}
