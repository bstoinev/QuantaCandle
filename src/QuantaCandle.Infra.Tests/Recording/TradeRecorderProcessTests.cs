using System.Diagnostics;
using System.Text;
using System.Text.Json;

using QuantaCandle.Core.Trading;

namespace QuantaCandle.Infra.Tests.Recording;

/// <summary>
/// Verifies actual recorder exit codes and diagnostics when existing scratch data is recovered or rejected.
/// </summary>
public sealed class TradeRecorderProcessTests
{
    private static string CreateRoot()
    {
        var result = ProjectArtifacts.CreateDirectory("QuantaCandle.Recorder.Process.Tests-").FullName;
        Directory.CreateDirectory(result);
        return result;
    }

    private static async Task<(int ExitCode, string Output)> RunRecorder(string root, bool failDuringRuntime)
    {
        var frameworkDirectory = new DirectoryInfo(AppContext.BaseDirectory);
        var recorderPath = Path.Combine(frameworkDirectory.Parent!.Parent!.Parent!.FullName, "QuantaCandle.TradeRecorder",
            frameworkDirectory.Parent.Name, frameworkDirectory.Name, "tr.dll");
        // Each process gets its own basedir and sibling logs, so NLog startup archival cannot race other tests.
        var appDirectory = Path.Combine(root, "app");
        Directory.CreateDirectory(appDirectory);
        foreach (var file in Directory.GetFiles(Path.GetDirectoryName(recorderPath)!))
        {
            File.Copy(file, Path.Combine(appDirectory, Path.GetFileName(file)));
        }
        recorderPath = Path.Combine(appDirectory, "tr.dll");
        var startInfo = new ProcessStartInfo("dotnet")
        {
            RedirectStandardError = true,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            UseShellExecute = false,
            WorkingDirectory = root,
            CreateNoWindow = true,
        };
        foreach (var argument in new[] { recorderPath, "BTCUSDT", "--exchange", "Stub", "--outDir", root, "--diagnostics", "--rate", "10" })
        {
            startInfo.ArgumentList.Add(argument);
        }

        foreach (var argument in failDuringRuntime ? new[] { "--batchSize", "1", "--cacheSize", "1" } : new[] { "--duration", "1s" })
        {
            startInfo.ArgumentList.Add(argument);
        }

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(20));
        ProjectArtifacts.ConfigureChild(startInfo);
        using var process = Process.Start(startInfo)!;
        var output = process.StandardOutput.ReadToEndAsync(timeout.Token);
        var error = process.StandardError.ReadToEndAsync(timeout.Token);
        try
        {
            await process.WaitForExitAsync(timeout.Token);
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync(TestContext.Current.CancellationToken);
            }
        }

        var result = (process.ExitCode, await output + await error);
        return result;
    }

    private static async Task<(string Path, byte[] Original)> SeedScratch(string root, string suffix)
    {
        var path = TradeLocalDailyFilePath.BuildScratch(root, new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"));
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        var trade = new TradeInfo(new TradeKey(new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"), "1000000000"),
            DateTimeOffset.UtcNow, 1m, 1m, false);
        var original = Encoding.UTF8.GetBytes(TradeJsonlFile.BuildPayload([trade]) + suffix);
        await File.WriteAllBytesAsync(path, original, TestContext.Current.CancellationToken);
        var result = (path, original);
        return result;
    }

    [Theory]
    [InlineData("")]
    [InlineData("{\"tradeId\":\"1000000001\",\"quantity\":1\0\0")]
    public async Task RecorderRecoversExistingScratchAndExitsSuccessfully(string suffix)
    {
        var root = CreateRoot();
        try
        {
            var (path, original) = await SeedScratch(root, suffix);
            var (exitCode, output) = await RunRecorder(root, false);
            Assert.True(exitCode == 0, output);
            var trades = new List<TradeInfo>();
            foreach (var tradeFile in Directory.GetFiles(Path.GetDirectoryName(path)!, "*.jsonl"))
            {
                trades.AddRange(await TradeJsonlFile.ReadTrades(tradeFile, TestContext.Current.CancellationToken));
            }
            Assert.Contains(trades, trade => trade.Key.TradeId == "1000000000");
            Assert.Equal(trades.Count, trades.Select(trade => trade.Key).Distinct().Count());
            if (suffix.Length > 0)
            {
                var backup = Assert.Single(Directory.GetFiles(Path.GetDirectoryName(path)!, "*.bak"));
                Assert.Equal(original, await File.ReadAllBytesAsync(backup, TestContext.Current.CancellationToken));
            }
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RecorderPersistenceFailureReturnsNonzeroWithoutSuccessMessage(bool failDuringRuntime)
    {
        var root = CreateRoot();
        try
        {
            var (path, original) = await SeedScratch(root, "{\"price\":1\0,\"quantity\":2}\r\n{\"tradeId\":\"later\"}\r\n");
            var (exitCode, output) = await RunRecorder(root, failDuringRuntime);
            Assert.True(exitCode != 0, output);
            Assert.DoesNotContain("execution completed successfully", output, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(original, await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken));
            var events = File.ReadLines(Path.Combine(root, "logs", "tr-diag.log"))
                .Select(line => JsonSerializer.Deserialize<JsonElement>(line)).ToArray();
            Assert.Single(events, record => record.GetProperty("eventName").GetString() == "SHUTDOWN_FAILED");
            Assert.Contains(events, record => record.GetProperty("eventName").GetString() == "FATAL_ERROR");
            Assert.DoesNotContain(events, record => record.GetProperty("eventName").GetString() == "SHUTDOWN_COMPLETED");
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }
}
