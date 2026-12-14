using System.Text;

using LogMachina;

using Moq;

using QuantaCandle.Core;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Pipeline;

namespace QuantaCandle.Infra.Tests.Storage;

/// <summary>
/// Verifies conservative EOF recovery, byte-exact backups, and preservation of valid scratch trade identities.
/// </summary>
public sealed class TradeScratchFileRecoveryTests
{
    private static TradeInfo CreateTrade(string id) => new(new TradeKey(new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"), id),
        new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero).AddSeconds(long.Parse(id)), 1m, 1m, false);

    private static string CreateRoot()
    {
        var result = ProjectArtifacts.CreateDirectory("QuantaCandle.Recovery.Tests-").FullName;
        Directory.CreateDirectory(result);
        return result;
    }

    [Fact]
    public async Task RecoveryPreservesValidBytesAcrossReadBufferBoundaries()
    {
        var root = CreateRoot();
        try
        {
            var path = Path.Combine(root, "qc-scratch.jsonl");
            var valid = Encoding.UTF8.GetBytes(TradeJsonlFile.BuildPayload(Enumerable.Range(1, 2000).Select(index => CreateTrade(index.ToString())).ToArray()));
            var original = valid.Concat(Encoding.UTF8.GetBytes("{\"tradeId\":\"2001")).ToArray();
            await File.WriteAllBytesAsync(path, original, TestContext.Current.CancellationToken);
            var metadata = await TradeJsonlFile.TryReadScratchCheckpointMetadata(path, TestContext.Current.CancellationToken);
            Assert.Equal("2000", metadata?.LastRecordedTrade.Key.TradeId);
            Assert.Equal(valid, await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken));
            Assert.Equal(original, await File.ReadAllBytesAsync(Assert.Single(Directory.GetFiles(root, "*.bak")), TestContext.Current.CancellationToken));
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task AppendEscapesNulCharactersInsteadOfWritingRawNulBytes()
    {
        var root = CreateRoot();
        try
        {
            var path = Path.Combine(root, "qc-scratch.jsonl");
            var trade = new TradeInfo(new TradeKey(new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"), "opaque\0id"),
                DateTimeOffset.UtcNow, 1m, 1m, false);
            await TradeJsonlFile.AppendTrades(path, [trade], TestContext.Current.CancellationToken);
            Assert.DoesNotContain((byte)0, await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken));
            var metadata = await TradeJsonlFile.TryReadScratchCheckpointMetadata(path, TestContext.Current.CancellationToken);
            Assert.Equal(trade.Key, metadata?.LastRecordedTrade.Key);
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ValidExistingScratchIsUnchangedIncludingLegacyBomAndLf(bool legacy)
    {
        var root = CreateRoot();
        try
        {
            var path = Path.Combine(root, "qc-scratch.jsonl");
            var payload = TradeJsonlFile.BuildPayload([CreateTrade("1"), CreateTrade("2")]);
            var original = legacy ? Encoding.UTF8.GetPreamble().Concat(Encoding.UTF8.GetBytes(payload.Replace("\r\n", "\n"))).ToArray()
                : Encoding.UTF8.GetBytes(payload);
            await File.WriteAllBytesAsync(path, original, TestContext.Current.CancellationToken);
            var metadata = await TradeJsonlFile.TryReadScratchCheckpointMetadata(path, TestContext.Current.CancellationToken);
            Assert.Equal("2", metadata?.LastRecordedTrade.Key.TradeId);
            Assert.Equal(original, await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken));
            Assert.Empty(Directory.GetFiles(root, "*.bak"));
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Theory]
    [InlineData("{")]
    [InlineData("{\"tradeId\":\"2\",\"quantity\":1e")]
    [InlineData("{\"tradeId\":\"2\",\"quantity\":1\0\0\0")]
    public async Task IncompleteFinalRecordIsQuarantinedBeforeCheckpointAndShutdown(string suffix)
    {
        var root = CreateRoot();
        try
        {
            var path = TradeLocalDailyFilePath.BuildScratch(root, new ExchangeId("Stub"), Instrument.Parse("BTC-USDT"));
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            var original = Encoding.UTF8.GetBytes(TradeJsonlFile.BuildPayload([CreateTrade("1")]) + suffix);
            await File.WriteAllBytesAsync(path, original, TestContext.Current.CancellationToken);
            var log = new Mock<ILogMachina<TradeScratchCheckpointLifecycle>>();
            var lifecycle = new TradeScratchCheckpointLifecycle(Mock.Of<IClock>(), root, new TradeSinkNull(), new TradeSinkNull(),
                new InMemoryIngestionStateStore(), null, null, null, log.Object);
            await lifecycle.TrackAppendedTrades([CreateTrade("1"), CreateTrade("2"), CreateTrade("3")], TestContext.Current.CancellationToken);
            await lifecycle.CheckpointActive(TestContext.Current.CancellationToken);
            await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
            await lifecycle.FlushOnShutdown(TestContext.Current.CancellationToken);
            var trades = await TradeJsonlFile.ReadTrades(path, TestContext.Current.CancellationToken);
            Assert.Equal(["1", "2", "3"], trades.Select(trade => trade.Key.TradeId));
            var backup = Assert.Single(Directory.GetFiles(Path.GetDirectoryName(path)!, "*.bak"));
            Assert.Equal(original, await File.ReadAllBytesAsync(backup, TestContext.Current.CancellationToken));
            log.Verify(value => value.Warn(It.Is<string>(message => message.Contains("EOF recovery") && message.Contains("backup="))), Times.Once);
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Theory]
    [InlineData("")]
    [InlineData("\0\0\0")]
    public async Task CompleteFinalRecordWithoutDelimiterIsPreservedBeforeAppending(string padding)
    {
        var root = CreateRoot();
        try
        {
            var path = Path.Combine(root, "qc-scratch.jsonl");
            var payload = TradeJsonlFile.BuildPayload([CreateTrade("1"), CreateTrade("2")]).TrimEnd('\r', '\n') + padding;
            var original = Encoding.UTF8.GetBytes(payload);
            await File.WriteAllBytesAsync(path, original, TestContext.Current.CancellationToken);
            var metadata = await TradeJsonlFile.TryReadScratchCheckpointMetadata(path, TestContext.Current.CancellationToken);
            Assert.Equal("2", metadata?.LastRecordedTrade.Key.TradeId);
            await TradeJsonlFile.AppendTrades(path, [CreateTrade("3")], TestContext.Current.CancellationToken);
            Assert.Equal(["1", "2", "3"], (await TradeJsonlFile.ReadTrades(path, TestContext.Current.CancellationToken)).Select(trade => trade.Key.TradeId));
            Assert.Equal(original, await File.ReadAllBytesAsync(Assert.Single(Directory.GetFiles(root, "*.bak")), TestContext.Current.CancellationToken));
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Theory]
    [InlineData("{\"price\":1oops}", false)]
    [InlineData("{\"price\":1\0,\"quantity\":2}", false)]
    [InlineData("{\"price\":1oops}", true)]
    [InlineData("{\"price\":1\0,\"quantity\":2}", true)]
    [InlineData("{\"tradeId\":\"2\"}", false)]
    [InlineData("{\"tradeId\":\"2\"", true)]
    public async Task AmbiguousCorruptionFailsWithoutModifyingOriginal(string damaged, bool followedByValidRecord)
    {
        var root = CreateRoot();
        try
        {
            var path = Path.Combine(root, "qc-scratch.jsonl");
            var payload = TradeJsonlFile.BuildPayload([CreateTrade("1")]) + damaged
                + (followedByValidRecord ? "\r\n" + TradeJsonlFile.BuildPayload([CreateTrade("3")]) : "");
            var original = Encoding.UTF8.GetBytes(payload);
            await File.WriteAllBytesAsync(path, original, TestContext.Current.CancellationToken);
            var exception = await Assert.ThrowsAsync<InvalidDataException>(() => TradeJsonlFile.TryReadScratchCheckpointMetadata(path, TestContext.Current.CancellationToken));
            Assert.Contains("line 2", exception.Message);
            Assert.Contains("No data was changed", exception.Message);
            Assert.Equal(original, await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken));
            Assert.Empty(Directory.GetFiles(root, "*.bak"));
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task CancelledRecoveryLeavesOriginalUntouched()
    {
        var root = CreateRoot();
        try
        {
            var path = Path.Combine(root, "qc-scratch.jsonl");
            var original = Encoding.UTF8.GetBytes(TradeJsonlFile.BuildPayload([CreateTrade("1")]) + "{");
            await File.WriteAllBytesAsync(path, original, TestContext.Current.CancellationToken);
            using var cancellation = new CancellationTokenSource();
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => TradeJsonlFile.TryReadScratchCheckpointMetadata(path, cancellation.Token));
            Assert.Equal(original, await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken));
            Assert.Empty(Directory.GetFiles(root, "*.bak"));
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }
}
