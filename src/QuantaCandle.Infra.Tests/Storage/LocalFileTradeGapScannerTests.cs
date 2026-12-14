using System.Globalization;
using System.Text.Json;

using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Storage;

namespace QuantaCandle.Infra.Tests.Storage;

/// <summary>
/// Verifies streaming interval aggregation and equivalence with the original sort-based scanner.
/// </summary>
public sealed class LocalFileTradeGapScannerTests
{
    public static IEnumerable<object[]> IntervalArrivalCases()
    {
        var ascending = Enumerable.Range(100, 200).Select(id => (long)id).ToArray();
        var shuffled = ascending.ToArray();
        new Random(7341).Shuffle(shuffled);

        yield return [ascending, Array.Empty<long>()];
        yield return [ascending.Reverse().ToArray(), Array.Empty<long>()];
        yield return [shuffled, Array.Empty<long>()];
        yield return [new long[] { 108, 100, 101, 104, 105, 109, 115 }, new long[] { 102, 103, 106, 107, 110, 114 }];
        yield return [new long[] { 102, 101, 103, 100, 104, 108 }, new long[] { 105, 107 }];
        yield return [new long[] { 100, 101, 104, 105, 103, 102, 108, 104 }, new long[] { 106, 107 }];
        yield return [new long[] { 100, 110, 101, 109, 103, 107, 102, 108 }, new long[] { 104, 106 }];
        yield return [new long[] { 100, 104, 102, 101, 103 }, Array.Empty<long>()];
        yield return [new long[] { 100, 101, 102, 100, 102, 101, 106, 108, 107, 106, 108 }, new long[] { 103, 105 }];
        yield return [new long[] { long.MaxValue, long.MaxValue - 4, long.MaxValue - 3, long.MaxValue - 1, long.MaxValue - 3 },
            new long[] { long.MaxValue - 2, long.MaxValue - 2 }];
        yield return [new long[] { long.MaxValue - 1, long.MaxValue, long.MaxValue - 2, long.MaxValue }, Array.Empty<long>()];
        yield return [new long[] { 0, 2, 1, 5, long.MaxValue }, new long[] { 3, 4, 6, long.MaxValue - 1 }];
    }

    [Theory]
    [MemberData(nameof(IntervalArrivalCases))]
    public async Task ArrivalOrderProducesExpectedMissingRanges(long[] ids, long[] missingEndpoints)
    {
        var root = CreateTempRoot();
        try
        {
            await WriteTradeFileAsync(root, "BTC-USDT", "2026-03-12.jsonl",
                ids.Select(id => Trade("binance", "BTC-USDT", id.ToString(CultureInfo.InvariantCulture), "2026-03-12T00:00:00Z")).ToArray());

            var request = new TradeGapScanRequest(root, [], []);
            var result = await new LocalFileTradeGapScanner().Scan(request, CancellationToken.None);

            Assert.Equal(missingEndpoints, result.DetectedGaps.SelectMany(gap => new[]
            {
                gap.MissingTradeIds!.Value.FirstTradeId, gap.MissingTradeIds.Value.LastTradeId,
            }));
            AssertEquivalent(await ReferenceScan(request), result);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task BoundaryDuplicatesSelectTimestampThenOrdinalPathThenPhysicalLine()
    {
        var root = CreateTempRoot();
        try
        {
            // Endpoints are duplicated after extension and after bridging. Interior duplicates are irrelevant.
            await WriteTradeFileAsync(root, "BTC-USDT", "a.jsonl",
                Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:00Z"),
                Trade("binance", "BTC-USDT", "102", "2026-03-12T00:00:09Z"),
                Trade("binance", "BTC-USDT", "101", "2026-03-12T00:00:01Z"),
                Trade("binance", "BTC-USDT", "00102", "2026-03-12T00:00:02Z"),
                Trade("binance", "BTC-USDT", "000102", "2026-03-12T00:00:02Z"),
                Trade("binance", "BTC-USDT", "106", "2026-03-12T00:00:10Z"),
                Trade("binance", "BTC-USDT", "108", "2026-03-12T00:00:12Z"),
                Trade("binance", "BTC-USDT", "107", "2026-03-12T00:00:11Z"),
                Trade("binance", "BTC-USDT", "00106", "2026-03-12T00:00:06Z"),
                Trade("binance", "BTC-USDT", "000106", "2026-03-12T00:00:06Z"));
            await WriteTradeFileAsync(root, "BTC-USDT", "b.jsonl",
                Trade("binance", "BTC-USDT", "102", "2026-03-12T00:00:02Z"),
                Trade("binance", "BTC-USDT", "106", "2026-03-12T00:00:06Z"),
                Trade("binance", "BTC-USDT", "101", "2026-03-12T00:00:00Z"),
                Trade("binance", "BTC-USDT", "107", "2026-03-12T00:00:00Z"));

            var request = new TradeGapScanRequest(root, [], []);
            var result = await new LocalFileTradeGapScanner().Scan(request, CancellationToken.None);
            var gap = Assert.Single(result.DetectedGaps);
            Assert.Equal("00102", gap.FromExclusive.TradeId);
            Assert.Equal("00106", gap.ToInclusive!.Value.TradeId);
            var range = Assert.Single(result.AffectedRanges);
            Assert.Equal(new TradeGapBoundaryLocation(Path.Combine("BTC-USDT", "a.jsonl"), 4), range.FromLocation);
            Assert.Equal(new TradeGapBoundaryLocation(Path.Combine("BTC-USDT", "a.jsonl"), 9), range.ToLocation);
            AssertEquivalent(await ReferenceScan(request), result);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task LaterFileCanReplaceBothBoundaryRepresentativesWithEarlierTimestamps()
    {
        var root = CreateTempRoot();
        try
        {
            await WriteTradeFileAsync(root, "BTC-USDT", "a.jsonl",
                Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:04Z"),
                Trade("binance", "BTC-USDT", "104", "2026-03-12T00:00:08Z"));
            await WriteTradeFileAsync(root, "BTC-USDT", "b.jsonl",
                Trade("binance", "BTC-USDT", "00100", "2026-03-12T00:00:01Z"),
                Trade("binance", "BTC-USDT", "00104", "2026-03-12T00:00:05Z"));

            var request = new TradeGapScanRequest(root, [], []);
            var result = await new LocalFileTradeGapScanner().Scan(request, CancellationToken.None);
            var gap = Assert.Single(result.DetectedGaps);
            Assert.Equal("00100", gap.FromExclusive.TradeId);
            Assert.Equal("00104", gap.ToInclusive!.Value.TradeId);
            Assert.Equal(Path.Combine("BTC-USDT", "b.jsonl"), result.AffectedRanges[0].FromLocation!.FilePath);
            Assert.Equal(Path.Combine("BTC-USDT", "b.jsonl"), result.AffectedRanges[0].ToLocation!.FilePath);
            AssertEquivalent(await ReferenceScan(request), result);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task LaterFilesMergeIntervalsWithoutMixingExchangeOrInstrumentStreams()
    {
        var root = CreateTempRoot();
        try
        {
            await WriteTradeFileAsync(root, "mixed", "a.jsonl",
                Trade("kraken", "ETH-USDT", "100", "2026-03-12T00:00:00Z"),
                Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:00Z"),
                Trade("binance", "BTC-USDT", "104", "2026-03-12T00:00:00Z"),
                Trade("kraken", "BTC-USDT", "101", "2026-03-12T00:00:00Z"),
                Trade("kraken", "BTC-USDT", "105", "2026-03-12T00:00:00Z"));
            await WriteTradeFileAsync(root, "mixed", "b.jsonl",
                Trade("binance", "BTC-USDT", "103", "2026-03-12T00:00:00Z"),
                Trade("binance", "BTC-USDT", "101", "2026-03-12T00:00:00Z"),
                Trade("binance", "BTC-USDT", "102", "2026-03-12T00:00:00Z"),
                Trade("binance", "BTC-USDT", "108", "2026-03-12T00:00:00Z"),
                Trade("kraken", "ETH-USDT", "104", "2026-03-12T00:00:00Z"));

            var request = new TradeGapScanRequest(root, [], []);
            var result = await new LocalFileTradeGapScanner().Scan(request, CancellationToken.None);
            Assert.Equal(new[] { "BTC-USDT:binance", "BTC-USDT:kraken", "ETH-USDT:kraken" },
                result.DetectedGaps.Select(gap => $"{gap.Symbol}:{gap.Exchange}"));
            Assert.Equal(new long[] { 105, 102, 101 }, result.DetectedGaps.Select(gap => gap.MissingTradeIds!.Value.FirstTradeId));
            AssertEquivalent(await ReferenceScan(request), result);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task EmptyBlankAndSingletonFilesPreserveCountersAndPhysicalLines()
    {
        var root = CreateTempRoot();
        try
        {
            await File.WriteAllTextAsync(Path.Combine(root, "empty.jsonl"), string.Empty, TestContext.Current.CancellationToken);
            await File.WriteAllTextAsync(Path.Combine(root, "blank.jsonl"), "\r\n \t\r\n", TestContext.Current.CancellationToken);
            await WriteTradeFileAsync(root, "ETH-USDT", "singleton.jsonl",
                Trade("binance", "ETH-USDT", "10", "2026-03-12T00:00:00Z"));
            await File.WriteAllLinesAsync(Path.Combine(root, "physical.jsonl"),
            [
                "", " \t", JsonSerializer.Serialize(Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:00Z")),
                "", " ", JsonSerializer.Serialize(Trade("binance", "BTC-USDT", "104", "2026-03-12T00:00:00Z")),
            ], TestContext.Current.CancellationToken);

            var request = new TradeGapScanRequest(root, [], []);
            var result = await new LocalFileTradeGapScanner().Scan(request, CancellationToken.None);
            Assert.Equal(4, result.TotalFilesScanned);
            Assert.Equal(3, result.TotalTradesScanned);
            Assert.Equal(3, Assert.Single(result.AffectedRanges).FromLocation!.LineNumber);
            Assert.Equal(6, result.AffectedRanges[0].ToLocation!.LineNumber);
            AssertEquivalent(await ReferenceScan(request), result);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Theory]
    [InlineData("-1")]
    [InlineData("+1")]
    [InlineData("1.5")]
    [InlineData("9223372036854775808")]
    public async Task InvalidNumericIdsPreserveFileAndLineDiagnostics(string tradeId)
    {
        var root = CreateTempRoot();
        try
        {
            await File.WriteAllLinesAsync(Path.Combine(root, "invalid.jsonl"),
                ["", JsonSerializer.Serialize(Trade("binance", "BTC-USDT", tradeId, "2026-03-12T00:00:00Z"))], TestContext.Current.CancellationToken);
            var error = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await new LocalFileTradeGapScanner().Scan(new TradeGapScanRequest(root, [], []), CancellationToken.None));
            Assert.Contains(tradeId, error.Message, StringComparison.Ordinal);
            Assert.Contains("line 2", error.Message, StringComparison.Ordinal);
            Assert.Contains(Path.Combine(root, "invalid.jsonl"), error.Message, StringComparison.Ordinal);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task CandidateSelectionPreservesOrderingDatesAndDuplicateFileCounters()
    {
        var root = CreateTempRoot();
        try
        {
            await WriteTradeFileAsync(root, "BTC-USDT", "2026-03-12.jsonl",
                Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:00Z"));
            await WriteTradeFileAsync(root, "BTC-USDT", "b.jsonl",
                Trade("binance", "BTC-USDT", "104", "2026-03-12T00:00:00Z"));
            await File.WriteAllTextAsync(Path.Combine(root, "excluded.jsonl"), "invalid json", TestContext.Current.CancellationToken);
            var firstPath = Path.Combine("BTC-USDT", "2026-03-12.jsonl");
            var secondPath = Path.Combine("BTC-USDT", "b.jsonl");
            var request = new TradeGapScanRequest(root,
            [
                new(secondPath, new DateOnly(2026, 3, 14)), new("missing.jsonl", null), new(firstPath, null), new(firstPath, null),
            ], []);
            var result = await new LocalFileTradeGapScanner().Scan(request, CancellationToken.None);
            Assert.Equal(3, result.TotalFilesScanned);
            Assert.Equal(3, result.TotalTradesScanned);
            Assert.Equal(new DateOnly(2026, 3, 12), result.AffectedFiles[0].TradingDay);
            Assert.Equal(new DateOnly(2026, 3, 14), result.AffectedFiles[2].TradingDay);
            AssertEquivalent(await ReferenceScan(request), result);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task DeterministicRandomizedScansMatchOriginalSortBasedAlgorithm()
    {
        var random = new Random(192837);
        for (var iteration = 0; iteration < 20; iteration++)
        {
            var root = CreateTempRoot();
            try
            {
                var files = Enumerable.Range(0, 4).Select(_ => new List<string>()).ToArray();
                foreach (var symbol in new[] { "BTC-USDT", "ETH-USDT" })
                {
                    foreach (var exchange in new[] { "binance", "kraken" })
                    {
                        for (var id = 0; id < 180; id++)
                        {
                            if (random.Next(5) == 0)
                            {
                                continue;
                            }

                            for (var copy = random.Next(1, 5); copy > 0; copy--)
                            {
                                var tradeId = id.ToString(random.Next(2) == 0 ? "D5" : "D", CultureInfo.InvariantCulture);
                                var timestamp = DateTimeOffset.Parse("2026-03-12T00:00:00Z", CultureInfo.InvariantCulture)
                                    .AddSeconds(id).AddMilliseconds(random.Next(3)).ToString("O", CultureInfo.InvariantCulture);
                                files[random.Next(files.Length)].Add(JsonSerializer.Serialize(Trade(exchange, symbol, tradeId, timestamp)));
                            }
                        }
                    }
                }

                for (var file = 0; file < files.Length; file++)
                {
                    var lines = files[file].Concat(new[] { "", " \t", "" }).ToArray();
                    random.Shuffle(lines);
                    await File.WriteAllLinesAsync(Path.Combine(root, $"2026-03-{12 + file:D2}.jsonl"), lines, TestContext.Current.CancellationToken);
                }

                var request = new TradeGapScanRequest(root, [], []);
                var before = Directory.GetFiles(root).ToDictionary(path => path, File.ReadAllBytes);
                var result = await new LocalFileTradeGapScanner().Scan(request, CancellationToken.None);
                AssertEquivalent(await ReferenceScan(request), result);
                foreach (var file in before)
                {
                    Assert.Equal(file.Value, await File.ReadAllBytesAsync(file.Key, TestContext.Current.CancellationToken));
                }
            }
            finally
            {
                DeleteDirectory(root);
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MillionSequentialIdsRetainOnlyOneInterval(bool descending)
    {
        var intervals = new TradeIdIntervalCollection();
        var exchange = new ExchangeId("binance");
        var symbol = Instrument.Parse("BTC-USDT");
        var timestamp = DateTimeOffset.Parse("2026-03-12T00:00:00Z", CultureInfo.InvariantCulture);
        for (var index = 0; index < 1_000_000; index++)
        {
            var id = descending ? 1_000_000 - index : index + 1;
            intervals.Add(new(exchange, symbol, id.ToString(CultureInfo.InvariantCulture),
                id, timestamp, "sequential.jsonl", index + 1));
            Assert.Equal(1, intervals.Count);
        }

        var interval = Assert.Single(intervals.Intervals);
        Assert.Equal(1, interval.First.NumericTradeId);
        Assert.Equal(1_000_000, interval.Last.NumericTradeId);
        Assert.Equal(descending ? 1_000_000 : 1, interval.First.LineNumber);
        Assert.Equal(descending ? 1 : 1_000_000, interval.Last.LineNumber);
    }

    [Fact]
    public void LateEndpointDuplicatesUseOrdinalPathAndPhysicalLineTieBreakers()
    {
        var intervals = new TradeIdIntervalCollection();
        var timestamp = DateTimeOffset.Parse("2026-03-12T00:00:00Z", CultureInfo.InvariantCulture);
        foreach (var id in new long[] { 100, 104 })
        {
            var boundary = new TradeIdIntervalCollection.TradeBoundary(new("binance"), Instrument.Parse("BTC-USDT"),
                id.ToString(CultureInfo.InvariantCulture), id, timestamp, "a.jsonl", 5);
            intervals.Add(boundary);
            intervals.Add(boundary with { TradeId = $"0{id}", RelativeFilePath = "Z.jsonl", LineNumber = 9 });
            intervals.Add(boundary with { TradeId = $"00{id}", RelativeFilePath = "Z.jsonl", LineNumber = 2 });
            intervals.Add(boundary with { TradeId = $"000{id}", RelativeFilePath = "a.jsonl", LineNumber = 1 });
        }

        Assert.Equal(2, intervals.Count);
        foreach (var interval in intervals.Intervals)
        {
            Assert.Equal($"00{interval.First.NumericTradeId}", interval.First.TradeId);
            Assert.Equal("Z.jsonl", interval.First.RelativeFilePath);
            Assert.Equal(2, interval.First.LineNumber);
            Assert.Equal(interval.First, interval.Last);
        }
    }

    [Fact]
    public async Task ReversedBoundaryTimestampsPreserveValidationFailure()
    {
        var root = CreateTempRoot();
        try
        {
            await WriteTradeFileAsync(root, "BTC-USDT", "inverted.jsonl",
                Trade("binance", "BTC-USDT", "104", "2026-03-12T00:00:00Z"),
                Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:04Z"));
            var request = new TradeGapScanRequest(root, [], []);
            var expected = await Assert.ThrowsAsync<ArgumentException>(() => ReferenceScan(request));
            var actual = await Assert.ThrowsAsync<ArgumentException>(async () =>
                await new LocalFileTradeGapScanner().Scan(request, CancellationToken.None));
            Assert.Equal(expected.ParamName, actual.ParamName);
            Assert.Equal(expected.Message, actual.Message);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task MissingRootAndEmptyRootReturnEmptyResults()
    {
        var root = CreateTempRoot();
        try
        {
            foreach (var path in new[] { root, Path.Combine(root, "missing") })
            {
                var result = await new LocalFileTradeGapScanner().Scan(new TradeGapScanRequest(path, [], []), CancellationToken.None);
                AssertEquivalent(new(0, 0, 0, [], [], []), result);
            }
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task CancellationIsPropagatedBeforeAndDuringReading()
    {
        var root = CreateTempRoot();
        try
        {
            var row = JsonSerializer.Serialize(Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:00Z"));
            await File.WriteAllLinesAsync(Path.Combine(root, "large.jsonl"), Enumerable.Repeat(row, 100_000), TestContext.Current.CancellationToken);
            var request = new TradeGapScanRequest(root, [], []);
            using var before = new CancellationTokenSource();
            before.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await new LocalFileTradeGapScanner().Scan(request, before.Token));

            using var during = new CancellationTokenSource();
            var scan = new LocalFileTradeGapScanner().Scan(request, during.Token);
            Assert.False(scan.IsCompleted);
            during.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await scan);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task ContinuousTradeIdsProduceNoGaps()
    {
        var root = CreateTempRoot();

        try
        {
            await WriteTradeFileAsync(
                root,
                "BTC-USDT",
                "2026-03-12.jsonl",
                Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:01Z"),
                Trade("binance", "BTC-USDT", "101", "2026-03-12T00:00:02Z"),
                Trade("binance", "BTC-USDT", "102", "2026-03-12T00:00:03Z"));

            var scanner = new LocalFileTradeGapScanner();
            var result = await scanner.Scan(new TradeGapScanRequest(root, [], []), CancellationToken.None);

            Assert.Equal(1, result.TotalFilesScanned);
            Assert.Equal(3, result.TotalTradesScanned);
            Assert.Equal(0, result.SkippedNonNumericTradeCount);
            Assert.Empty(result.DetectedGaps);
            Assert.Single(result.AffectedFiles);
            Assert.Equal(Path.Combine("BTC-USDT", "2026-03-12.jsonl"), result.AffectedFiles[0].Path);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task MissingRangeProducesOneReportedGap()
    {
        var root = CreateTempRoot();

        try
        {
            await WriteTradeFileAsync(
                root,
                "BTC-USDT",
                "2026-03-12.jsonl",
                Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:01Z"),
                Trade("binance", "BTC-USDT", "103", "2026-03-12T00:00:04Z"));

            var scanner = new LocalFileTradeGapScanner();
            var result = await scanner.Scan(new TradeGapScanRequest(root, [], []), CancellationToken.None);

            var gap = Assert.Single(result.DetectedGaps);
            Assert.Equal("binance", gap.Exchange.ToString());
            Assert.Equal("BTC-USDT", gap.Symbol.ToString());
            Assert.Equal(TradeGapStatus.Bounded, gap.Status);
            Assert.NotNull(gap.MissingTradeIds);
            Assert.Equal(101, gap.MissingTradeIds.Value.FirstTradeId);
            Assert.Equal(102, gap.MissingTradeIds.Value.LastTradeId);

            var affectedRange = Assert.Single(result.AffectedRanges);
            Assert.Equal("100", affectedRange.FromInclusive.TradeId);
            Assert.Equal("103", affectedRange.ToInclusive.TradeId);
            Assert.NotNull(affectedRange.FromLocation);
            Assert.NotNull(affectedRange.ToLocation);
            Assert.Equal(Path.Combine("BTC-USDT", "2026-03-12.jsonl"), affectedRange.FromLocation!.FilePath);
            Assert.Equal(1, affectedRange.FromLocation.LineNumber);
            Assert.Equal(Path.Combine("BTC-USDT", "2026-03-12.jsonl"), affectedRange.ToLocation!.FilePath);
            Assert.Equal(2, affectedRange.ToLocation.LineNumber);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task DuplicateTradeIdsDoNotProduceFalseGaps()
    {
        var root = CreateTempRoot();

        try
        {
            await WriteTradeFileAsync(
                root,
                "BTC-USDT",
                "2026-03-12.jsonl",
                Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:01Z"),
                Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:02Z"),
                Trade("binance", "BTC-USDT", "101", "2026-03-12T00:00:03Z"),
                Trade("binance", "BTC-USDT", "101", "2026-03-12T00:00:04Z"),
                Trade("binance", "BTC-USDT", "102", "2026-03-12T00:00:05Z"));

            var scanner = new LocalFileTradeGapScanner();
            var result = await scanner.Scan(new TradeGapScanRequest(root, [], []), CancellationToken.None);

            Assert.Equal(5, result.TotalTradesScanned);
            Assert.Empty(result.DetectedGaps);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task NonNumericTradeIdsFailLoudly()
    {
        var root = CreateTempRoot();

        try
        {
            await WriteTradeFileAsync(
                root,
                "BTC-USDT",
                "2026-03-12.jsonl",
                Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:01Z"),
                Trade("binance", "BTC-USDT", "not-numeric", "2026-03-12T00:00:02Z"),
                Trade("binance", "BTC-USDT", "101", "2026-03-12T00:00:03Z"));

            var scanner = new LocalFileTradeGapScanner();
            var path = Path.Combine(root, "BTC-USDT", "2026-03-12.jsonl");
            var exception = await Assert.ThrowsAsync<InvalidOperationException>(
                async () => await scanner.Scan(new TradeGapScanRequest(root, [], []), CancellationToken.None));

            Assert.Contains("not-numeric", exception.Message, StringComparison.Ordinal);
            Assert.Contains(path, exception.Message, StringComparison.Ordinal);
            Assert.Contains("line 2", exception.Message, StringComparison.Ordinal);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    [Fact]
    public async Task MultipleFilesForSameInstrumentStillDetectGapAcrossFiles()
    {
        var root = CreateTempRoot();

        try
        {
            await WriteTradeFileAsync(
                root,
                "BTC-USDT",
                "2026-03-12-a.jsonl",
                Trade("binance", "BTC-USDT", "100", "2026-03-12T00:00:01Z"),
                Trade("binance", "BTC-USDT", "101", "2026-03-12T00:00:02Z"));

            await WriteTradeFileAsync(
                root,
                "BTC-USDT",
                "2026-03-12-b.jsonl",
                Trade("binance", "BTC-USDT", "104", "2026-03-12T00:00:05Z"),
                Trade("binance", "BTC-USDT", "105", "2026-03-12T00:00:06Z"));

            var scanner = new LocalFileTradeGapScanner();
            var result = await scanner.Scan(new TradeGapScanRequest(root, [], []), CancellationToken.None);

            Assert.Equal(2, result.TotalFilesScanned);
            Assert.Equal(4, result.TotalTradesScanned);
            var gap = Assert.Single(result.DetectedGaps);
            Assert.NotNull(gap.MissingTradeIds);
            Assert.Equal(102, gap.MissingTradeIds.Value.FirstTradeId);
            Assert.Equal(103, gap.MissingTradeIds.Value.LastTradeId);
        }
        finally
        {
            DeleteDirectory(root);
        }
    }

    /// <summary>
    /// Compares the complete ordered result, excluding only independently generated gap identifiers.
    /// </summary>
    private static void AssertEquivalent(TradeGapScanResult expected, TradeGapScanResult actual)
    {
        Assert.Equal(expected.TotalFilesScanned, actual.TotalFilesScanned);
        Assert.Equal(expected.TotalTradesScanned, actual.TotalTradesScanned);
        Assert.Equal(expected.SkippedNonNumericTradeCount, actual.SkippedNonNumericTradeCount);
        Assert.Equal(expected.AffectedFiles, actual.AffectedFiles);
        Assert.Equal(expected.AffectedRanges, actual.AffectedRanges);
        Assert.Equal(expected.DetectedGaps.Count, actual.DetectedGaps.Count);
        for (var index = 0; index < expected.DetectedGaps.Count; index++)
        {
            var left = expected.DetectedGaps[index];
            var right = actual.DetectedGaps[index];
            Assert.NotEqual(Guid.Empty, right.GapId);
            Assert.Equal(left.Exchange, right.Exchange);
            Assert.Equal(left.Symbol, right.Symbol);
            Assert.Equal(left.Status, right.Status);
            Assert.Equal(left.FromExclusive, right.FromExclusive);
            Assert.Equal(left.ToInclusive, right.ToInclusive);
            Assert.Equal(left.MissingTradeIds, right.MissingTradeIds);
            Assert.Equal(left.ObservedAt, right.ObservedAt);
            Assert.Equal(left.ResolvedAt, right.ResolvedAt);
        }
    }

    /// <summary>
    /// Retains every parsed trade and sorts by numeric ID, timestamp, ordinal path and physical line,
    /// reproducing the original scanner independently of interval aggregation.
    /// </summary>
    private static async Task<TradeGapScanResult> ReferenceScan(TradeGapScanRequest request)
    {
        var files = new List<TradeGapAffectedFile>();
        var trades = new List<ReferenceTrade>();
        var candidates = request.CandidateFiles.Count > 0
            ? request.CandidateFiles.OrderBy(file => file.Path, StringComparer.Ordinal)
            : Directory.EnumerateFiles(request.RootDirectory, "*.jsonl", SearchOption.AllDirectories)
                .OrderBy(path => path, StringComparer.Ordinal)
                .Select(path => new TradeGapAffectedFile(Path.GetRelativePath(request.RootDirectory, path), null));
        foreach (var candidate in candidates)
        {
            var path = Path.GetFullPath(Path.Combine(request.RootDirectory, candidate.Path));
            if (!File.Exists(path))
            {
                continue;
            }

            var day = candidate.TradingDay;
            if (day is null && DateOnly.TryParseExact(Path.GetFileNameWithoutExtension(path), "yyyy-MM-dd",
                CultureInfo.InvariantCulture, DateTimeStyles.None, out var parsedDay))
            {
                day = parsedDay;
            }

            files.Add(new(candidate.Path, day));
            var lineNumber = 0;
            await foreach (var line in File.ReadLinesAsync(path, TestContext.Current.CancellationToken))
            {
                lineNumber++;
                if (!string.IsNullOrWhiteSpace(line))
                {
                    var trade = LocalTradeJsonLineParser.ParseTrade(line, path, lineNumber);
                    trades.Add(new(trade, long.Parse(trade.Key.TradeId, NumberStyles.None, CultureInfo.InvariantCulture),
                        candidate.Path, lineNumber));
                }
            }
        }

        var gaps = new List<TradeGap>();
        var ranges = new List<TradeGapAffectedRange>();
        foreach (var stream in trades.GroupBy(trade => (trade.Trade.Key.Exchange, trade.Trade.Key.Symbol))
            .OrderBy(group => group.Key.Symbol.ToString(), StringComparer.Ordinal)
            .ThenBy(group => group.Key.Exchange.ToString(), StringComparer.Ordinal))
        {
            ReferenceTrade? previous = null;
            foreach (var current in stream.OrderBy(trade => trade.NumericTradeId)
                .ThenBy(trade => trade.Trade.Timestamp)
                .ThenBy(trade => trade.FilePath, StringComparer.Ordinal)
                .ThenBy(trade => trade.LineNumber))
            {
                if (previous is not null && current.NumericTradeId == previous.NumericTradeId)
                {
                    continue;
                }

                if (previous is not null && current.NumericTradeId > previous.NumericTradeId + 1)
                {
                    var lower = new TradeWatermark(previous.Trade.Key.TradeId, previous.Trade.Timestamp);
                    var upper = new TradeWatermark(current.Trade.Key.TradeId, current.Trade.Timestamp);
                    gaps.Add(TradeGap.CreateOpen(Guid.NewGuid(), current.Trade.Key.Exchange, current.Trade.Key.Symbol,
                        lower, current.Trade.Timestamp).ToBounded(upper, new(previous.NumericTradeId + 1, current.NumericTradeId - 1)));
                    ranges.Add(new(lower, upper, new(previous.FilePath, previous.LineNumber), new(current.FilePath, current.LineNumber)));
                }

                previous = current;
            }
        }

        return new(files.Count, trades.Count, 0, gaps, files, ranges);
    }

    /// <summary>
    /// Keeps the full reference input and source location for the original sort-based algorithm.
    /// </summary>
    private sealed record ReferenceTrade(TradeInfo Trade, long NumericTradeId, string FilePath, int LineNumber);

    private static object Trade(string exchange, string instrument, string tradeId, string timestamp)
    {
        var result = new
        {
            exchange,
            instrument,
            tradeId,
            timestamp = DateTimeOffset.Parse(timestamp, CultureInfo.InvariantCulture),
            price = 100m,
            quantity = 1m,
            isBuyerMaker = false,
        };
        return result;
    }

    private static string CreateTempRoot()
    {
        var result = Path.Combine(Path.GetTempPath(), "QuantaCandle.Infra.Tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(result);
        return result;
    }

    private static void DeleteDirectory(string path)
    {
        if (Directory.Exists(path))
        {
            Directory.Delete(path, recursive: true);
        }
    }

    private static async Task WriteTradeFileAsync(string root, string instrument, string fileName, params object[] trades)
    {
        var directory = Path.Combine(root, instrument);
        Directory.CreateDirectory(directory);

        var path = Path.Combine(directory, fileName);
        var lines = trades.Select(static trade => JsonSerializer.Serialize(trade)).ToArray();
        var payload = string.Join(Environment.NewLine, lines) + Environment.NewLine;

        await File.WriteAllTextAsync(path, payload, CancellationToken.None);
    }
}
