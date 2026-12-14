using System.Globalization;
using QuantaCandle.Core.Trading;

namespace QuantaCandle.Infra.Storage;

/// <summary>
/// Scans local recorder-style JSONL trade files and reports numeric trade identifier gaps without modifying files.
/// </summary>
public sealed class LocalFileTradeGapScanner : ITradeGapScanner
{
    /// <summary>
    /// Identifies trades whose numeric IDs share one independent sequence.
    /// </summary>
    private readonly record struct StreamKey(ExchangeId Exchange, Instrument Symbol);

    /// <summary>
    /// Executes a scan over the requested local file set.
    /// </summary>
    public async ValueTask<TradeGapScanResult> Scan(TradeGapScanRequest request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);

        var rootDirectory = request.RootDirectory;
        var scannedFiles = ResolveFilesToScan(rootDirectory, request.CandidateFiles);
        var intervalsByStream = new Dictionary<StreamKey, TradeIdIntervalCollection>();
        var affectedFiles = new List<TradeGapAffectedFile>(scannedFiles.Count);
        var affectedRanges = new List<TradeGapAffectedRange>();
        var detectedGaps = new List<TradeGap>();
        var totalTradesScanned = 0;
        var skippedNonNumericTradeCount = 0;

        foreach (var file in scannedFiles)
        {
            cancellationToken.ThrowIfCancellationRequested();

            affectedFiles.Add(new TradeGapAffectedFile(file.RelativePath, file.TradingDay));

            var lineNumber = 0;
            await foreach (var line in File.ReadLinesAsync(file.FullPath, cancellationToken).ConfigureAwait(false))
            {
                lineNumber++;
                if (string.IsNullOrWhiteSpace(line))
                {
                    continue;
                }

                var trade = LocalTradeJsonLineParser.ParseTrade(line, file.FullPath, lineNumber);
                totalTradesScanned++;

                if (!long.TryParse(trade.Key.TradeId, NumberStyles.None, CultureInfo.InvariantCulture, out var numericTradeId))
                {
                    throw new InvalidOperationException($"TradeId '{trade.Key.TradeId}' at line {lineNumber} in '{file.FullPath}' is not numeric.");
                }

                var streamKey = new StreamKey(trade.Key.Exchange, trade.Key.Symbol);
                if (!intervalsByStream.TryGetValue(streamKey, out var streamIntervals))
                {
                    streamIntervals = new();
                    intervalsByStream[streamKey] = streamIntervals;
                }

                streamIntervals.Add(new TradeIdIntervalCollection.TradeBoundary(
                    trade.Key.Exchange,
                    trade.Key.Symbol,
                    trade.Key.TradeId,
                    numericTradeId,
                    trade.Timestamp.ToUniversalTime(),
                    file.RelativePath,
                    lineNumber));
            }
        }

        foreach (var pair in intervalsByStream.OrderBy(pair => pair.Key.Symbol.ToString(), StringComparer.Ordinal).ThenBy(pair => pair.Key.Exchange.ToString(), StringComparer.Ordinal))
        {
            cancellationToken.ThrowIfCancellationRequested();
            AppendDetectedGaps(pair.Value, detectedGaps, affectedRanges);
        }

        var result = new TradeGapScanResult(
            scannedFiles.Count,
            totalTradesScanned,
            skippedNonNumericTradeCount,
            detectedGaps,
            affectedFiles,
            affectedRanges);
        return result;
    }

    /// <summary>
    /// Emits gaps between disjoint, non-adjacent intervals in numeric ID order.
    /// Each previous endpoint is strictly below the next endpoint, making gap boundary arithmetic safe even near long.MaxValue.
    /// </summary>
    private static void AppendDetectedGaps(
        TradeIdIntervalCollection intervals,
        List<TradeGap> detectedGaps,
        List<TradeGapAffectedRange> affectedRanges)
    {
        TradeIdIntervalCollection.TradeBoundary? previousTrade = null;
        foreach (var interval in intervals.Intervals)
        {
            var trade = interval.First;
            if (previousTrade is not null)
            {
                var fromExclusive = new TradeWatermark(previousTrade.Value.TradeId, previousTrade.Value.Timestamp);
                var toInclusive = new TradeWatermark(trade.TradeId, trade.Timestamp);
                var missingTradeIds = new MissingTradeIdRange(previousTrade.Value.NumericTradeId + 1, trade.NumericTradeId - 1);

                var gap = TradeGap
                    .CreateOpen(Guid.NewGuid(), trade.Exchange, trade.Symbol, fromExclusive, trade.Timestamp)
                    .ToBounded(toInclusive, missingTradeIds);

                detectedGaps.Add(gap);
                affectedRanges.Add(
                    new TradeGapAffectedRange(
                        fromExclusive,
                        toInclusive,
                        new TradeGapBoundaryLocation(previousTrade.Value.RelativeFilePath, previousTrade.Value.LineNumber),
                        new TradeGapBoundaryLocation(trade.RelativeFilePath, trade.LineNumber)));
            }

            previousTrade = interval.Last;
        }
    }

    private static List<ScannedFile> ResolveFilesToScan(string rootDirectory, IReadOnlyList<TradeGapAffectedFile> candidateFiles)
    {
        var result = new List<ScannedFile>();

        if (!Directory.Exists(rootDirectory))
        {
            return result;
        }

        if (candidateFiles.Count > 0)
        {
            foreach (var candidateFile in candidateFiles.OrderBy(file => file.Path, StringComparer.Ordinal))
            {
                var fullPath = Path.GetFullPath(Path.Combine(rootDirectory, candidateFile.Path));
                if (!File.Exists(fullPath))
                {
                    continue;
                }

                result.Add(new ScannedFile(fullPath, candidateFile.Path, candidateFile.TradingDay ?? TryParseTradingDay(fullPath)));
            }
        }
        else
        {
            foreach (var fullPath in Directory.EnumerateFiles(rootDirectory, "*.jsonl", SearchOption.AllDirectories).OrderBy(path => path, StringComparer.Ordinal))
            {
                var relativePath = Path.GetRelativePath(rootDirectory, fullPath);
                result.Add(new ScannedFile(fullPath, relativePath, TryParseTradingDay(fullPath)));
            }
        }

        return result;
    }

    private static DateOnly? TryParseTradingDay(string filePath)
    {
        DateOnly? result = null;
        var fileName = Path.GetFileNameWithoutExtension(filePath);

        if (!string.IsNullOrWhiteSpace(fileName)
            && DateOnly.TryParseExact(fileName, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var tradingDay))
        {
            result = tradingDay;
        }

        return result;
    }

    /// <summary>
    /// Represents one local JSONL file selected for scanning.
    /// </summary>
    private sealed record ScannedFile(string FullPath, string RelativePath, DateOnly? TradingDay);
}
