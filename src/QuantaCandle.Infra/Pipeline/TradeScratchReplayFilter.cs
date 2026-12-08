using System.Globalization;

using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Storage;

namespace QuantaCandle.Infra.Pipeline;

/// <summary>
/// Uses constant-size numeric file frontiers for new trades and batch-bounded identity checks for older or opaque replay.
/// </summary>
internal sealed class TradeScratchReplayFilter
{
    private readonly Dictionary<string, FileFrontier> _frontiers = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Finds replayed identities without retaining identities outside the incoming batch.
    /// </summary>
    public static async Task<TradeInfo[]> FindUnrecorded(string path, IReadOnlyList<TradeInfo> trades, CancellationToken cancellationToken,
        bool requireExistingFile = false)
    {
        var candidates = trades.Select(trade => trade.Key.TradeId).ToHashSet(StringComparer.Ordinal);
        if (requireExistingFile || File.Exists(path))
        {
            // A finalized-file healer may atomically replace or promote the path while this reader validates replay.
            using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete);
            using var reader = new StreamReader(stream);
            var lineNumber = 0;
            while (await reader.ReadLineAsync(cancellationToken).ConfigureAwait(false) is { } line)
            {
                lineNumber++;
                if (!string.IsNullOrWhiteSpace(line))
                {
                    candidates.Remove(LocalTradeJsonLineParser.ParseTrade(line, path, lineNumber).Key.TradeId);
                }

                if (candidates.Count == 0)
                {
                    break;
                }
            }
        }

        var result = trades.Where(trade => candidates.Remove(trade.Key.TradeId)).ToArray();
        return result;
    }

    /// <summary>
    /// Refreshes only an unknown append tail, then scans history solely for candidates behind the numeric frontier.
    /// </summary>
    public async Task<TradeInfo[]> FindMissing(string path, IReadOnlyList<TradeInfo> trades, CancellationToken cancellationToken)
    {
        if (!_frontiers.TryGetValue(path, out var frontier))
        {
            frontier = new FileFrontier();
            _frontiers.Add(path, frontier);
        }

        await RefreshFrontier(path, frontier, cancellationToken).ConfigureAwait(false);
        var overlapping = trades.Where(trade => !frontier.IsNew(trade)).ToArray();
        var missingOverlap = overlapping.Length == 0
            ? []
            : await FindUnrecorded(path, overlapping, cancellationToken).ConfigureAwait(false);
        var missingIds = missingOverlap.Select(trade => trade.Key.TradeId).ToHashSet(StringComparer.Ordinal);
        var result = trades.Where(trade => frontier.IsNew(trade) || missingIds.Contains(trade.Key.TradeId)).DistinctBy(trade => trade.Key).ToArray();
        return result;
    }

    public void Forget(string path) => _frontiers.Remove(path);

    /// <summary>
    /// Advances the frontier only after a successful durable append, leaving failed append tails for recovery.
    /// </summary>
    public void RecordAppend(string path, IReadOnlyList<TradeInfo> trades)
    {
        var frontier = _frontiers[path];
        foreach (var trade in trades)
        {
            frontier.Record(trade);
        }

        frontier.Length = File.Exists(path) ? new FileInfo(path).Length : 0;
    }

    /// <summary>
    /// Reads the file once on restart and only newly written bytes after an interrupted append.
    /// </summary>
    private static async Task RefreshFrontier(string path, FileFrontier frontier, CancellationToken cancellationToken)
    {
        var length = File.Exists(path) ? new FileInfo(path).Length : 0;
        if (length < frontier.Length)
        {
            frontier.Reset();
        }

        if (length > frontier.Length)
        {
            using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read);
            stream.Seek(frontier.Length, SeekOrigin.Begin);
            using var reader = new StreamReader(stream);
            var lineNumber = 0;
            while (await reader.ReadLineAsync(cancellationToken).ConfigureAwait(false) is { } line)
            {
                lineNumber++;
                if (!string.IsNullOrWhiteSpace(line))
                {
                    frontier.Record(LocalTradeJsonLineParser.ParseTrade(line, path, lineNumber));
                }
            }

            frontier.Length = length;
        }
    }

    /// <summary>
    /// Tracks a numeric maximum, never treating a smaller identifier as already persisted.
    /// </summary>
    private sealed class FileFrontier
    {
        private bool _allNumeric = true;
        private long? _maximumId;

        public long Length { get; set; }

        public bool IsNew(TradeInfo trade) => Length == 0 || (_allNumeric
            && long.TryParse(trade.Key.TradeId, NumberStyles.None, CultureInfo.InvariantCulture, out var numericId)
            && (_maximumId is null || numericId > _maximumId));

        public void Record(TradeInfo trade)
        {
            if (long.TryParse(trade.Key.TradeId, NumberStyles.None, CultureInfo.InvariantCulture, out var numericId))
            {
                _maximumId = _maximumId is null ? numericId : Math.Max(_maximumId.Value, numericId);
            }
            else
            {
                _allNumeric = false;
            }
        }

        public void Reset()
        {
            _allNumeric = true;
            _maximumId = null;
            Length = 0;
        }
    }
}
