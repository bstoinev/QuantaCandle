using QuantaCandle.Core.Trading;

namespace QuantaCandle.Infra.Storage;

/// <summary>
/// Aggregates one stream into disjoint, non-adjacent numeric ID intervals, retaining only endpoint metadata.
/// Storage is proportional to the number of intervals; fragmented input can still require one interval per trade.
/// </summary>
internal sealed class TradeIdIntervalCollection
{
    /// <summary>
    /// Orders disjoint intervals and treats a singleton lookup inside an interval as equal to that interval.
    /// Only disjoint intervals are stored, and all lookup probes are singletons, so tree searches remain logarithmic.
    /// </summary>
    private static int CompareIntervals(Interval left, Interval right)
    {
        var result = left.Last.NumericTradeId < right.First.NumericTradeId ? -1
            : left.First.NumericTradeId > right.Last.NumericTradeId ? 1 : 0;
        return result;
    }

    /// <summary>
    /// Selects the same representative as the original numeric-ID, timestamp, ordinal-path, line-number sort.
    /// </summary>
    private static TradeBoundary SelectBoundary(TradeBoundary current, TradeBoundary candidate)
    {
        var comparison = candidate.Timestamp.CompareTo(current.Timestamp);
        if (comparison == 0)
        {
            comparison = string.Compare(candidate.RelativeFilePath, current.RelativeFilePath, StringComparison.Ordinal);
            if (comparison == 0)
            {
                comparison = candidate.LineNumber.CompareTo(current.LineNumber);
            }
        }

        return comparison < 0 ? candidate : current;
    }

    private readonly SortedSet<Interval> _intervals = new(Comparer<Interval>.Create(CompareIntervals));
    private readonly Interval _probe = new(default, default);

    private Interval? Find(long numericTradeId)
    {
        _probe.First = _probe.Last = _probe.First with { NumericTradeId = numericTradeId };
        return _intervals.TryGetValue(_probe, out var interval) ? interval : null;
    }

    /// <summary>
    /// Represents a contiguous numeric ID range and its deterministically selected endpoint trades.
    /// </summary>
    internal sealed class Interval(TradeBoundary first, TradeBoundary last)
    {
        internal TradeBoundary First { get; set; } = first;
        internal TradeBoundary Last { get; set; } = last;
    }

    /// <summary>
    /// Holds the original ID, UTC timestamp and physical source location of one endpoint trade.
    /// </summary>
    internal readonly record struct TradeBoundary(
        ExchangeId Exchange,
        Instrument Symbol,
        string TradeId,
        long NumericTradeId,
        DateTimeOffset Timestamp,
        string RelativeFilePath,
        int LineNumber);

    internal int Count => _intervals.Count;

    internal IEnumerable<Interval> Intervals => _intervals;

    /// <summary>
    /// Adds a trade using at most three ordered lookups, updating duplicates, extending or merging as necessary.
    /// Endpoint changes preserve ordering relative to every other stored interval. The reusable singleton probe
    /// is never inserted, and adjacent intervals are removed before a merge expands the surviving interval.
    /// </summary>
    internal void Add(TradeBoundary trade)
    {
        var containing = Find(trade.NumericTradeId);
        if (containing is not null)
        {
            if (trade.NumericTradeId == containing.First.NumericTradeId)
            {
                containing.First = SelectBoundary(containing.First, trade);
            }

            if (trade.NumericTradeId == containing.Last.NumericTradeId)
            {
                containing.Last = SelectBoundary(containing.Last, trade);
            }
        }
        else
        {
            var previous = trade.NumericTradeId > 0 ? Find(trade.NumericTradeId - 1) : null;
            var next = trade.NumericTradeId < long.MaxValue ? Find(trade.NumericTradeId + 1) : null;

            if (previous is not null)
            {
                if (next is not null)
                {
                    _intervals.Remove(next);
                }

                previous.Last = next?.Last ?? trade;
            }
            else if (next is not null)
            {
                next.First = trade;
            }
            else
            {
                _intervals.Add(new Interval(trade, trade));
            }
        }
    }
}
