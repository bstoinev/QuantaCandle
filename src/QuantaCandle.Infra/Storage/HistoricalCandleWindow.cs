using QuantaCandle.Core.Trading;

namespace QuantaCandle.Infra.Storage;

/// <summary>Reads point-in-time candles and coverage from the recorder's closed-day files.</summary>
public static class HistoricalCandleWindow
{
    public sealed record Candle(DateTimeOffset OpenTime, decimal? Open, decimal? High, decimal? Low, decimal? Close,
        decimal BaseVolume, decimal QuoteVolume, decimal BuyQuoteVolume, decimal SellQuoteVolume, int TradeCount)
    {
        internal static Candle From(DateTimeOffset open, TradeCandleAccumulator bucket) =>
            new(open, bucket.Open, bucket.High, bucket.Low, bucket.Close, bucket.BaseVolume, bucket.QuoteVolume,
                bucket.BuyQuoteVolume, bucket.SellQuoteVolume, bucket.TradeCount);
    }

    public sealed record Window(string Exchange, string Instrument, DateTimeOffset Start, DateTimeOffset EndExclusive,
        string Interval, bool AllRequestedDayFilesPresent, bool IncludesPartialDays, Candle[] Candles);

    public static async Task<Window> Read(string root, ExchangeId exchange, Instrument instrument,
        DateTimeOffset start, DateTimeOffset endExclusive, string interval, TimeSpan width, CancellationToken token)
    {
        if (width <= TimeSpan.Zero || start >= endExclusive || start.UtcTicks % width.Ticks != 0 || endExclusive.UtcTicks % width.Ticks != 0)
            throw new ArgumentException("Expected an increasing range aligned to the candle interval.");
        var buckets = new SortedDictionary<DateTimeOffset, TradeCandleAccumulator>();
        var coverage = await HistoricalTradeWindow.Read(root, exchange, instrument, start, endExclusive.AddTicks(-1), token, trade =>
        {
            var open = new DateTimeOffset(trade.Timestamp.UtcTicks / width.Ticks * width.Ticks, TimeSpan.Zero);
            if (!buckets.TryGetValue(open, out var bucket)) buckets.Add(open, bucket = new());
            bucket.Add(trade.Timestamp, trade.Key.TradeId, trade.Price, trade.Quantity, trade.BuyerIsMaker);
        });
        var candles = buckets.Select(pair => Candle.From(pair.Key, pair.Value)).ToArray();
        return new(coverage.Exchange, coverage.Instrument, coverage.Start, endExclusive.ToUniversalTime(), interval,
            coverage.AllRequestedDayFilesPresent, coverage.IncludesPartialDays, candles);
    }
}
