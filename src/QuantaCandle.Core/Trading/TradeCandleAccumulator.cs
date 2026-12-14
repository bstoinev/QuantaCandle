namespace QuantaCandle.Core.Trading;

/// <summary>Computes one trade candle with deterministic open and close ordering.</summary>
public sealed class TradeCandleAccumulator
{
    private (DateTimeOffset Time, string Id, decimal Price) first;
    private (DateTimeOffset Time, string Id, decimal Price) last;

    public decimal? Open => TradeCount == 0 ? null : first.Price;
    public decimal? Close => TradeCount == 0 ? null : last.Price;
    public decimal? High { get; private set; }
    public decimal? Low { get; private set; }
    public decimal BaseVolume { get; private set; }
    public decimal QuoteVolume { get; private set; }
    public decimal BuyQuoteVolume { get; private set; }
    public decimal SellQuoteVolume { get; private set; }
    public int TradeCount { get; private set; }

    public void Add(DateTimeOffset time, string id, decimal price, decimal quantity, bool buyerIsMaker)
    {
        var trade = (time, id, price);
        if (TradeCount == 0 || Compare(trade, first) < 0) first = trade;
        if (TradeCount == 0 || Compare(trade, last) > 0) last = trade;
        if (High == null || price > High) High = price;
        if (Low == null || price < Low) Low = price;

        var quote = price * quantity;
        BaseVolume += quantity;
        QuoteVolume += quote;
        if (buyerIsMaker) SellQuoteVolume += quote;
        else BuyQuoteVolume += quote;
        TradeCount++;
    }

    private static int Compare((DateTimeOffset Time, string Id, decimal Price) left, (DateTimeOffset Time, string Id, decimal Price) right)
    {
        var comparison = left.Time.CompareTo(right.Time);
        if (comparison == 0) comparison = string.CompareOrdinal(left.Id, right.Id);
        if (comparison == 0) comparison = left.Price.CompareTo(right.Price);
        return comparison;
    }
}
