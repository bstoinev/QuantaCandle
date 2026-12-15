using QuantaCandle.Core.Trading;

namespace QuantaCandle.Infra.Storage;

/// <summary>Computes a point-in-time market overview from recorded, closed UTC days.</summary>
public sealed record HistoricalTradeWindow(string Exchange, string Instrument, DateTimeOffset Start, DateTimeOffset AsOf,
    long TradeCount, decimal BaseVolume, decimal QuoteTurnover, decimal TakerBuyBaseVolume, decimal? LastPrice,
    DateTimeOffset? LastTradeTime, bool AllRequestedDayFilesPresent, bool IncludesPartialDays)
{
    public static Task<HistoricalTradeWindow> Read(string root, ExchangeId exchange, Instrument instrument,
        DateTimeOffset start, DateTimeOffset asOf, CancellationToken token) => Read(root, exchange, instrument, start, asOf, token, null);

    internal static async Task<HistoricalTradeWindow> Read(string root, ExchangeId exchange, Instrument instrument,
        DateTimeOffset start, DateTimeOffset asOf, CancellationToken token, Action<TradeInfo>? onTrade)
    {
        if (start > asOf) throw new ArgumentException("Window start exceeds replay time.");
        var first = DateOnly.FromDateTime(start.UtcDateTime);
        var last = DateOnly.FromDateTime(asOf.UtcDateTime);
        var files = TradeLocalDailyFilePath.DiscoverCompleted(root, exchange, instrument)
            .Where(f => f.UtcDate >= first && f.UtcDate <= last).ToArray();
        long count = 0;
        decimal volume = 0, turnover = 0, takerBuyVolume = 0;
        TradeInfo? latest = null;
        DateOnly? previousDay = null;
        var partial = false;
        foreach (var file in files)
        {
            if (file.UtcDate == previousDay) throw new InvalidDataException($"Ambiguous recorder files for {file.UtcDate}.");
            previousDay = file.UtcDate;
            partial |= file.Path.EndsWith(".partial.jsonl", StringComparison.OrdinalIgnoreCase);
            var lineNumber = 0;
            await foreach (var line in File.ReadLinesAsync(file.Path, token))
            {
                var trade = LocalTradeJsonLineParser.ParseTrade(line, file.Path, ++lineNumber);
                if (trade.Timestamp < start || trade.Timestamp > asOf) continue;
                if (!string.Equals(exchange.Value, trade.Key.Exchange.Value, StringComparison.OrdinalIgnoreCase)
                    || trade.Key.Symbol != instrument || DateOnly.FromDateTime(trade.Timestamp.UtcDateTime) != file.UtcDate)
                    throw new InvalidDataException($"Trade provenance mismatch at {file.Path}, line {lineNumber}.");
                onTrade?.Invoke(trade);
                count++;
                volume += trade.Quantity;
                turnover += trade.Quantity * trade.Price;
                if (!trade.BuyerIsMaker) takerBuyVolume += trade.Quantity;
                if (latest == null || trade.Timestamp >= latest.Value.Timestamp) latest = trade;
            }
        }

        return new(exchange.Value, instrument.ToString(), start.ToUniversalTime(), asOf.ToUniversalTime(), count, volume, turnover,
            takerBuyVolume, latest?.Price, latest?.Timestamp, files.Length == last.DayNumber - first.DayNumber + 1, partial);
    }
}
