using System.Globalization;

using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Pipeline;

namespace QuantaCandle.Infra.Tests.Pipeline;

/// <summary>Verifies that an unread provisional buffer cannot delay candle completion.</summary>
public sealed class BinanceCandleCompletionTests
{
    [Fact(Timeout = 5000)]
    public void FullUpdateBufferRetainsLatestSnapshotsAndContinuesClosingCandles()
    {
        var instrument = Instrument.Parse("BTC-USDT");
        var exchange = new ExchangeId("Binance");
        var projection = new BinanceCandleCompletion(instrument);
        var minute = DateTimeOffset.UnixEpoch.AddMinutes(1);

        TradeInfo Trade(int id, DateTimeOffset time) =>
            new(new(exchange, instrument, id.ToString(CultureInfo.InvariantCulture)), time, 100, 1, false);

        Assert.Null(projection.Observe(Trade(0, minute.AddSeconds(-1)), minute));
        for (var id = 1; id <= 128; id++)
            Assert.Null(projection.Observe(Trade(id, minute), minute));

        var boundary = minute.AddMinutes(1);
        var closed = projection.Observe(Trade(129, boundary), boundary);
        Assert.NotNull(closed);
        Assert.Equal(minute, closed.OpenTime);
        Assert.Equal(128, closed.TradeCount);
        Assert.Equal(128m, closed.BaseVolume);

        var updates = projection.DrainUpdates();
        Assert.Equal(Enumerable.Range(66, 64).Select(id => id.ToString(CultureInfo.InvariantCulture)), updates.Select(update => update.Trade.TradeId));
        Assert.Equal("created", updates[^1].Kind);
        Assert.Empty(projection.DrainUpdates());
    }
}
