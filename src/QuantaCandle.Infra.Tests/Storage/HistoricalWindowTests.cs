using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Storage;
using QuantaCandle.Testing;

namespace QuantaCandle.Infra.Tests.Storage;

/// <summary>Verifies the historical query boundary over recorder-owned daily archives.</summary>
public sealed class HistoricalWindowTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HistoryDoesNotSeeTradesAfterCutoffAndReportsPartialCoverage(bool partial)
    {
        var root = ProjectArtifacts.CreateDirectory("historical-window-").FullName;
        try
        {
            var token = TestContext.Current.CancellationToken;
            var exchange = new ExchangeId("Binance");
            var instrument = Instrument.Parse("BTC-USDT");
            var start = new DateTimeOffset(2026, 3, 12, 12, 0, 0, TimeSpan.Zero);
            var utcDay = DateOnly.FromDateTime(start.UtcDateTime);
            var path = partial ? TradeLocalDailyFilePath.BuildPartial(root, exchange, instrument, utcDay)
                : TradeLocalDailyFilePath.Build(root, exchange, instrument, utcDay);
            await TradeJsonlFile.AppendTrades(path,
                [new(new(exchange, instrument, "1"), start, 100, 2, false),
                 new(new(exchange, instrument, "2"), start.AddMinutes(1), 200, 3, true)], token);

            var overview = await HistoricalTradeWindow.Read(root, exchange, instrument, start, start.AddSeconds(59), token);
            Assert.Equal(1, overview.TradeCount);
            Assert.Equal(200, overview.QuoteTurnover);
            Assert.Equal(100, overview.LastPrice);
            Assert.True(overview.AllRequestedDayFilesPresent);
            Assert.Equal(partial, overview.IncludesPartialDays);

            var candles = await HistoricalCandleWindow.Read(root, exchange, instrument, start, start.AddMinutes(1), "1m",
                TimeSpan.FromMinutes(1), token);
            var candle = Assert.Single(candles.Candles);
            Assert.Equal(100, candle.Close);
            Assert.Equal(1, candle.TradeCount);
            Assert.Equal(partial, candles.IncludesPartialDays);
        }
        finally
        {
            ProjectArtifacts.DeleteDirectory(root);
        }
    }
}
