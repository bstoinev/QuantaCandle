using System.Globalization;
using System.Threading.Channels;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Storage;

namespace QuantaCandle.Infra.Pipeline;

/// <summary>Projects contiguous Binance trades into provisional updates and completed one-minute UTC candles.</summary>
public sealed class BinanceCandleCompletion(Instrument instrument)
{
    public static readonly TimeSpan Width = TimeSpan.FromMinutes(1);

    private const int UpdateCapacity = 64;
    private readonly Channel<Update> _updates = Channel.CreateBounded<Update>(new BoundedChannelOptions(UpdateCapacity)
    {
        SingleReader = true,
        SingleWriter = true,
        AllowSynchronousContinuations = false,
        FullMode = BoundedChannelFullMode.DropOldest
    });

    private long? _lastId;
    private DateTimeOffset _lastTime;
    private DateTimeOffset _open;
    private TradeCandleAccumulator _bucket = new();
    private bool _synchronized;

    public sealed record Update(string Kind, TradeKey Trade, DateTimeOffset TradeTime, bool HasStartCoverage, HistoricalCandleWindow.Candle Candle);

    /// <summary>Drains a bounded batch of provisional snapshots. Older snapshots can be dropped for a slow reader.</summary>
    public Update[] DrainUpdates()
    {
        var pending = new List<Update>();
        for (var i = 0; i < UpdateCapacity && _updates.Reader.TryRead(out var update); i++) pending.Add(update);
        return pending.ToArray();
    }

    /// <summary>A later in-order trade closes a bucket. The initial or post-gap bucket only synchronizes the stream.</summary>
    public HistoricalCandleWindow.Candle? Observe(TradeInfo trade, DateTimeOffset now) => Observe(trade, now, publish: true);

    /// <summary>Rebuilds the _open _bucket without publishing or returning completed candles.</summary>
    public void Restore(TradeInfo trade, DateTimeOffset now) => Observe(trade, now, publish: false);

    private HistoricalCandleWindow.Candle? Observe(TradeInfo trade, DateTimeOffset now, bool publish)
    {
        if (!trade.Key.Exchange.Value.Equals("Binance", StringComparison.OrdinalIgnoreCase) || trade.Key.Symbol != instrument) return null;
        if (!long.TryParse(trade.Key.TradeId, NumberStyles.None, CultureInfo.InvariantCulture, out var id) || id <= _lastId) return null;

        if (trade.Timestamp > now || trade.Timestamp < _lastTime || trade.Price <= 0 || trade.Quantity <= 0)
        {
            _lastId = null;
            return null;
        }

        var nextOpen = new DateTimeOffset(trade.Timestamp.UtcTicks / Width.Ticks * Width.Ticks, TimeSpan.Zero);
        HistoricalCandleWindow.Candle? completed = null;
        if (_lastId == null || id - _lastId != 1)
        {
            _bucket = new();
            _open = nextOpen;
            _synchronized = false;
        }
        else if (nextOpen > _open)
        {
            if (_synchronized && publish) completed = HistoricalCandleWindow.Candle.From(_open, _bucket);
            _bucket = new();
            _open = nextOpen;
            _synchronized = true;
        }
        _bucket.Add(trade.Timestamp, trade.Key.TradeId, trade.Price, trade.Quantity, trade.BuyerIsMaker);
        _lastId = id;
        _lastTime = trade.Timestamp;
        if (publish)
        {
            var kind = _bucket.TradeCount == 1 ? "created" : "updated";
            _updates.Writer.TryWrite(new(kind, trade.Key, trade.Timestamp, _synchronized, HistoricalCandleWindow.Candle.From(_open, _bucket)));
        }
        return completed;
    }
}
