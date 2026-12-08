using System.Globalization;
using System.Threading.Channels;

using QuantaCandle.Core.Trading;

namespace QuantaCandle.Infra.Pipeline;

/// <summary>
/// Serializes historical processing using pending day files as a durable backlog and a bounded wake-up signal.
/// </summary>
internal sealed class TradeFinalizedFileWorker(
    string localRootDirectory,
    Func<ExchangeId, Instrument, DateOnly, string, CancellationToken, Task> process)
{
    private readonly Channel<byte> _wake = Channel.CreateBounded<byte>(new BoundedChannelOptions(1)
    {
        FullMode = BoundedChannelFullMode.DropWrite,
        SingleReader = true,
        AllowSynchronousContinuations = false,
    });

    /// <summary>
    /// Discovers pending files at startup and after checkpoints without accumulating in-memory work items.
    /// </summary>
    public async Task Run(ExchangeId exchange, IReadOnlyList<Instrument> instruments, CancellationToken cancellationToken)
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            foreach (var instrument in instruments.Distinct())
            {
                var directory = Path.GetDirectoryName(TradeLocalDailyFilePath.BuildScratch(localRootDirectory, exchange, instrument))!;
                if (!Directory.Exists(directory))
                {
                    continue;
                }

                foreach (var path in Directory.EnumerateFiles(directory, "*.pending.jsonl"))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var dateText = Path.GetFileName(path)[..^".pending.jsonl".Length];
                    if (DateOnly.TryParseExact(dateText, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var utcDate))
                    {
                        await process(exchange, instrument, utcDate, path, cancellationToken).ConfigureAwait(false);
                    }
                }
            }

            await _wake.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public void Signal() => _wake.Writer.TryWrite(0);
}
