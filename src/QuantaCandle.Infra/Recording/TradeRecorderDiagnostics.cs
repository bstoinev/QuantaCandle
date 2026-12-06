using System.Diagnostics;
using System.Globalization;
using System.Text.Json;

using LogMachina;

using QuantaCandle.Core;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Pipeline;

namespace QuantaCandle.Infra.Recording;

/// <summary>
/// Writes opt-in event-driven JSONL diagnostics, with all counts scoped to this recorder execution.
/// </summary>
public sealed class TradeRecorderDiagnostics(
    bool enabled,
    string outputDirectory,
    IClock clock,
    TradePipelineStats stats,
    ILogMachina<TradeRecorderDiagnostics> log) : ITradeRecorderDiagnostics
{
    private static readonly JsonSerializerOptions JsonOptions = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };
    /// <summary>
    /// Reads file metadata only, returning no value if unavailable.
    /// </summary>
    public static long? FileSize(string path)
    {
        long? result = null;
        try
        {
            if (File.Exists(path))
            {
                result = new FileInfo(path).Length;
            }
        }
        catch (Exception)
        {
        }

        return result;
    }

    private long _alreadyDurableTrades;
    private long _appendedBytes;
    private long _durableTrades;
    private readonly Lock _gate = new();
    private long _lastCheckpointAccepted;
    private long _lastCheckpointTimestamp = Stopwatch.GetTimestamp();
    private int[] _lastCollections = [GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2)];
    private bool _shutdownReported;
    private readonly long _started = Stopwatch.GetTimestamp();

    private long AcceptedTrades()
    {
        var snapshot = stats.GetSnapshot();
        var result = snapshot.TradesReceived - snapshot.DuplicatesDropped;
        return result;
    }

    /// <summary>
    /// Captures event-boundary process and GC measurements without forcing a collection.
    /// </summary>
    public sealed record Measurement(long Timestamp, double WorkingSetMb, double PrivateMemoryMb, double ManagedHeapMb, int Gen0, int Gen1, int Gen2,
        long DurableTrades, long AppendedBytes);

    public bool Enabled { get; } = enabled;

    public Measurement? Capture()
    {
        Measurement? result = null;
        if (Enabled)
        {
            try
            {
                using var process = Process.GetCurrentProcess();
                result = new Measurement(Stopwatch.GetTimestamp(), process.WorkingSet64 / 1048576d, process.PrivateMemorySize64 / 1048576d,
                    GC.GetTotalMemory(false) / 1048576d, GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2),
                    Interlocked.Read(ref _durableTrades), Interlocked.Read(ref _appendedBytes));
            }
            catch (Exception)
            {
            }
        }

        return result;
    }

    /// <summary>
    /// Emits one checkpoint record with before/after measurements, actual durable appends, and accepted throughput.
    /// </summary>
    public void CompleteCheckpoint(Measurement? before, long pendingTrades, object? scratchFiles, Exception? error)
    {
        if (Enabled)
        {
            lock (_gate)
            {
                var accepted = AcceptedTrades();
                var now = Stopwatch.GetTimestamp();
                var elapsed = Stopwatch.GetElapsedTime(_lastCheckpointTimestamp, now).TotalSeconds;
                var after = Capture();
                Write(error is null ? "CHECKPOINT_COMPLETED" : "CHECKPOINT_FAILED", new
                {
                    durationMs = before is null ? (double?)null : Stopwatch.GetElapsedTime(before.Timestamp, now).TotalMilliseconds,
                    tradesAppended = before is null ? (long?)null : Interlocked.Read(ref _durableTrades) - before.DurableTrades,
                    bytesAppended = before is null ? (long?)null : Interlocked.Read(ref _appendedBytes) - before.AppendedBytes,
                    acceptedTradesPerSecond = elapsed > 0 ? (accepted - _lastCheckpointAccepted) / elapsed : 0,
                    pendingTrades = pendingTrades + Math.Max(0, accepted - stats.GetSnapshot().TradesWritten),
                    scratchFiles,
                    before,
                    after,
                    workingSetDeltaMb = after is null || before is null ? (double?)null : after.WorkingSetMb - before.WorkingSetMb,
                    privateMemoryDeltaMb = after is null || before is null ? (double?)null : after.PrivateMemoryMb - before.PrivateMemoryMb,
                    managedHeapDeltaMb = after is null || before is null ? (double?)null : after.ManagedHeapMb - before.ManagedHeapMb,
                }, error);
                _lastCheckpointAccepted = accepted;
                _lastCheckpointTimestamp = now;
            }
        }
    }

    /// <summary>
    /// Credits accepted replay already present on disk without counting it as a new physical append.
    /// </summary>
    public void RecordAlreadyDurable(int trades)
    {
        if (Enabled)
        {
            Interlocked.Add(ref _alreadyDurableTrades, trades);
        }
    }

    /// <summary>
    /// Advances durable counters only after the trade append and disk flush succeed.
    /// </summary>
    public void RecordDurableAppend(int trades, long bytes)
    {
        if (Enabled)
        {
            Interlocked.Add(ref _durableTrades, trades);
            Interlocked.Add(ref _appendedBytes, bytes);
        }
    }

    /// <summary>
    /// Appends one independently readable record and closes the shared-read stream after every event.
    /// </summary>
    public void Write(string eventName, object? details = null, Exception? error = null)
    {
        if (Enabled)
        {
            try
            {
                lock (_gate)
                {
                    var isShutdown = eventName is "SHUTDOWN_COMPLETED" or "SHUTDOWN_FAILED";
                    if (!isShutdown || !_shutdownReported)
                    {
                        var now = clock.UtcNow.ToUniversalTime();
                        var measurement = Capture();
                        var collections = new[] { GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2) };
                        var record = new
                        {
                            timestampUtc = now,
                            eventName,
                            uptimeSeconds = Stopwatch.GetElapsedTime(_started).TotalSeconds,
                            totalAcceptedTrades = AcceptedTrades(),
                            totalDurablyPersistedTrades = Interlocked.Read(ref _durableTrades) + Interlocked.Read(ref _alreadyDurableTrades),
                            newlyPersistedTrades = Interlocked.Read(ref _durableTrades),
                            persistenceScope = "acceptedThisRun",
                            memory = measurement,
                            gcCollectionDeltas = new
                            {
                                gen0 = collections[0] - _lastCollections[0],
                                gen1 = collections[1] - _lastCollections[1],
                                gen2 = collections[2] - _lastCollections[2],
                            },
                            details,
                            error = error is null ? null : new { type = error.GetType().FullName, error.Message, error.StackTrace },
                        };
                        var directory = Path.Combine(outputDirectory, "diagnostics");
                        Directory.CreateDirectory(directory);
                        var path = Path.Combine(directory, now.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + ".jsonl");
                        using var stream = new FileStream(path, FileMode.Append, FileAccess.Write, FileShare.Read);
                        using var writer = new StreamWriter(stream);
                        writer.WriteLine(JsonSerializer.Serialize(record, JsonOptions));
                        _lastCollections = collections;
                        _shutdownReported |= isShutdown;
                    }
                }
            }
            catch (Exception exception)
            {
                try
                {
                    log.Warn("Recorder diagnostics could not be written; recording continues.");
                    log.Error(exception);
                    log.Debug($"Recorder diagnostics event={eventName}, outputDirectory={outputDirectory}.");
                }
                catch (Exception)
                {
                }
            }
        }
    }
}
