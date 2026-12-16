using System.Globalization;

using LogMachina;

using QuantaCandle.Core;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Storage;
using QuantaCandle.Infra.Recording;

namespace QuantaCandle.Infra.Pipeline;

/// <summary>
/// Persists recorder-owned scratch checkpoints, retaining the latest trade until shutdown.
/// </summary>
public sealed class TradeScratchCheckpointLifecycle(
    IClock clock,
    string localRootDirectory,
    ITradeFinalizedFileDispatcher tradeFinalizedFileDispatcher,
    ITradeSnapshotFileDispatcher tradeSnapshotFileDispatcher,
    IIngestionStateStore ingestionStateStore,
    ITradeGapScanner? tradeGapScanner,
    ITradeGapHealer? tradeGapHealer,
    ITradeDayBoundaryResolver? tradeDayBoundaryResolver,
    ILogMachina<TradeScratchCheckpointLifecycle> log,
    TradeRecorderDiagnostics? diagnostics = null,
    ITradeGapFetchClient? openDayGapFetchClient = null,
    TradeDailyArchive? dailyArchive = null) : ITradeCheckpointLifecycle
{
    private const int DeletePendingHResult = unchecked((int)0x8007012F);
    private const int MaxOpenDayMissingTrades = 400;
    private const int SharingViolationHResult = unchecked((int)0x80070020);
    private static readonly TimeSpan OpenDayFetchTimeout = TimeSpan.FromSeconds(2);

    private readonly SemaphoreSlim _checkpointGate = new(1, 1);
    private readonly HashSet<(ExchangeId Exchange, Instrument Symbol, DateOnly UtcDate)> _dispatchedDays = [];
    private readonly Lock _gate = new();
    private readonly Dictionary<(ExchangeId Exchange, Instrument Symbol), List<TradeInfo>> _pendingTradesByInstrument = [];
    private readonly Dictionary<(ExchangeId Exchange, Instrument Symbol), InstrumentScratchState> _scratchStatesByInstrument = [];
    private readonly TradeScratchReplayFilter _replayFilter = new();
    private readonly Dictionary<(ExchangeId Exchange, Instrument Symbol, DateOnly UtcDate), RolloverDiagnosticContext> _rolloverDiagnostics = [];
    private Dictionary<(ExchangeId Exchange, Instrument Symbol), TradeCheckpointSlice>? _checkpointSlices;
    private IReadOnlyList<ActiveScratchSnapshotContext> _lastCheckpointSnapshotContexts = [];
    private TradeFinalizedFileWorker? _finalizedFileWorker;

    /// <summary>
    /// Runs one supervised historical worker; pending files also recover work interrupted by a previous process.
    /// </summary>
    public Task RunFinalizedFiles(ExchangeId exchange, IReadOnlyList<Instrument> instruments, CancellationToken cancellationToken)
    {
        Task result = Task.CompletedTask;
        if (tradeGapScanner is not null && tradeGapHealer is not null)
        {
            TradeFinalizedFileWorker worker;
            lock (_gate)
            {
                if (_finalizedFileWorker is not null)
                {
                    throw new InvalidOperationException("The finalized-file worker has already been started.");
                }

                worker = _finalizedFileWorker = new TradeFinalizedFileWorker(localRootDirectory, ProcessFinalizedFile);
            }

            result = worker.Run(exchange, instruments, cancellationToken);
        }

        return result;
    }

    /// <summary>
    /// Tracks trades that should participate in checkpoints.
    /// </summary>
    public ValueTask<int> TrackAppendedTrades(IReadOnlyList<TradeInfo> trades, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var result = 0;

        lock (_gate)
        {
            foreach (var trade in trades)
            {
                var key = (trade.Key.Exchange, trade.Key.Symbol);
                if (!_pendingTradesByInstrument.TryGetValue(key, out var pendingTrades))
                {
                    pendingTrades = [];
                    _pendingTradesByInstrument[key] = pendingTrades;
                }

                pendingTrades.Add(trade);
            }

            result = _pendingTradesByInstrument.Sum(pair => pair.Value.Count);
        }

        return ValueTask.FromResult(result);
    }

    /// <summary>
    /// Persists every currently checkpointable trade to the scratch file and retains only the latest trade in memory.
    /// </summary>
    public ValueTask<bool> CheckpointActive(CancellationToken cancellationToken) => PersistCheckpoint(true, cancellationToken);

    /// <summary>
    /// Serializes persistence so concurrent instrument workers cannot append the same pending slices.
    /// </summary>
    private async ValueTask<bool> PersistCheckpoint(bool retainLatestTrade, CancellationToken cancellationToken)
    {
        await _checkpointGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        var measurement = diagnostics?.Capture();
        Exception? checkpointError = null;
        try
        {
            var retrying = _checkpointSlices is not null;
            await PersistCheckpointSlices(retainLatestTrade, cancellationToken).ConfigureAwait(false);
            if (retrying)
            {
                await PersistCheckpointSlices(retainLatestTrade, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception exception)
        {
            checkpointError = exception;
            log.Warn("Trade checkpoint did not complete; pending trades remain available for retry.");
            log.Error(exception);
            log.Debug($"Trade checkpoint failure: retainLatestTrade={retainLatestTrade}, localRoot={localRootDirectory}.");
            lock (_gate)
            {
                _scratchStatesByInstrument.Clear();
            }

            throw;
        }
        finally
        {
            EmitCheckpointDiagnostic(measurement, checkpointError);
            _checkpointGate.Release();
        }

        return true;
    }

    /// <summary>
    /// Persists a snapshot of pending trades and acknowledges it only after all persistence steps succeed.
    /// </summary>
    private async Task PersistCheckpointSlices(bool retainLatestTrade, CancellationToken cancellationToken)
    {
        Dictionary<(ExchangeId Exchange, Instrument Symbol), TradeCheckpointSlice> checkpointSlices;
        var checkpointSnapshotContexts = new List<ActiveScratchSnapshotContext>();

        lock (_gate)
        {
            checkpointSlices = _checkpointSlices ??= BuildCheckpointSlices(retainLatestTrade);
        }

        foreach (var pair in checkpointSlices)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (pair.Value.TradesToPersist.Count == 0)
            {
                continue;
            }

            var scratchPath = TradeLocalDailyFilePath.BuildScratch(localRootDirectory, pair.Key.Exchange, pair.Key.Symbol);
            if (!pair.Value.HasBaseline)
            {
                var baseline = await GetScratchStateAsync(pair.Key.Exchange, pair.Key.Symbol, scratchPath, cancellationToken).ConfigureAwait(false);
                pair.Value.PreviousTrade = baseline.LastRecordedTrade;
                pair.Value.TradesToPersist = await RecoverOpenDayBoundary(baseline, pair.Value.TradesToPersist, cancellationToken).ConfigureAwait(false);
                pair.Value.HasBaseline = true;
            }
            var persistenceState = pair.Value.PersistenceState
                ?? await PersistScratchStateAsync(pair.Key.Exchange, pair.Key.Symbol, scratchPath, pair.Value.TradesToPersist, cancellationToken).ConfigureAwait(false);
            pair.Value.PersistenceState = persistenceState;
            var gapTrades = pair.Value.PreviousTrade is null
                ? pair.Value.TradesToPersist
                : new[] { pair.Value.PreviousTrade.Value }.Concat(pair.Value.TradesToPersist).ToArray();
            await RecordCurrentBatchGapsAsync(pair.Key.Exchange, pair.Key.Symbol, gapTrades, cancellationToken).ConfigureAwait(false);

            lock (_gate)
            {
                _scratchStatesByInstrument[pair.Key] = persistenceState;
            }

            if (File.Exists(scratchPath))
            {
                checkpointSnapshotContexts.Add(new ActiveScratchSnapshotContext(pair.Key.Exchange, pair.Key.Symbol, scratchPath));
            }
        }

        lock (_gate)
        {
            ApplyCheckpointSlices(checkpointSlices);
            _checkpointSlices = null;
            _dispatchedDays.Clear();
            _rolloverDiagnostics.Clear();
            _lastCheckpointSnapshotContexts = checkpointSnapshotContexts;
            _finalizedFileWorker?.Signal();
        }
    }

    /// <summary>Backfills a bounded Binance gap before its first post-gap trade is appended under the checkpoint gate.</summary>
    private async Task<IReadOnlyList<TradeInfo>> RecoverOpenDayBoundary(InstrumentScratchState baseline, IReadOnlyList<TradeInfo> trades,
        CancellationToken cancellationToken)
    {
        if (openDayGapFetchClient is null || baseline.LastRecordedTrade is not {} tail || tail.Key.Exchange.Value != "Binance"
            || baseline.ActiveScratchUtcDate is not {} day || !TryGetTradeId(tail.Key.TradeId, out var tailId) || tailId <= 0)
            return trades;

        // Restart can replay the tail (or older rows) before delivering the first new trade.
        var nextIndex = 0;
        while (nextIndex < trades.Count && TryGetTradeId(trades[nextIndex].Key.TradeId, out var replayId) && replayId <= tailId)
            nextIndex++;
        if (nextIndex == trades.Count) return trades;

        var next = trades[nextIndex];
        if (DateOnly.FromDateTime(next.Timestamp.UtcDateTime) != day || next.Timestamp < tail.Timestamp
            || !TryGetTradeId(next.Key.TradeId, out var nextId) || nextId <= tailId || nextId - tailId is < 2 or > MaxOpenDayMissingTrades + 1)
            return trades;

        using var fetchDeadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        fetchDeadline.CancelAfter(OpenDayFetchTimeout);
        var range = new OpenDayGapPage(tail, next, tailId + 1, nextId);
        try
        {
            await openDayGapFetchClient.Fetch(tail.Key.Symbol, tailId + 1, nextId - 1, range, null, fetchDeadline.Token).ConfigureAwait(false);
            fetchDeadline.Token.ThrowIfCancellationRequested();
            if (range.IsComplete)
            {
                log.Info($"Recovered Binance open-day trades {tailId + 1}-{nextId - 1} before appending {next.Key}.");
                return [.. trades.Take(nextIndex), .. range.Trades, .. trades.Skip(nextIndex)];
            }
            log.Warn($"Incomplete Binance open-day backfill for {tail.Key.Symbol} {tailId + 1}-{nextId - 1}; gap retained for rollover.");
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested &&
            ex is HttpRequestException or OperationCanceledException or InvalidOperationException or InvalidDataException
                or System.Text.Json.JsonException or ArgumentException or IOException)
        {
            log.Warn($"Binance open-day backfill failed for {tail.Key.Symbol} {tailId + 1}-{nextId - 1}; gap retained for rollover.");
            log.Error(ex);
        }

        cancellationToken.ThrowIfCancellationRequested();
        return trades;
    }

    private sealed class OpenDayGapPage(TradeInfo tail, TradeInfo next, long firstId, long endExclusive) : ITradeGapFetchedPageSink
    {
        private long _expectedId = firstId;
        private DateTimeOffset _previousTimestamp = tail.Timestamp;

        public List<TradeInfo> Trades { get; } = [];
        public bool IsComplete => _expectedId == endExclusive;

        public ValueTask AcceptPage(IReadOnlyList<TradeInfo> pageTrades, CancellationToken cancellationToken)
        {
            foreach (var trade in pageTrades)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (trade.Key.Exchange != tail.Key.Exchange || trade.Key.Symbol != tail.Key.Symbol
                    || _expectedId >= endExclusive || !TryGetTradeId(trade.Key.TradeId, out var id) || id != _expectedId
                    || trade.Timestamp < _previousTimestamp || trade.Timestamp > next.Timestamp || trade.Price <= 0 || trade.Quantity <= 0)
                    throw new InvalidDataException("Invalid trade in the Binance open-day backfill.");
                Trades.Add(trade);
                _expectedId++;
                _previousTimestamp = trade.Timestamp;
            }
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>
    /// Exports point-in-time copies of the active persisted scratch files and dispatches them through the dedicated snapshot path.
    /// </summary>
    public async ValueTask<bool> DispatchActiveSnapshot(CancellationToken cancellationToken)
    {
        var snapshotUtcTimestamp = clock.UtcNow;
        List<ActiveScratchSnapshotContext> snapshotContexts;

        lock (_gate)
        {
            snapshotContexts = [.. _lastCheckpointSnapshotContexts];
        }

        var snapshotPaths = new List<(ExchangeId Exchange, Instrument Instrument, string SnapshotPath)>(snapshotContexts.Count);

        foreach (var snapshotContext in snapshotContexts)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var snapshotPath = TradeLocalDailyFilePath.BuildSnapshot(localRootDirectory, snapshotContext.Exchange, snapshotContext.Instrument, snapshotUtcTimestamp);
            var snapshotDirectory = Path.GetDirectoryName(snapshotPath);
            if (!string.IsNullOrWhiteSpace(snapshotDirectory))
            {
                Directory.CreateDirectory(snapshotDirectory);
            }

            log.Info($"Trade scratch snapshot export: exchange={snapshotContext.Exchange}, instrument={snapshotContext.Instrument}, from={snapshotContext.ScratchPath}, to={snapshotPath}.");
            File.Copy(snapshotContext.ScratchPath, snapshotPath, overwrite: false);
            snapshotPaths.Add((snapshotContext.Exchange, snapshotContext.Instrument, snapshotPath));
        }

        foreach (var snapshotPath in snapshotPaths)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await tradeSnapshotFileDispatcher.DispatchAsync(snapshotPath.Exchange, snapshotPath.Instrument, snapshotPath.SnapshotPath, cancellationToken).ConfigureAwait(false);
        }

        return snapshotPaths.Count > 0;
    }

    /// <summary>
    /// Persists the current scratch checkpoint state during graceful shutdown.
    /// </summary>
    public async ValueTask FlushOnShutdown(CancellationToken cancellationToken)
    {
        await PersistCheckpoint(false, cancellationToken).ConfigureAwait(false);
    }

    private Dictionary<(ExchangeId Exchange, Instrument Symbol), TradeCheckpointSlice> BuildCheckpointSlices(bool retainLatestTrade)
    {
        var result = new Dictionary<(ExchangeId Exchange, Instrument Symbol), TradeCheckpointSlice>();

        foreach (var pair in _pendingTradesByInstrument)
        {
            var pendingTrades = pair.Value;
            var originalTradesToPersist = pendingTrades.Take(Math.Max(0, pendingTrades.Count - (retainLatestTrade ? 1 : 0))).ToArray();
            var tradesToPersist = NormalizeCheckpointTrades(originalTradesToPersist);
            result[pair.Key] = new TradeCheckpointSlice(originalTradesToPersist.Length, tradesToPersist);
        }

        return result;
    }

    private void ApplyCheckpointSlices(Dictionary<(ExchangeId Exchange, Instrument Symbol), TradeCheckpointSlice> checkpointSlices)
    {
        foreach (var pair in checkpointSlices)
        {
            if (!_pendingTradesByInstrument.TryGetValue(pair.Key, out var pendingTrades))
            {
                continue;
            }

            if (pair.Value.PersistedTradeCount > 0)
            {
                pendingTrades.RemoveRange(0, Math.Min(pair.Value.PersistedTradeCount, pendingTrades.Count));
            }
        }
    }

    private async Task<InstrumentScratchState> PersistScratchStateAsync(
        ExchangeId exchange,
        Instrument instrument,
        string scratchPath,
        IReadOnlyList<TradeInfo> tradesToPersist,
        CancellationToken cancellationToken)
    {
        var result = InstrumentScratchState.Empty;
        var checkpointState = await GetScratchStateAsync(exchange, instrument, scratchPath, cancellationToken).ConfigureAwait(false);
        var currentScratchUtcDate = checkpointState.ActiveScratchUtcDate ?? DateOnly.FromDateTime(tradesToPersist[0].Timestamp.UtcDateTime);
        var remainingTrades = await ExcludeFinalizedReplay(exchange, instrument, tradesToPersist, cancellationToken).ConfigureAwait(false);
        if (remainingTrades.Count > 0 && DateOnly.FromDateTime(remainingTrades[0].Timestamp.UtcDateTime) < currentScratchUtcDate)
        {
            throw new InvalidOperationException($"Cannot checkpoint trades older than the active scratch UTC day {currentScratchUtcDate:yyyy-MM-dd} "
                + $"for {exchange}:{instrument}: closed-day data is unavailable for replay validation. Preserve and recover these trades before retrying.");
        }

        TradeInfo? lastRecordedTrade = checkpointState.LastRecordedTrade;
        result = checkpointState;

        while (remainingTrades.Count > 0)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var newestBatchUtcDate = DateOnly.FromDateTime(remainingTrades[^1].Timestamp.UtcDateTime);
            if (currentScratchUtcDate == newestBatchUtcDate)
            {
                await AppendTradesToScratchAsync(instrument, scratchPath, remainingTrades, cancellationToken).ConfigureAwait(false);
                lastRecordedTrade = remainingTrades[^1];
                result = new InstrumentScratchState(lastRecordedTrade, currentScratchUtcDate);
                remainingTrades.Clear();
            }
            else
            {
                var finalizedTrades = remainingTrades
                    .TakeWhile(trade => DateOnly.FromDateTime(trade.Timestamp.UtcDateTime) == currentScratchUtcDate)
                    .ToArray();

                if (finalizedTrades.Length == 0)
                {
                    if (File.Exists(scratchPath))
                    {
                        var recoveredFinalizedPath = await FinalizeScratchAsync(exchange, instrument, currentScratchUtcDate, scratchPath, cancellationToken).ConfigureAwait(false);
                        await DispatchFinalizedFileAsync(exchange, instrument, currentScratchUtcDate, recoveredFinalizedPath, cancellationToken).ConfigureAwait(false);
                    }

                    currentScratchUtcDate = DateOnly.FromDateTime(remainingTrades[0].Timestamp.UtcDateTime);
                    continue;
                }

                await AppendTradesToScratchAsync(instrument, scratchPath, finalizedTrades, cancellationToken).ConfigureAwait(false);
                lastRecordedTrade = finalizedTrades[^1];
                var finalizedPath = await FinalizeScratchAsync(exchange, instrument, currentScratchUtcDate, scratchPath, cancellationToken).ConfigureAwait(false);
                await DispatchFinalizedFileAsync(exchange, instrument, currentScratchUtcDate, finalizedPath, cancellationToken).ConfigureAwait(false);

                remainingTrades.RemoveRange(0, finalizedTrades.Length);
                currentScratchUtcDate = remainingTrades.Count > 0
                    ? DateOnly.FromDateTime(remainingTrades[0].Timestamp.UtcDateTime)
                    : default;
                result = remainingTrades.Count > 0
                    ? new InstrumentScratchState(lastRecordedTrade, currentScratchUtcDate)
                    : new InstrumentScratchState(lastRecordedTrade, null);
            }
        }

        return result;
    }

    /// <summary>
    /// Loads the in-memory or persisted scratch checkpoint baseline for one instrument.
    /// </summary>
    private async Task<InstrumentScratchState> GetScratchStateAsync(
        ExchangeId exchange,
        Instrument instrument,
        string scratchPath,
        CancellationToken cancellationToken)
    {
        InstrumentScratchState? result = null;

        lock (_gate)
        {
            _scratchStatesByInstrument.TryGetValue((exchange, instrument), out result);
        }

        if (result is not null)
        {
            return result;
        }

        if (!File.Exists(scratchPath))
        {
            return InstrumentScratchState.Empty;
        }

        log.Info($"Trade scratch checkpoint recovery: instrument={instrument}, path={scratchPath}.");
        var metadata = await TradeJsonlFile.TryReadScratchCheckpointMetadata(scratchPath, cancellationToken, log.Warn).ConfigureAwait(false);
        if (metadata is null)
        {
            log.Warn($"Trade scratch checkpoint recovery found an empty scratch file: instrument={instrument}, path={scratchPath}.");
            return InstrumentScratchState.Empty;
        }

        result = new InstrumentScratchState(metadata.LastRecordedTrade, metadata.ActiveScratchUtcDate);
        log.Debug($"Trade scratch checkpoint recovered: instrument={instrument}, activeScratchUtcDate={metadata.ActiveScratchUtcDate:yyyy-MM-dd}, lastTradeId={metadata.LastRecordedTrade.Key.TradeId}, lastTradeTimestampUtc={metadata.LastRecordedTrade.Timestamp:O}.");

        lock (_gate)
        {
            _scratchStatesByInstrument[(exchange, instrument)] = result;
        }

        return result;
    }

    private async Task AppendTradesToScratchAsync(
        Instrument instrument,
        string scratchPath,
        IReadOnlyList<TradeInfo> trades,
        CancellationToken cancellationToken)
    {
        var missingTrades = await _replayFilter.FindMissing(scratchPath, trades, cancellationToken).ConfigureAwait(false);
        var previousSize = diagnostics?.Enabled == true ? TradeRecorderDiagnostics.FileSize(scratchPath) ?? 0 : 0;
        log.Info($"Trade scratch checkpoint append: instrument={instrument}, path={scratchPath}, tradeCount={missingTrades.Length}.");
        await TradeJsonlFile.AppendTrades(scratchPath, missingTrades, cancellationToken).ConfigureAwait(false);
        _replayFilter.RecordAppend(scratchPath, missingTrades);
        if (missingTrades.Length == 0 && File.Exists(scratchPath))
        {
            using var stream = new FileStream(scratchPath, FileMode.Open, FileAccess.Write, FileShare.Read);
            stream.Flush(flushToDisk: true);
        }

        if (diagnostics?.Enabled == true)
        {
            RecordDiagnosticAppend(trades, missingTrades.Length, Math.Max(0, (TradeRecorderDiagnostics.FileSize(scratchPath) ?? previousSize) - previousSize));
        }
    }

    /// <summary>
    /// Reports pending checkpoint ownership and scratch metadata without reading trade payloads.
    /// </summary>
    private void EmitCheckpointDiagnostic(TradeRecorderDiagnostics.Measurement? before, Exception? error)
    {
        if (diagnostics?.Enabled == true)
        {
            try
            {
                long pending;
                (ExchangeId Exchange, Instrument Symbol)[] instruments;
                lock (_gate)
                {
                    pending = _pendingTradesByInstrument.Sum(pair => (long)pair.Value.Count)
                        - (_checkpointSlices?.Values.Sum(slice => (long)(slice.KnownDurableTrades?.Count ?? 0)) ?? 0);
                    instruments = _pendingTradesByInstrument.Keys.ToArray();
                }

                var scratchFiles = instruments.Select(instrument => new
                {
                    exchange = instrument.Exchange.ToString(),
                    instrument = instrument.Symbol.ToString(),
                    sizeBytes = TradeRecorderDiagnostics.FileSize(TradeLocalDailyFilePath.BuildScratch(localRootDirectory, instrument.Exchange, instrument.Symbol)),
                }).ToArray();
                diagnostics.CompleteCheckpoint(before, Math.Max(0, pending), scratchFiles, error);
            }
            catch (Exception)
            {
            }
        }
    }

    /// <summary>
    /// Tracks recognized durable identities only within the existing in-flight checkpoint, never on live ingestion.
    /// </summary>
    private void RecordDiagnosticAppend(IReadOnlyList<TradeInfo> trades, int appendedCount, long appendedBytes)
    {
        if (diagnostics?.Enabled == true)
        {
            try
            {
                diagnostics.RecordDurableAppend(appendedCount, appendedBytes);
                var newlyRecognized = 0;
                foreach (var trade in trades)
                {
                    if (_checkpointSlices?.TryGetValue((trade.Key.Exchange, trade.Key.Symbol), out var slice) == true)
                    {
                        slice.KnownDurableTrades ??= [];
                        if (slice.KnownDurableTrades.Add(trade.Key))
                        {
                            newlyRecognized++;
                        }
                    }
                }

                diagnostics.RecordAlreadyDurable(Math.Max(0, newlyRecognized - appendedCount));
            }
            catch (Exception)
            {
            }
        }
    }

    /// <summary>
    /// Recognizes replay after a rollover move succeeded but a later checkpoint step failed.
    /// </summary>
    private async Task<List<TradeInfo>> ExcludeFinalizedReplay(
        ExchangeId exchange,
        Instrument instrument,
        IReadOnlyList<TradeInfo> trades,
        CancellationToken cancellationToken)
    {
        var result = new List<TradeInfo>();
        foreach (var day in trades.GroupBy(trade => DateOnly.FromDateTime(trade.Timestamp.UtcDateTime)))
        {
            if (_dispatchedDays.Contains((exchange, instrument, day.Key)))
            {
                if (diagnostics?.Enabled == true)
                {
                    RecordDiagnosticAppend(day.ToArray(), 0, 0);
                }

                continue;
            }

            var finalizedPath = TradeLocalDailyFilePath.Build(localRootDirectory, exchange, instrument, day.Key);
            var partialPath = TradeLocalDailyFilePath.BuildPartial(localRootDirectory, exchange, instrument, day.Key);
            var pendingPath = TradeLocalDailyFilePath.BuildPending(localRootDirectory, exchange, instrument, day.Key);
            string? FindRecordedPath() => File.Exists(pendingPath) ? pendingPath
                : File.Exists(finalizedPath) ? finalizedPath : File.Exists(partialPath) ? partialPath : null;

            var batch = day.ToArray();
            var recordedPath = FindRecordedPath();
            var firstRecordedPath = recordedPath;
            TradeInfo[]? missingTrades = null;
            Exception? rawReadError = null;
            for (var attempt = 0; recordedPath is not null && attempt < 2; attempt++)
            {
                try
                {
                    missingTrades = await TradeScratchReplayFilter.FindUnrecorded(recordedPath, batch, cancellationToken, requireExistingFile: true)
                        .ConfigureAwait(false);
                    break;
                }
                catch (Exception exception) when (exception is FileNotFoundException or DirectoryNotFoundException
                    || (exception is IOException or UnauthorizedAccessException)
                    && (!File.Exists(recordedPath) || exception.HResult == DeletePendingHResult))
                {
                    // The worker can promote pending to final, then the hook can remove the final JSONL.
                    rawReadError = exception;
                    recordedPath = FindRecordedPath();
                }
                catch (Exception exception) when (OperatingSystem.IsWindows() && recordedPath == finalizedPath
                    && (exception is UnauthorizedAccessException || exception is IOException && exception.HResult == SharingViolationHResult))
                {
                    // A Windows archiver may hold the published JSONL open with delete access.
                    rawReadError = exception;
                    break;
                }
            }

            var evidence = TradeClosedDayEvidence.Read(finalizedPath, exchange, instrument, day.Key);
            if (evidence is not null)
            {
                if (File.Exists(pendingPath) || File.Exists(partialPath))
                {
                    throw new InvalidDataException($"Closed-day evidence conflicts with pending or partial data for '{finalizedPath}'.");
                }

                evidence.ValidateReplay(batch, finalizedPath);
            }

            if (missingTrades is not null)
            {
                if (missingTrades.Length > 0)
                {
                    throw new InvalidOperationException($"The finalized day file already exists for UTC day {day.Key:yyyy-MM-dd}: {recordedPath}.");
                }

                if (recordedPath != pendingPath && (tradeGapScanner is null || tradeGapHealer is null))
                {
                    await DispatchFinalizedFileAsync(exchange, instrument, day.Key, recordedPath!, cancellationToken, recordDispatch: evidence is null)
                        .ConfigureAwait(false);
                }
            }
            else if (evidence is null)
            {
                if (firstRecordedPath is not null)
                {
                    throw new InvalidOperationException($"Closed-day JSONL could not be read during replay without verified evidence for '{finalizedPath}'.", rawReadError);
                }

                result.AddRange(batch);
                continue;
            }

            if (diagnostics?.Enabled == true)
            {
                RecordDiagnosticAppend(batch, 0, 0);
            }
        }

        return result;
    }

    private async Task<string> FinalizeScratchAsync(
        ExchangeId exchange,
        Instrument instrument,
        DateOnly utcDate,
        string scratchPath,
        CancellationToken cancellationToken)
    {
        var started = diagnostics?.Capture();
        string result;
        try
        {
            result = await FinalizeScratchCore(exchange, instrument, utcDate, scratchPath, cancellationToken).ConfigureAwait(false);
            if (diagnostics?.Enabled == true)
            {
                _rolloverDiagnostics[(exchange, instrument, utcDate)] = new RolloverDiagnosticContext(started?.Timestamp,
                    TradeRecorderDiagnostics.FileSize(result), tradeGapHealer is null || tradeGapScanner is null ? "notConfigured"
                        : result.EndsWith(".partial.jsonl", StringComparison.OrdinalIgnoreCase) ? "partial" : "complete");
            }
        }
        catch (Exception exception)
        {
            if (diagnostics?.Enabled == true)
            {
                diagnostics.Write("ROLLOVER_FAILED", new
                {
                    exchange = exchange.ToString(),
                    instrument = instrument.ToString(),
                    utcDate,
                    durationMs = started is null ? (double?)null : System.Diagnostics.Stopwatch.GetElapsedTime(started.Timestamp).TotalMilliseconds,
                }, exception);
            }
            throw;
        }

        return result;
    }

    /// <summary>
    /// Closes the UTC day without waiting for historical healing when a healer is configured.
    /// </summary>
    private Task<string> FinalizeScratchCore(
        ExchangeId exchange,
        Instrument instrument,
        DateOnly utcDate,
        string scratchPath,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var finalizedPath = TradeLocalDailyFilePath.Build(localRootDirectory, exchange, instrument, utcDate);
        var partialFinalizedPath = TradeLocalDailyFilePath.BuildPartial(localRootDirectory, exchange, instrument, utcDate);
        var finalizedDirectory = Path.GetDirectoryName(finalizedPath);

        if (!string.IsNullOrWhiteSpace(finalizedDirectory))
        {
            Directory.CreateDirectory(finalizedDirectory);
        }

        var pendingPath = TradeLocalDailyFilePath.BuildPending(localRootDirectory, exchange, instrument, utcDate);
        if (File.Exists(finalizedPath) || File.Exists(partialFinalizedPath) || File.Exists(pendingPath)
            || TradeClosedDayEvidence.Read(finalizedPath, exchange, instrument, utcDate) is not null)
        {
            throw new InvalidOperationException($"Closed-day data or evidence already exists for '{finalizedPath}'.");
        }

        var result = tradeGapScanner is not null && tradeGapHealer is not null ? pendingPath : finalizedPath;
        log.Info($"Trade scratch checkpoint finalize: exchange={exchange}, instrument={instrument}, utcDate={utcDate:yyyy-MM-dd}, from={scratchPath}, to={result}.");
        File.Move(scratchPath, result);
        _replayFilter.Forget(scratchPath);

        return Task.FromResult(result);
    }

    /// <summary>
    /// Heals and publishes a closed day outside the checkpoint gate, retaining pending data on cancellation.
    /// </summary>
    private async Task ProcessFinalizedFile(ExchangeId exchange, Instrument instrument, DateOnly utcDate, string pendingPath, CancellationToken cancellationToken)
    {
        // Do not process a move whose checkpoint still owns an unacknowledged persistence slice.
        await _checkpointGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        var canProcess = _checkpointSlices is null;
        _checkpointGate.Release();
        if (!canProcess)
        {
            return;
        }

        var started = diagnostics?.Capture();
        var dispatchStarted = false;
        try
        {
            var finalizedPath = TradeLocalDailyFilePath.Build(localRootDirectory, exchange, instrument, utcDate);
            if (File.Exists(finalizedPath)
                || File.Exists(TradeLocalDailyFilePath.BuildPartial(localRootDirectory, exchange, instrument, utcDate))
                || TradeClosedDayEvidence.Read(finalizedPath, exchange, instrument, utcDate) is not null)
            {
                throw new InvalidOperationException($"Pending and completed files coexist for UTC day {utcDate:yyyy-MM-dd}: {pendingPath}.");
            }

            var (path, archiveSkipReason, evidence) = await TryHealRolloverFinalizedDayAsync(exchange, instrument, utcDate, pendingPath, cancellationToken)
                .ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            if (path == pendingPath)
            {
                path = finalizedPath;
                File.Move(pendingPath, path);
            }

            var context = new RolloverDiagnosticContext(started?.Timestamp, TradeRecorderDiagnostics.FileSize(path),
                path.EndsWith(".partial.jsonl", StringComparison.OrdinalIgnoreCase) ? "partial" : "complete");
            dispatchStarted = true;
            await DispatchFinalizedFileAsync(exchange, instrument, utcDate, path, cancellationToken, context, recordDispatch: false).ConfigureAwait(false);

            if (dailyArchive is not null)
            {
                if (evidence is not null && path == finalizedPath)
                {
                    try
                    {
                        evidence.Publish(path, cancellationToken);
                        if (TradeClosedDayEvidence.Read(path, exchange, instrument, utcDate) != evidence)
                        {
                            throw new InvalidDataException($"Published closed-day evidence does not match the verified day '{path}'.");
                        }
                    }
                    catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or InvalidDataException)
                    {
                        log.Warn($"Trade archiving skipped for '{path}': could not persist closed-day evidence. The JSONL was retained.");
                        log.Error(exception);
                        return;
                    }

                    await dailyArchive.Run(path, exchange, instrument, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    log.Warn($"Trade archiving skipped for '{path}': {archiveSkipReason ?? "the day was not published as a regular daily file"}.");
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            log.Info($"Trade rollover processing interrupted: exchange={exchange}, instrument={instrument}, utcDate={utcDate:yyyy-MM-dd}. Local day data remains available for recovery.");
            diagnostics?.Write("ROLLOVER_INTERRUPTED", new { exchange = exchange.ToString(), instrument = instrument.ToString(), utcDate });
            throw;
        }
        catch (Exception exception)
        {
            log.Warn($"Trade rollover processing failed: exchange={exchange}, instrument={instrument}, utcDate={utcDate:yyyy-MM-dd}.");
            log.Error(exception);
            if (!dispatchStarted)
            {
                diagnostics?.Write("ROLLOVER_FAILED", new { exchange = exchange.ToString(), instrument = instrument.ToString(), utcDate }, exception);
            }
            throw;
        }
    }

    private async Task DispatchFinalizedFileAsync(
        ExchangeId exchange,
        Instrument instrument,
        DateOnly utcDate,
        string finalizedPath,
        CancellationToken cancellationToken,
        RolloverDiagnosticContext? context = null,
        bool recordDispatch = true)
    {
        if (finalizedPath.EndsWith(".pending.jsonl", StringComparison.OrdinalIgnoreCase))
        {
            return;
        }

        Exception? dispatchError = null;
        try
        {
            await tradeFinalizedFileDispatcher.DispatchAsync(exchange, instrument, utcDate, finalizedPath, cancellationToken).ConfigureAwait(false);
            if (recordDispatch)
            {
                _dispatchedDays.Add((exchange, instrument, utcDate));
            }
        }
        catch (Exception exception)
        {
            dispatchError = exception;
            throw;
        }
        finally
        {
            if (diagnostics?.Enabled == true)
            {
                if (context is null)
                {
                    _rolloverDiagnostics.TryGetValue((exchange, instrument, utcDate), out context);
                }
                diagnostics.Write(dispatchError is null ? "ROLLOVER_COMPLETED" : "ROLLOVER_FAILED", new
                {
                    exchange = exchange.ToString(),
                    instrument = instrument.ToString(),
                    utcDate,
                    durationMs = context?.Started is null ? (double?)null : System.Diagnostics.Stopwatch.GetElapsedTime(context.Started.Value).TotalMilliseconds,
                    finalizedSizeBytes = context?.FinalizedSizeBytes ?? TradeRecorderDiagnostics.FileSize(finalizedPath),
                    healingOutcome = context?.HealingOutcome ?? "recoveredFinalizedFile",
                }, dispatchError);
            }
        }
    }

    private async Task RecordCurrentBatchGapsAsync(
        ExchangeId exchange,
        Instrument instrument,
        IReadOnlyList<TradeInfo> tradesToPersist,
        CancellationToken cancellationToken)
    {
        for (var i = 1; i < tradesToPersist.Count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var previousTrade = tradesToPersist[i - 1];
            var currentTrade = tradesToPersist[i];
            var hasPreviousTradeId = TryGetTradeId(previousTrade.Key.TradeId, out var previousTradeId);
            var hasCurrentTradeId = TryGetTradeId(currentTrade.Key.TradeId, out var currentTradeId);
            var hasGap = hasPreviousTradeId
                && hasCurrentTradeId
                && currentTradeId > previousTradeId + 1;

            if (hasGap)
            {
                var gapId = Guid.NewGuid();
                var fromExclusive = new TradeWatermark(previousTrade.Key.TradeId, previousTrade.Timestamp);
                var toInclusive = new TradeWatermark(currentTrade.Key.TradeId, currentTrade.Timestamp);
                var openGap = TradeGap.CreateOpen(gapId, exchange, instrument, fromExclusive, currentTrade.Timestamp);
                var missingTradeIds = new MissingTradeIdRange(previousTradeId + 1, currentTradeId - 1);

                await ingestionStateStore.RecordGapAsync(openGap, cancellationToken).ConfigureAwait(false);
                await ingestionStateStore.RecordGapAsync(openGap.ToBounded(toInclusive, missingTradeIds), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static bool TryGetTradeId(string tradeIdText, out long tradeId)
    {
        var result = long.TryParse(tradeIdText, NumberStyles.None, CultureInfo.InvariantCulture, out tradeId);
        return result;
    }

    /// <summary>
    /// Runs one deterministic rollover healing pass for the finalized UTC day and downgrades the file name to partial when gaps remain.
    /// </summary>
    private async Task<(string Path, string? CompressionSkipReason, TradeClosedDayEvidence? Evidence)> TryHealRolloverFinalizedDayAsync(
        ExchangeId exchange,
        Instrument instrument,
        DateOnly utcDate,
        string finalizedPath,
        CancellationToken cancellationToken)
    {
        var result = finalizedPath;
        string? archiveSkipReason = "rollover verification did not complete";
        TradeClosedDayEvidence? evidence = null;

        if (tradeGapScanner is null || tradeGapHealer is null)
        {
            return (result, archiveSkipReason, evidence);
        }

        try
        {
            var (repairPlans, _, _) = await BuildRolloverRepairPlansAsync(exchange, instrument, utcDate, finalizedPath, cancellationToken).ConfigureAwait(false);
            if (repairPlans.Count > 0)
            {
                log.Info($"Trade rollover healing start: exchange={exchange}, instrument={instrument}, utcDate={utcDate:yyyy-MM-dd}, repairPlanCount={repairPlans.Count}, path={finalizedPath}.");

                foreach (var repairPlan in repairPlans)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    await HealPlannedGapAsync(exchange, instrument, finalizedPath, repairPlan, cancellationToken).ConfigureAwait(false);
                }
            }

            var (remainingRepairPlans, verificationFailure, verifiedEvidence) = await BuildRolloverRepairPlansAsync(
                exchange, instrument, utcDate, finalizedPath, cancellationToken, verifyCoverage: dailyArchive is not null).ConfigureAwait(false);
            archiveSkipReason = verificationFailure;
            if (remainingRepairPlans.Count > 0)
            {
                archiveSkipReason = "unresolved trade gaps remain";
                var partialFinalizedPath = TradeLocalDailyFilePath.BuildPartial(localRootDirectory, exchange, instrument, utcDate);
                var remainingGapText = string.Join(", ", remainingRepairPlans.Select(static plan => $"{plan.Gap.MissingTradeIds?.FirstTradeId}-{plan.Gap.MissingTradeIds?.LastTradeId}"));

                log.Warn($"Trade rollover healing incomplete: exchange={exchange}, instrument={instrument}, utcDate={utcDate:yyyy-MM-dd}, remainingGapCount={remainingRepairPlans.Count}, remainingGaps=[{remainingGapText}], finalPath={partialFinalizedPath}.");
                File.Move(finalizedPath, partialFinalizedPath);
                result = partialFinalizedPath;
            }
            else
            {
                evidence = verifiedEvidence;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            var partialFinalizedPath = TradeLocalDailyFilePath.BuildPartial(localRootDirectory, exchange, instrument, utcDate);

            archiveSkipReason = "rollover scan or verification failed";
            log.Warn($"Trade rollover healing failed: exchange={exchange}, instrument={instrument}, utcDate={utcDate:yyyy-MM-dd}. Finalizing partial day file.");
            log.Error(ex);

            if (File.Exists(finalizedPath) && !File.Exists(partialFinalizedPath))
            {
                File.Move(finalizedPath, partialFinalizedPath);
            }

            result = File.Exists(partialFinalizedPath)
                ? partialFinalizedPath
                : finalizedPath;
        }

        return (result, archiveSkipReason, evidence);
    }

    /// <summary>
    /// Combines local gaps with BestEffort UTC boundary gaps and optionally checks for positive coverage evidence.
    /// </summary>
    private async Task<(IReadOnlyList<TradeGapRepairPlan> Plans, string? VerificationFailure, TradeClosedDayEvidence? Evidence)> BuildRolloverRepairPlansAsync(
        ExchangeId exchange,
        Instrument instrument,
        DateOnly utcDate,
        string finalizedPath,
        CancellationToken cancellationToken,
        bool verifyCoverage = false)
    {
        var candidateFile = CreateCandidateFile(finalizedPath, utcDate);
        var scanRequest = new TradeGapScanRequest(localRootDirectory, [candidateFile], []);
        var scanResult = await tradeGapScanner!
            .Scan(scanRequest, cancellationToken)
            .ConfigureAwait(false);
        var result = CreateRepairPlans(scanResult);

        var boundaryTradePair = await TryReadBoundaryTradePairAsync(finalizedPath, exchange, instrument, utcDate, verifyCoverage, cancellationToken).ConfigureAwait(false);
        string? verificationFailure = "both UTC day boundaries could not be verified";
        TradeClosedDayEvidence? evidence = null;
        if (boundaryTradePair is not null && tradeDayBoundaryResolver is not null)
        {
            try
            {
                var boundary = await tradeDayBoundaryResolver
                    .Resolve(
                        exchange,
                        instrument,
                        utcDate,
                        TradeDayBoundaryResolutionMode.BestEffort,
                        cancellationToken)
                    .ConfigureAwait(false);

                if (verifyCoverage)
                {
                    var local = boundaryTradePair.Value;
                    if (scanResult.TotalFilesScanned != 1 || scanResult.TotalTradesScanned != local.TradeCount || scanResult.SkippedNonNumericTradeCount != 0
                        || !local.RowsMatchExpectedIdentity)
                    {
                        verificationFailure = "the local scan did not verify canonical positive trade IDs for the expected stream and UTC day";
                    }
                    else if (boundary.Warning is null && boundary.ExpectedLastTradeId is { } last
                        && boundary.Exchange == exchange && boundary.Symbol == instrument && boundary.UtcDate == utcDate)
                    {
                        var first = boundary.ExpectedFirstTradeId;
                        if (local.MinimumTradeId == first && local.MaximumTradeId == last && local.TradeCount == last - first + 1)
                        {
                            evidence = TradeClosedDayEvidence.Create(exchange, instrument, utcDate, first, last, local.TradeCount);
                            verificationFailure = null;
                        }
                        else
                        {
                            verificationFailure = "the local trade count or ID range does not match the verified UTC boundaries";
                        }
                    }
                }

                if (!string.IsNullOrWhiteSpace(boundary.Warning))
                {
                    log.Warn($"Trade rollover boundary verification inconsistency: exchange={exchange}, instrument={instrument}, utcDate={utcDate:yyyy-MM-dd}. {boundary.Warning}");
                }

                var startBoundaryGap = TradeDayBoundaryGapPlanner.CreateStartBoundaryGap(
                    boundary,
                    boundaryTradePair.Value.FirstTradeId,
                    boundaryTradePair.Value.FirstNumericTradeId,
                    boundaryTradePair.Value.FirstTimestamp,
                    candidateFile.Path,
                    boundaryTradePair.Value.FirstLineNumber,
                    boundaryTradePair.Value.FirstTimestamp);
                if (startBoundaryGap is not null)
                {
                    result.Add(new TradeGapRepairPlan(startBoundaryGap.Value.Gap, startBoundaryGap.Value.AffectedRange));
                }

                var endBoundaryGap = TradeDayBoundaryGapPlanner.CreateEndBoundaryGap(
                    boundary,
                    boundaryTradePair.Value.LastTradeId,
                    boundaryTradePair.Value.LastNumericTradeId,
                    boundaryTradePair.Value.LastTimestamp,
                    candidateFile.Path,
                    boundaryTradePair.Value.LastLineNumber,
                    boundaryTradePair.Value.LastTimestamp);
                if (endBoundaryGap is not null)
                {
                    result.Add(new TradeGapRepairPlan(endBoundaryGap.Value.Gap, endBoundaryGap.Value.AffectedRange));
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                evidence = null;
                verificationFailure = "UTC day boundary resolution failed";
                log.Warn($"Trade rollover boundary resolution failed: exchange={exchange}, instrument={instrument}, utcDate={utcDate:yyyy-MM-dd}. Continuing without boundary repair planning.");
                log.Error(ex);
            }
        }

        result = result
            .OrderBy(static plan => plan.Gap.MissingTradeIds?.FirstTradeId ?? long.MaxValue)
            .ThenBy(static plan => plan.Gap.MissingTradeIds?.LastTradeId ?? long.MaxValue)
            .ToList();
        return (result, verificationFailure, evidence);
    }

    /// <summary>
    /// Heals one planned rollover gap using the existing local fetch and splice flow.
    /// </summary>
    private async Task HealPlannedGapAsync(
        ExchangeId exchange,
        Instrument instrument,
        string finalizedPath,
        TradeGapRepairPlan repairPlan,
        CancellationToken cancellationToken)
    {
        if (repairPlan.Gap.MissingTradeIds is null)
        {
            return;
        }

        var missingTradeIds = repairPlan.Gap.MissingTradeIds.Value;
        var candidateFile = CreateCandidateFile(finalizedPath, DateOnly.FromDateTime(repairPlan.Gap.FromExclusive.Timestamp.UtcDateTime));

        try
        {
            var request = new TradeGapHealRequest(
                localRootDirectory,
                exchange,
                instrument,
                missingTradeIds.FirstTradeId,
                missingTradeIds.LastTradeId,
                [candidateFile],
                repairPlan.AffectedRange,
                [missingTradeIds]);
            var healResult = await tradeGapHealer!
                .Heal(request, cancellationToken)
                .ConfigureAwait(false);

            log.Info($"Trade rollover healing attempt completed: exchange={exchange}, instrument={instrument}, path={finalizedPath}, requestedRange={missingTradeIds.FirstTradeId}-{missingTradeIds.LastTradeId}, outcome={healResult.Outcome}, fullCoverage={healResult.HasFullRequestedCoverage}.");
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            log.Warn($"Trade rollover healing attempt failed: exchange={exchange}, instrument={instrument}, path={finalizedPath}, requestedRange={missingTradeIds.FirstTradeId}-{missingTradeIds.LastTradeId}.");
            log.Error(ex);
        }
    }

    /// <summary>
    /// Reads the local first and last trade identifiers for the finalized UTC day file.
    /// </summary>
    private static async Task<BoundaryTradePair?> TryReadBoundaryTradePairAsync(
        string finalizedPath, ExchangeId exchange, Instrument instrument, DateOnly utcDate, bool verifyCoverage, CancellationToken cancellationToken)
    {
        BoundaryTrade? firstTrade = null;
        BoundaryTrade? lastTrade = null;
        var lineNumber = 0;
        var rowsMatchExpectedIdentity = true;
        var tradeCount = 0L;
        var minimumTradeId = long.MaxValue;
        var maximumTradeId = long.MinValue;

        await foreach (var line in File.ReadLinesAsync(finalizedPath, cancellationToken).ConfigureAwait(false))
        {
            lineNumber++;
            if (string.IsNullOrWhiteSpace(line))
            {
                continue;
            }

            var trade = LocalTradeJsonLineParser.ParseTrade(line, finalizedPath, lineNumber);
            var hasTradeId = TryGetTradeId(trade.Key.TradeId, out var numericTradeId);
            if (!hasTradeId)
            {
                throw new InvalidOperationException($"TradeId '{trade.Key.TradeId}' in '{finalizedPath}' must be numeric for rollover healing.");
            }

            var boundaryTrade = new BoundaryTrade(
                trade.Key.TradeId,
                numericTradeId,
                trade.Timestamp.ToUniversalTime(),
                lineNumber);
            if (firstTrade is null)
            {
                firstTrade = boundaryTrade;
            }

            lastTrade = boundaryTrade;
            if (verifyCoverage)
            {
                rowsMatchExpectedIdentity &= string.Equals(trade.Key.Exchange.Value, exchange.Value, StringComparison.OrdinalIgnoreCase)
                    && trade.Key.Symbol == instrument && DateOnly.FromDateTime(boundaryTrade.Timestamp.UtcDateTime) == utcDate
                    && TradeClosedDayEvidence.IsCanonicalId(trade.Key.TradeId, numericTradeId);
                tradeCount++;
                minimumTradeId = Math.Min(minimumTradeId, numericTradeId);
                maximumTradeId = Math.Max(maximumTradeId, numericTradeId);
            }
        }

        BoundaryTradePair? result = firstTrade is not null && lastTrade is not null
            ? new BoundaryTradePair(firstTrade.Value, lastTrade.Value, rowsMatchExpectedIdentity, minimumTradeId, maximumTradeId, tradeCount)
            : null;
        return result;
    }

    /// <summary>
    /// Converts a scan result into gap repair plans aligned by gap index and affected range index.
    /// </summary>
    private static List<TradeGapRepairPlan> CreateRepairPlans(TradeGapScanResult scanResult)
    {
        var result = new List<TradeGapRepairPlan>(scanResult.DetectedGaps.Count);

        for (var i = 0; i < scanResult.DetectedGaps.Count; i++)
        {
            var affectedRange = i < scanResult.AffectedRanges.Count
                ? scanResult.AffectedRanges[i]
                : null;
            result.Add(new TradeGapRepairPlan(scanResult.DetectedGaps[i], affectedRange));
        }

        return result;
    }

    private TradeGapAffectedFile CreateCandidateFile(string finalizedPath, DateOnly utcDate)
    {
        var relativePath = Path.GetRelativePath(localRootDirectory, finalizedPath);
        var result = new TradeGapAffectedFile(relativePath, utcDate);
        return result;
    }

    private static TradeInfo[] NormalizeCheckpointTrades(IReadOnlyList<TradeInfo> trades)
    {
        var orderedTrades = trades
            .OrderBy(trade => trade.Timestamp)
            .ThenBy(trade => trade.Key.TradeId, StringComparer.Ordinal);
        var seenTradeKeys = new HashSet<TradeKey>();
        var result = new List<TradeInfo>(trades.Count);

        foreach (var trade in orderedTrades)
        {
            if (seenTradeKeys.Add(trade.Key))
            {
                result.Add(trade);
            }
        }

        return result.ToArray();
    }

    /// <summary>
    /// Describes the active scratch state for one exchange instrument stream.
    /// </summary>
    private sealed class InstrumentScratchState(TradeInfo? lastRecordedTrade, DateOnly? activeScratchUtcDate)
    {
        public static InstrumentScratchState Empty { get; } = new(null, null);

        public DateOnly? ActiveScratchUtcDate { get; } = activeScratchUtcDate;

        public TradeInfo? LastRecordedTrade { get; } = lastRecordedTrade;
    }

    /// <summary>
    /// Retains only per-day rollover measurements until the in-flight checkpoint is acknowledged.
    /// </summary>
    private sealed record RolloverDiagnosticContext(long? Started, long? FinalizedSizeBytes, string HealingOutcome);

    /// <summary>
    /// Describes the trades that should be appended to a scratch checkpoint file for one instrument.
    /// </summary>
    private sealed class TradeCheckpointSlice(
        int persistedTradeCount,
        IReadOnlyList<TradeInfo> tradesToPersist)
    {
        /// <summary>
        /// Gets or sets batch-bounded diagnostic identities recognized as durable before checkpoint acknowledgment.
        /// </summary>
        public HashSet<TradeKey>? KnownDurableTrades { get; set; }

        /// <summary>
        /// Gets or sets whether the pre-persistence baseline has been captured, including an empty baseline.
        /// </summary>
        public bool HasBaseline { get; set; }

        /// <summary>
        /// Gets or sets the completed persistence stage retained until gap recording succeeds.
        /// </summary>
        public InstrumentScratchState? PersistenceState { get; set; }

        /// <summary>
        /// Gets or sets the preceding committed trade used to detect gaps across checkpoint boundaries.
        /// </summary>
        public TradeInfo? PreviousTrade { get; set; }

        /// <summary>
        /// Gets the number of trades that were persisted from the front of the pending in-memory sequence.
        /// </summary>
        public int PersistedTradeCount { get; } = persistedTradeCount;

        /// <summary>
        /// Gets the trades that should be appended to the instrument scratch file.
        /// </summary>
        public IReadOnlyList<TradeInfo> TradesToPersist { get; set; } = tradesToPersist;
    }

    /// <summary>
    /// Describes one persisted active scratch file that can be exported as a point-in-time snapshot.
    /// </summary>
    private sealed class ActiveScratchSnapshotContext(ExchangeId exchange, Instrument instrument, string scratchPath)
    {
        public ExchangeId Exchange { get; } = exchange;

        public Instrument Instrument { get; } = instrument;

        public string ScratchPath { get; } = scratchPath;
    }

    /// <summary>
    /// Describes one local first or last trade used during rollover boundary planning.
    /// </summary>
    private readonly record struct BoundaryTrade(string TradeId, long NumericTradeId, DateTimeOffset Timestamp, int LineNumber);

    /// <summary>
    /// Describes the local first and last trade ids for one finalized UTC day file.
    /// </summary>
    private readonly record struct BoundaryTradePair(
        BoundaryTrade First, BoundaryTrade Last, bool RowsMatchExpectedIdentity, long MinimumTradeId, long MaximumTradeId, long TradeCount)
    {
        public string FirstTradeId => First.TradeId;

        public long FirstNumericTradeId => First.NumericTradeId;

        public DateTimeOffset FirstTimestamp => First.Timestamp;

        public int FirstLineNumber => First.LineNumber;

        public string LastTradeId => Last.TradeId;

        public long LastNumericTradeId => Last.NumericTradeId;

        public DateTimeOffset LastTimestamp => Last.Timestamp;

        public int LastLineNumber => Last.LineNumber;
    }

    /// <summary>
    /// Describes one bounded rollover repair request.
    /// </summary>
    private sealed class TradeGapRepairPlan(TradeGap gap, TradeGapAffectedRange? affectedRange)
    {
        public TradeGapAffectedRange? AffectedRange { get; } = affectedRange;

        public TradeGap Gap { get; } = gap;
    }
}
