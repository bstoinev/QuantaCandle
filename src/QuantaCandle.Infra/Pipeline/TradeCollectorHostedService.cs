using System.Threading.Channels;
using System.Runtime.ExceptionServices;
using LogMachina;
using Microsoft.Extensions.Hosting;
using QuantaCandle.Core.Trading;
using QuantaCandle.Infra.Options;

namespace QuantaCandle.Infra.Pipeline;

/// <summary>
/// Coordinates live collectors and drains their channels before completing graceful shutdown persistence.
/// </summary>
public sealed class TradeCollectorHostedService(
    CollectorOptions options,
    RetryOptions retryOptions,
    ITradeSource tradeSource,
    ITradeRecorderStartupTask tradeRecorderStartupTask,
    TradeIngestWorker ingestWorker,
    ILogMachina<TradeCollectorHostedService> log,
    ITradeRecorderDiagnostics? diagnostics = null) : BackgroundService
{
    private readonly CancellationTokenSource _shutdownAbort = new();

    /// <summary>
    /// Uses the host shutdown deadline as an explicit abort boundary while allowing the normal channel drain to complete.
    /// </summary>
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        using var registration = cancellationToken.Register(() => _shutdownAbort.Cancel());
        await base.StopAsync(cancellationToken).ConfigureAwait(false);
        if (cancellationToken.IsCancellationRequested)
        {
            _shutdownAbort.Cancel();
            log.Warn("Trade shutdown deadline expired; drain and persistence were aborted and may be incomplete.");
            log.Debug($"Trade shutdown abort: instrumentCount={options.Instruments.Count}.");
            ReportDiagnostic("SHUTDOWN_FAILED", error: new OperationCanceledException("The host shutdown deadline expired.", cancellationToken));
            cancellationToken.ThrowIfCancellationRequested();
        }

        if (ExecuteTask is not null)
        {
            await ExecuteTask.ConfigureAwait(false);
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        ReportDiagnostic("STARTUP");
        try
        {
            await ExecuteRecorder(stoppingToken).ConfigureAwait(false);
            ReportDiagnostic("SHUTDOWN_COMPLETED");
        }
        catch (OperationCanceledException exception) when (stoppingToken.IsCancellationRequested
            && !_shutdownAbort.IsCancellationRequested && exception.CancellationToken == stoppingToken)
        {
            ReportDiagnostic("SHUTDOWN_COMPLETED");
        }
        catch (Exception exception)
        {
            ReportDiagnostic("SHUTDOWN_FAILED", error: exception);
            if (exception is not OperationCanceledException || !_shutdownAbort.IsCancellationRequested)
            {
                ReportDiagnostic("FATAL_ERROR", error: exception);
            }

            throw;
        }
    }

    /// <summary>
    /// Keeps diagnostic callback failures from masking the original runtime or persistence failure.
    /// </summary>
    private void ReportDiagnostic(string eventName, object? details = null, Exception? error = null)
    {
        try
        {
            diagnostics?.Write(eventName, details, error);
        }
        catch (Exception)
        {
        }
    }

    /// <summary>
    /// Runs startup discovery, collectors, and ingestion until draining completes or the runtime fails.
    /// </summary>
    private async Task ExecuteRecorder(CancellationToken stoppingToken)
    {
        await tradeRecorderStartupTask.Run(tradeSource.Exchange, options.Instruments, stoppingToken).ConfigureAwait(false);

        using var collectorCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var collectorToken = collectorCts.Token;
        using var finalizedFilesCts = new CancellationTokenSource();
        var finalizedFilesTask = ingestWorker.RunFinalizedFiles(tradeSource.Exchange, options.Instruments, finalizedFilesCts.Token);

        var pipelines = new List<(Channel<TradeInfo> Channel, Task CollectorTask, Task IngestTask)>(options.Instruments.Count);

        foreach (Instrument instrument in options.Instruments)
        {
            var channel = BoundedChannelFactory.CreateTradeChannel(options.ChannelCapacity);
            var collectorTask = CollectInstrument(instrument, channel.Writer, collectorToken);
            var ingestTask = ingestWorker.Run(channel.Reader, options, _shutdownAbort.Token, _shutdownAbort.Token);
            pipelines.Add((channel, collectorTask, ingestTask));
        }

        Exception? runtimeError = null;
        try
        {
            await MonitorRuntime(pipelines, collectorCts, stoppingToken, finalizedFilesTask).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            runtimeError = exception;
            throw;
        }
        finally
        {
            // Live channel draining and final scratch persistence finish before historical work is joined.
            finalizedFilesCts.Cancel();
            try
            {
                await finalizedFilesTask.WaitAsync(_shutdownAbort.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (finalizedFilesCts.IsCancellationRequested && !_shutdownAbort.IsCancellationRequested)
            {
            }
            catch (Exception exception) when (runtimeError is not null)
            {
                if (!ReferenceEquals(exception, runtimeError))
                {
                    log.Warn("Finalized-file worker failed during runtime cleanup.");
                    log.Error(exception);
                }
            }
        }
    }

    private async Task MonitorRuntime(
        IReadOnlyList<(Channel<TradeInfo> Channel, Task CollectorTask, Task IngestTask)> pipelines,
        CancellationTokenSource collectorCts,
        CancellationToken stoppingToken,
        Task finalizedFilesTask)
    {
        var activeCollectors = pipelines.Select(static pipeline => pipeline.CollectorTask).ToHashSet();
        var activeIngests = pipelines.Select(static pipeline => pipeline.IngestTask).ToHashSet();
        var shutdownTask = Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
        var monitorFinalizedFiles = true;

        while (activeCollectors.Count != 0 || activeIngests.Count != 0)
        {
            if (stoppingToken.IsCancellationRequested)
            {
                await Shutdown(pipelines, collectorCts).ConfigureAwait(false);
                break;
            }

            var monitoredTasks = new List<Task>(activeCollectors.Count + activeIngests.Count + 1);
            monitoredTasks.AddRange(activeCollectors);
            monitoredTasks.AddRange(activeIngests);
            monitoredTasks.Add(shutdownTask);
            if (monitorFinalizedFiles)
            {
                monitoredTasks.Add(finalizedFilesTask);
            }

            var completedTask = await Task.WhenAny(monitoredTasks).ConfigureAwait(false);
            if (completedTask == shutdownTask || stoppingToken.IsCancellationRequested)
            {
                await Shutdown(pipelines, collectorCts).ConfigureAwait(false);
                break;
            }

            if (completedTask == finalizedFilesTask)
            {
                monitorFinalizedFiles = false;
                var fatalException = GetFatalException(finalizedFilesTask, stoppingToken);
                if (fatalException is not null)
                {
                    await FailRuntime(pipelines, collectorCts, finalizedFilesTask, fatalException).ConfigureAwait(false);
                }

                continue;
            }

            var pipeline = pipelines.First(pipeline => pipeline.CollectorTask == completedTask || pipeline.IngestTask == completedTask);
            if (completedTask == pipeline.CollectorTask)
            {
                activeCollectors.Remove(pipeline.CollectorTask);
                pipeline.Channel.Writer.TryComplete();

                var fatalException = GetFatalException(pipeline.CollectorTask, stoppingToken);
                if (fatalException is not null)
                {
                    await FailRuntime(pipelines, collectorCts, pipeline.CollectorTask, fatalException).ConfigureAwait(false);
                }
            }
            else
            {
                activeIngests.Remove(pipeline.IngestTask);

                var fatalException = GetFatalException(pipeline.IngestTask, stoppingToken);
                if (fatalException is not null)
                {
                    await FailRuntime(pipelines, collectorCts, pipeline.IngestTask, fatalException).ConfigureAwait(false);
                }
            }
        }
    }

    private static Exception? GetFatalException(Task task, CancellationToken stoppingToken)
    {
        Exception? result = null;

        if (task.IsFaulted)
        {
            result = task.Exception?.InnerExceptions.Count == 1
                ? task.Exception.InnerException
                : task.Exception;
        }
        else if (task.IsCanceled && !stoppingToken.IsCancellationRequested)
        {
            result = new TaskCanceledException(task);
        }

        return result;
    }

    private async Task FailRuntime(
        IReadOnlyList<(Channel<TradeInfo> Channel, Task CollectorTask, Task IngestTask)> pipelines,
        CancellationTokenSource collectorCts,
        Task failedTask,
        Exception fatalException)
    {
        collectorCts.Cancel();

        foreach ((Channel<TradeInfo> channel, _, _) in pipelines)
        {
            channel.Writer.TryComplete();
        }

        await AwaitTasksForCleanup(pipelines.Select(static pipeline => pipeline.CollectorTask), "Collector task failed during cleanup after a fatal runtime error.")
            .WaitAsync(_shutdownAbort.Token).ConfigureAwait(false);
        await AwaitTasksForCleanup(pipelines.Select(static pipeline => pipeline.IngestTask).Where(task => task != failedTask), "Ingest worker failed during cleanup after a fatal runtime error.")
            .WaitAsync(_shutdownAbort.Token).ConfigureAwait(false);

        ExceptionDispatchInfo.Capture(fatalException).Throw();
    }

    private async Task Shutdown(
        IReadOnlyList<(Channel<TradeInfo> Channel, Task CollectorTask, Task IngestTask)> pipelines,
        CancellationTokenSource collectorCts)
    {
        collectorCts.Cancel();

        try
        {
            await AwaitTasksForCleanup(pipelines.Select(static pipeline => pipeline.CollectorTask), "Collector task failed during shutdown.")
                .WaitAsync(_shutdownAbort.Token).ConfigureAwait(false);
        }
        finally
        {
            foreach ((Channel<TradeInfo> channel, _, _) in pipelines)
            {
                channel.Writer.TryComplete();
            }
        }

        await Task.WhenAll(pipelines.Select(static pipeline => pipeline.IngestTask)).WaitAsync(_shutdownAbort.Token).ConfigureAwait(false);
    }

    private async Task AwaitTasksForCleanup(IEnumerable<Task> tasks, string warningMessage)
    {
        try
        {
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            log.Warn(warningMessage);
            log.Error(ex);
        }
    }

    private async Task CollectInstrument(Instrument instrument, ChannelWriter<TradeInfo> writer, CancellationToken stoppingToken)
    {
        TimeSpan delay = retryOptions.InitialDelay;
        var connectedPreviously = false;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (tradeSource.Exchange.ToString() == "Stub" && diagnostics?.Enabled == true)
                {
                    ReportDiagnostic(connectedPreviously ? "RECONNECTED" : "CONNECTED", new { exchange = "Stub", instrument = instrument.ToString() });
                    connectedPreviously = true;
                }

                await foreach (TradeInfo trade in tradeSource.GetLiveTrades(instrument, stoppingToken))
                {
                    await writer.WriteAsync(trade, stoppingToken).ConfigureAwait(false);
                }

                return;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                log.Warn($"Trade source failed for {instrument}; retrying in {delay} with the following exception: {ex}");
                await Task.Delay(delay, stoppingToken).ConfigureAwait(false);

                delay = TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, retryOptions.MaxDelay.TotalMilliseconds));
            }
        }
    }
}
