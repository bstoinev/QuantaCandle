using System.Threading.Channels;

using LogMachina;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using QuantaCandle.Core.Trading;
using QuantaCandle.Infra;
using QuantaCandle.Infra.Pipeline;
using QuantaCandle.Infra.Recording;

using SimpleInjector;

namespace QuantaCandle.TradeRecorder;

/// <summary>Hosts the recorder with an optional in-process consumer of accepted trades.</summary>
public static class TradeRecorderHost
{
    /// <summary>Starts the feed consumer before ingestion, and completes its feed after the final recorder flush.</summary>
    public static async Task<int> Run(TradeRecorderRunOptions options, Func<ExchangeId, ChannelReader<TradeInfo>, Task>? observeAccepted = null)
    {
        using var stopping = new CancellationTokenSource();
        ConsoleCancelEventHandler onCancel = (_, e) =>
        {
            e.Cancel = true;
            stopping.Cancel();
        };
        Console.CancelKeyPress += onCancel;
        try { return await RunHost(options, observeAccepted, stopping).ConfigureAwait(false); }
        finally { Console.CancelKeyPress -= onCancel; }
    }

    private static async Task<int> RunHost(TradeRecorderRunOptions options, Func<ExchangeId, ChannelReader<TradeInfo>, Task>? observeAccepted,
        CancellationTokenSource stopping)
    {
        using var ioc = new Container();
        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(builder => builder.ClearProviders())
            .ConfigureServices(services =>
            {
                services.Configure<HostOptions>(settings => settings.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.StopHost);
                services.AddSimpleInjector(ioc, simpleInjector => simpleInjector.AddHostedService<TradeCollectorHostedService>());
            })
            .UseConsoleLifetime()
            .Build();

        host.UseSimpleInjector(ioc);
        TradeRecorderCompositionRoot.Configure(ioc, options);
        ioc.Verify();

        if (options.Duration is { } duration) stopping.CancelAfter(duration);

        var log = ioc.GetInstance<ILogMachina<TradeCollectorHostedService>>();
        var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
        using var started = lifetime.ApplicationStarted.Register(() =>
        {
            var environment = host.Services.GetRequiredService<IHostEnvironment>();
            var version = typeof(TradeRecorderHost).Assembly.GetName().Version;
            log.Info($"Trade Recorder {version} started successfully.");
            log.Info($"Environment: {environment.EnvironmentName}");
            log.Info("Press Ctrl+C to shut down.");
        });

        TradeIngestWorker? worker = null;
        Task? observer = null;
        if (observeAccepted != null)
        {
            var exchange = ioc.GetInstance<ITradeSource>().Exchange;
            worker = ioc.GetInstance<TradeIngestWorker>();
            var reader = worker.OpenAcceptedTradeFeed(1024);
            observer = Task.Run(async () =>
            {
                try { await observeAccepted(exchange, reader).ConfigureAwait(false); }
                catch (Exception exception)
                {
                    log.Warn("Accepted trade observer stopped.");
                    log.Error(exception);
                }
            });
        }

        var hotkeyTask = ioc.GetInstance<ConsoleCheckpointHotkeyListener>().Run(stopping.Token);
        Exception? failure = null;
        try
        {
            await host.StartAsync(stopping.Token).ConfigureAwait(false);
            await host.WaitForShutdownAsync(stopping.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            Console.WriteLine("Trade recorder is shutting down...");
        }
        catch (Exception exception)
        {
            failure = exception;
        }
        finally
        {
            stopping.Cancel();
            try { await host.StopAsync(CancellationToken.None).ConfigureAwait(false); }
            catch (Exception exception) { failure ??= exception; }
            finally { worker?.CompleteAcceptedTradeFeed(); }

            try { await hotkeyTask.ConfigureAwait(false); }
            catch (OperationCanceledException) when (stopping.IsCancellationRequested) { }
            catch (Exception exception) { failure ??= exception; }
        }

        if (observer != null) await observer.ConfigureAwait(false);
        log.Info(TradePipelineStatsLogFormatter.Format(ioc.GetInstance<TradePipelineStats>().GetSnapshot()));

        if (failure == null)
        {
            log.Info("Trade Recorder execution completed successfully.");
            return 0;
        }

        try
        {
            var diagnostics = ioc.GetInstance<TradeRecorderDiagnostics>();
            diagnostics.Write("SHUTDOWN_FAILED", error: failure);
            diagnostics.Write("FATAL_ERROR", error: failure);
        }
        catch (Exception)
        {
        }

        log.Warn("Trade Recorder execution failed; trade persistence may be incomplete.");
        log.Error(failure);
        var outputDirectory = options.SinkRegistration.FileOptions?.OutputDirectory ?? options.SinkRegistration.S3Options?.LocalRootDirectory;
        log.Debug($"Trade recorder failed: outputDirectory={outputDirectory}.");
        Console.Error.WriteLine(failure);
        return 1;
    }
}
