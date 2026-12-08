using LogMachina;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using QuantaCandle.Infra;
using QuantaCandle.Infra.Pipeline;
using QuantaCandle.Infra.Recording;

using SimpleInjector;

try
{
    return await Run(args).ConfigureAwait(false);
}
catch (Exception exception)
{
    Console.Error.WriteLine(exception);
    return 1;
}

static async Task<int> Run(string[] args)
{
    if (TradeRecorderCommand.IsHelpRequest(args))
    {
        TradeRecorderCommand.WriteHelp(Console.Out);
        return 0;
    }

    TradeRecorderRunOptions runOptions;

    try
    {
        runOptions = TradeRecorderCommand.Parse(args);
    }
    catch (ArgumentException ex)
    {
        Console.Error.WriteLine(ex.Message);
        return 2;
    }

    using var stopCts = new CancellationTokenSource();
    Console.CancelKeyPress += (_, e) =>
    {
        e.Cancel = true;
        stopCts.Cancel();
    };

    var ioc = new Container();

    using IHost host = Host.CreateDefaultBuilder()
        .ConfigureLogging(builder => builder.ClearProviders())
        .ConfigureServices(services =>
        {
            services.Configure<HostOptions>(options => options.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.StopHost);
            services.AddSimpleInjector(ioc, simpleInjector => simpleInjector.AddHostedService<TradeCollectorHostedService>());
        })
        .UseConsoleLifetime()
        .Build();

    host.UseSimpleInjector(ioc);

    TradeRecorderCompositionRoot.Configure(ioc, runOptions);

    ioc.Verify();

    if (runOptions.Duration is { } duration)
    {
        stopCts.CancelAfter(duration);
    }

    var log = ioc.GetInstance<ILogMachina<TradeCollectorHostedService>>();
    var hotkeyListener = ioc.GetInstance<ConsoleCheckpointHotkeyListener>();
    var hotkeyListenerTask = hotkeyListener.Run(stopCts.Token);

    var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
    lifetime.ApplicationStarted.Register(() =>
    {
        var env = host.Services.GetRequiredService<IHostEnvironment>();
        var ver = typeof(Program).Assembly.GetName().Version;

        log.Info($"Trade Recorder {ver} started successfully.");
        log.Info($"Environment: {env.EnvironmentName}");
        log.Info("Press Ctrl+C to shut down.");
    });

    Exception? failure = null;
    try
    {
        await host.StartAsync(stopCts.Token).ConfigureAwait(false);
        await host.WaitForShutdownAsync(stopCts.Token).ConfigureAwait(false);
    }
    catch (OperationCanceledException) when (stopCts.IsCancellationRequested)
    {
        Console.WriteLine($"Trade recorder is shutting down...");
    }
    catch (Exception exception)
    {
        failure = exception;
    }
    finally
    {
        stopCts.Cancel();
        try
        {
            await host.StopAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            failure ??= exception;
        }

        try
        {
            await AwaitHotkeyListener(hotkeyListenerTask).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            failure ??= exception;
        }
    }

    var stats = ioc.GetInstance<TradePipelineStats>();
    var msg = TradePipelineStatsLogFormatter.Format(stats.GetSnapshot());

    log.Info(msg);

    var result = 0;
    if (failure is null)
    {
        log.Info("Trade Recorder execution completed successfully.");
    }
    else
    {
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
        var outputDirectory = runOptions.SinkRegistration.FileOptions?.OutputDirectory ?? runOptions.SinkRegistration.S3Options?.LocalRootDirectory;
        log.Debug($"Trade recorder failed: outputDirectory={outputDirectory}.");
        Console.Error.WriteLine(failure);
        result = 1;
    }

    return result;
}

static async Task AwaitHotkeyListener(Task hotkeyListenerTask)
{
    try
    {
        await hotkeyListenerTask.ConfigureAwait(false);
    }
    catch (OperationCanceledException)
    {
    }
}
