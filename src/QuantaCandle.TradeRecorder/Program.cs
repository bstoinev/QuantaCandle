using QuantaCandle.Infra;
using QuantaCandle.TradeRecorder;

if (TradeRecorderCommand.IsHelpRequest(args))
{
    TradeRecorderCommand.WriteHelp(Console.Out);
    return 0;
}

TradeRecorderRunOptions options;
try { options = TradeRecorderCommand.Parse(args); }
catch (ArgumentException exception)
{
    Console.Error.WriteLine(exception.Message);
    return 2;
}

try { return await TradeRecorderHost.Run(options).ConfigureAwait(false); }
catch (Exception exception)
{
    Console.Error.WriteLine(exception);
    return 1;
}
