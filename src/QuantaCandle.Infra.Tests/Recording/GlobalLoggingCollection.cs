namespace QuantaCandle.Infra.Tests.Recording;

/// <summary>
/// Runs tests that mutate process-wide logging state without overlapping any other test collection.
/// </summary>
[CollectionDefinition("Global logging", DisableParallelization = true)]
public sealed class GlobalLoggingCollection
{
}
