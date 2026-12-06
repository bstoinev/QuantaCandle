namespace QuantaCandle.Core.Trading;

/// <summary>
/// Receives optional recorder events without allowing diagnostic failures to escape into trading operations.
/// </summary>
public interface ITradeRecorderDiagnostics
{
    bool Enabled { get; }

    /// <summary>
    /// Writes one best-effort event; implementations must isolate all logging failures.
    /// </summary>
    void Write(string eventName, object? details = null, Exception? error = null);
}
