using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

using QuantaCandle.Core.Trading;

namespace QuantaCandle.Infra.Storage;

/// <summary>
/// Recorder-owned evidence of one closed day's exact canonical trade IDs, independent of archive format or location.
/// </summary>
internal sealed record TradeClosedDayEvidence(int Version, string Exchange, string Instrument, DateOnly UtcDate, long FirstId, long LastId, long Count)
{
    private const int CurrentVersion = 1;
    private const int MaximumFileLength = 4096;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
        AllowDuplicateProperties = false,
    };

    internal static TradeClosedDayEvidence Create(ExchangeId exchange, Instrument instrument, DateOnly date, long first, long last, long count) =>
        new(CurrentVersion, exchange.Value, instrument.ToString(), date, first, last, count);

    internal static string GetPath(string finalizedPath) => Path.ChangeExtension(finalizedPath, ".closed-day.json");

    /// <summary>Reads only the canonical sidecar for this day. Storage errors and invalid data fail closed.</summary>
    internal static TradeClosedDayEvidence? Read(string finalizedPath, ExchangeId exchange, Instrument instrument, DateOnly date)
    {
        var path = GetPath(finalizedPath);
        FileStream stream;
        try
        {
            var attributes = File.GetAttributes(path);
            if ((attributes & (FileAttributes.Directory | FileAttributes.ReparsePoint)) != 0)
            {
                throw new InvalidDataException($"Closed-day evidence must be a regular file: '{path}'.");
            }

            stream = File.OpenRead(path);
        }
        catch (FileNotFoundException)
        {
            return null;
        }
        catch (DirectoryNotFoundException)
        {
            return null;
        }

        using (stream)
        {
            try
            {
                if (stream.Length is > 0 and <= MaximumFileLength
                    && JsonSerializer.Deserialize<TradeClosedDayEvidence>(stream, JsonOptions) is { } evidence
                    && evidence.Version == CurrentVersion && evidence.Exchange == exchange.Value
                    && evidence.Instrument == instrument.ToString() && evidence.UtcDate == date
                    && evidence.FirstId > 0 && evidence.LastId >= evidence.FirstId && evidence.Count == evidence.LastId - evidence.FirstId + 1)
                {
                    return evidence;
                }
            }
            catch (JsonException exception)
            {
                throw new InvalidDataException($"Malformed closed-day evidence: '{path}'.", exception);
            }
        }

        throw new InvalidDataException($"Closed-day evidence has an invalid version, identity, or trade ID range: '{path}'.");
    }

    /// <summary>Recognizes the same textual trade ID keys as a raw JSONL replay check.</summary>
    internal static bool IsCanonicalId(string text, long id)
    {
        Span<char> canonical = stackalloc char[19]; // long.MaxValue has 19 digits.
        return id > 0 && id.TryFormat(canonical, out var length, provider: CultureInfo.InvariantCulture)
            && text.AsSpan().SequenceEqual(canonical[..length]);
    }

    /// <summary>Flushes a new sidecar and publishes it with a same-directory move that never overwrites prior evidence.</summary>
    internal void Publish(string finalizedPath, CancellationToken cancellationToken)
    {
        var path = GetPath(finalizedPath);
        var stagingPath = $"{path}.{Guid.NewGuid():N}.tmp";
        cancellationToken.ThrowIfCancellationRequested();
        var stream = new FileStream(stagingPath, FileMode.CreateNew, FileAccess.Write, FileShare.None);
        try
        {
            using (stream)
            {
                JsonSerializer.Serialize(stream, this, JsonOptions);
                stream.Flush(flushToDisk: true);
            }

            cancellationToken.ThrowIfCancellationRequested();
            File.Move(stagingPath, path);
        }
        finally
        {
            File.Delete(stagingPath);
        }
    }

    /// <summary>Fails the entire replay batch if any row lies outside the certified identity and range.</summary>
    internal void ValidateReplay(IEnumerable<TradeInfo> trades, string finalizedPath)
    {
        foreach (var trade in trades)
        {
            if (trade.Key.Exchange.Value != Exchange || trade.Key.Symbol.ToString() != Instrument
                || DateOnly.FromDateTime(trade.Timestamp.UtcDateTime) != UtcDate
                || !long.TryParse(trade.Key.TradeId, NumberStyles.None, CultureInfo.InvariantCulture, out var id)
                || id < FirstId || id > LastId || !IsCanonicalId(trade.Key.TradeId, id))
            {
                throw new InvalidOperationException($"Trade '{trade.Key}' conflicts with closed-day evidence for '{finalizedPath}' (certified trade IDs {FirstId}-{LastId}).");
            }
        }
    }
}
