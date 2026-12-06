using System.Text.Json;

using QuantaCandle.Core.Trading;

namespace QuantaCandle.Infra.Storage;

/// <summary>
/// Validates scratch records at recovery time and quarantines only an incomplete, unterminated EOF record.
/// </summary>
internal static class TradeScratchFileRecovery
{
    private static InvalidDataException Corruption(string path, int lineNumber, long offset, Exception error) =>
        new($"Corrupt trade scratch file '{path}' at line {lineNumber}, byte offset {offset}. No data was changed. "
            + "Preserve the file and repair or quarantine the damaged record before restarting; only incomplete, unterminated EOF records can be recovered automatically.", error);

    /// <summary>
    /// Checks JSON prefix validity without treating arbitrary syntax damage as truncation.
    /// </summary>
    private static bool IsIncompleteObject(byte[] payload)
    {
        var result = false;
        try
        {
            var reader = new Utf8JsonReader(payload, isFinalBlock: false, state: default);
            var objectStarted = false;
            var objectEnded = false;
            while (reader.Read())
            {
                objectStarted |= reader.TokenType == JsonTokenType.StartObject && reader.CurrentDepth == 0;
                objectEnded |= reader.TokenType == JsonTokenType.EndObject && reader.CurrentDepth == 0;
            }

            result = objectStarted && !objectEnded;
        }
        catch (JsonException)
        {
        }

        return result;
    }

    private static TradeJsonlFile.ScratchCheckpointMetadata ParseRecord(byte[] payload)
    {
        using var document = JsonDocument.Parse(payload);
        var root = document.RootElement;
        var exchange = new ExchangeId(root.GetProperty("exchange").GetString() ?? string.Empty);
        var instrument = Instrument.Parse(root.GetProperty("instrument").GetString() ?? string.Empty);
        var tradeId = root.GetProperty("tradeId").GetString() ?? string.Empty;
        var timestamp = root.GetProperty("timestamp").GetDateTimeOffset();
        var trade = new TradeInfo(new TradeKey(exchange, instrument, tradeId), timestamp, root.GetProperty("price").GetDecimal(),
            root.GetProperty("quantity").GetDecimal(), root.GetProperty("isBuyerMaker").GetBoolean());
        var result = new TradeJsonlFile.ScratchCheckpointMetadata(DateOnly.FromDateTime(timestamp.UtcDateTime), trade);
        return result;
    }

    /// <summary>
    /// Removes only the initial UTF-8 BOM; all original byte offsets remain unchanged for repair and backup.
    /// </summary>
    private static byte[] Payload(byte[] line, long offset)
    {
        var result = offset == 0 && line.Length >= 3 && line[0] == 0xEF && line[1] == 0xBB && line[2] == 0xBF ? line[3..] : line;
        return result;
    }

    /// <summary>
    /// Durably backs up the complete original bytes under an exclusive lock before changing the scratch suffix.
    /// </summary>
    private static async Task Repair(FileStream stream, string path, long length, bool addDelimiter, Action<string>? reportRecovery, CancellationToken cancellationToken)
    {
        var backupPath = path + ".recovery-" + Guid.NewGuid().ToString("N") + ".bak";
        stream.Position = 0;
        await using (var backup = new FileStream(backupPath, FileMode.CreateNew, FileAccess.Write, FileShare.None))
        {
            await stream.CopyToAsync(backup, cancellationToken).ConfigureAwait(false);
            await backup.FlushAsync(cancellationToken).ConfigureAwait(false);
            backup.Flush(flushToDisk: true);
        }

        cancellationToken.ThrowIfCancellationRequested();
        stream.SetLength(length);
        stream.Position = length;
        if (addDelimiter)
        {
            await stream.WriteAsync("\r\n"u8.ToArray(), cancellationToken).ConfigureAwait(false);
        }

        stream.Flush(flushToDisk: true);
        reportRecovery?.Invoke($"Trade scratch EOF recovery completed: path={path}, backup={backupPath}, retainedBytes={length}, "
            + "original bytes are preserved in the backup. Re-fetch any missing final trade from the exchange; recovery does not reconstruct incomplete records.");
    }

    private static bool WhiteSpace(byte[] payload) => payload.All(value => value is 0x20 or 0x09 or 0x0D);

    /// <summary>
    /// Streams complete lines and their byte offsets, preserving legacy BOM, LF, and CRLF files without rewriting valid records.
    /// </summary>
    public static async Task<TradeJsonlFile.ScratchCheckpointMetadata?> Read(string path, Action<string>? reportRecovery, CancellationToken cancellationToken)
    {
        TradeJsonlFile.ScratchCheckpointMetadata? result = null;
        await using var stream = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
        using var line = new MemoryStream();
        var buffer = new byte[65536];
        var lineNumber = 1;
        long offset = 0;
        long consumed = 0;
        int read;
        while ((read = await stream.ReadAsync(buffer, cancellationToken).ConfigureAwait(false)) > 0)
        {
            var position = 0;
            while (position < read)
            {
                var newline = Array.IndexOf(buffer, (byte)'\n', position, read - position);
                var count = (newline < 0 ? read : newline) - position;
                line.Write(buffer, position, count);
                position += count;
                if (newline >= 0)
                {
                    var payload = Payload(line.ToArray(), offset);
                    if (!WhiteSpace(payload))
                    {
                        try
                        {
                            result = ParseRecord(payload);
                        }
                        catch (Exception exception) when (exception is JsonException or ArgumentException or InvalidOperationException or FormatException or KeyNotFoundException)
                        {
                            throw Corruption(path, lineNumber, offset, exception);
                        }
                    }

                    line.SetLength(0);
                    position++;
                    offset = consumed + position;
                    lineNumber++;
                }
            }

            consumed += read;
        }

        var finalPayload = Payload(line.ToArray(), offset);
        if (!WhiteSpace(finalPayload))
        {
            var length = finalPayload.Length;
            while (length > 0 && finalPayload[length - 1] == 0)
            {
                length--;
            }

            var prefix = finalPayload[..length];
            TradeJsonlFile.ScratchCheckpointMetadata? finalMetadata = null;
            var addDelimiter = false;
            var retainedLength = offset;
            try
            {
                finalMetadata = ParseRecord(prefix);
                addDelimiter = true;
                retainedLength = stream.Length - (finalPayload.Length - length);
            }
            catch (Exception exception) when (exception is JsonException or ArgumentException or InvalidOperationException or FormatException or KeyNotFoundException)
            {
                if (!IsIncompleteObject(prefix))
                {
                    throw Corruption(path, lineNumber, offset, exception);
                }
            }

            await Repair(stream, path, retainedLength, addDelimiter, reportRecovery, cancellationToken).ConfigureAwait(false);
            result = finalMetadata ?? result;
        }

        return result;
    }
}
