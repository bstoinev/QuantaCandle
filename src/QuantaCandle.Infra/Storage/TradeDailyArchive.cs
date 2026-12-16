using System.Collections;
using System.ComponentModel;
using System.Globalization;
using System.IO.Compression;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;

using LogMachina;

using Microsoft.Win32.SafeHandles;

using QuantaCandle.Core.Trading;

namespace QuantaCandle.Infra.Storage;

/// <summary>Archives one older certified raw day on the recorder's background rollover worker.</summary>
public sealed class TradeDailyArchive(ILogMachina<TradeDailyArchive> log)
{
    internal async Task Run(string finalizedPath, ExchangeId exchange, Instrument instrument, CancellationToken cancellationToken)
    {
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            var directory = new FileInfo(finalizedPath).Directory!;
            CheckDirectories(directory);

            (string Path, TradeClosedDayEvidence Evidence)? newest = null;
            (string Path, TradeClosedDayEvidence Evidence)? previous = null;
            foreach (var path in Directory.EnumerateFiles(directory.FullName, "*.jsonl"))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (Path.GetExtension(path) != ".jsonl"
                    || !DateOnly.TryParseExact(Path.GetFileNameWithoutExtension(path), "yyyy-MM-dd", CultureInfo.InvariantCulture,
                        DateTimeStyles.None, out var day))
                {
                    continue;
                }

                var evidence = TradeClosedDayEvidence.Read(path, exchange, instrument, day);
                if (evidence is null)
                {
                    continue;
                }

                CheckRegularFile(path);
                var prefix = Path.Combine(directory.FullName, Path.GetFileNameWithoutExtension(path));
                if (Path.Exists(prefix + ".partial.jsonl") || Path.Exists(prefix + ".pending.jsonl"))
                {
                    throw new InvalidDataException($"Certified day conflicts with partial or pending data for '{path}'.");
                }

                if (newest is null || day > newest.Value.Evidence.UtcDate)
                {
                    previous = newest;
                    newest = (path, evidence);
                }
                else if (previous is null || day > previous.Value.Evidence.UtcDate)
                {
                    previous = (path, evidence);
                }
            }

            if (previous is { } candidate)
            {
                await Archive(candidate.Path, candidate.Evidence, cancellationToken).ConfigureAwait(false);
                log.Info($"Archived certified trade day '{candidate.Path}' to '{candidate.Path}.zip'.");
            }
            else
            {
                log.Info($"Retained the newest certified raw day after finalizing '{finalizedPath}'.");
            }
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or InvalidDataException
            or InvalidOperationException or Win32Exception or DecoderFallbackException)
        {
            log.Warn($"Trade archive failed after finalizing '{finalizedPath}'. The archive source was retained.");
            log.Error(exception);
        }
    }

    private static async Task Archive(string path, TradeClosedDayEvidence evidence, CancellationToken cancellationToken)
    {
        await using var source = WindowsSource.Open(path);
        await ValidateRows(source, path, evidence, cancellationToken).ConfigureAwait(false);
        var hash = await SHA256.HashDataAsync(source, cancellationToken).ConfigureAwait(false);
        source.Position = 0;

        var name = Path.GetFileName(path);
        var published = path + ".zip";
        if (!Path.Exists(published))
        {
            await StageAndPublish(source, published, name, hash, cancellationToken).ConfigureAwait(false);
        }

        CheckRegularFile(published);
        await using var archive = new FileStream(published, FileMode.Open, FileAccess.Read, FileShare.Read);
        await VerifyZip(archive, name, source.Length, hash, cancellationToken).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
        WindowsSource.DeleteOnClose(source);
        await source.DisposeAsync().ConfigureAwait(false);
    }

    private static void CheckDirectories(DirectoryInfo directory)
    {
        for (DirectoryInfo? current = directory; current is not null; current = current.Parent)
        {
            var attributes = File.GetAttributes(current.FullName);
            if ((attributes & (FileAttributes.Directory | FileAttributes.ReparsePoint)) != FileAttributes.Directory)
            {
                throw new IOException($"Expected a directory without links at '{current.FullName}'.");
            }
        }
    }

    private static void CheckRegularFile(string path)
    {
        if ((File.GetAttributes(path) & (FileAttributes.Directory | FileAttributes.ReparsePoint)) != 0)
        {
            throw new IOException($"Expected a regular file at '{path}'.");
        }
    }

    private static async Task StageAndPublish(FileStream source, string published, string name, byte[] hash, CancellationToken cancellationToken)
    {
        var stagingPath = $"{published}.{Guid.NewGuid():N}.tmp";
        var staging = new FileStream(stagingPath, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None, 65536, FileOptions.Asynchronous);
        try
        {
            await using (staging.ConfigureAwait(false))
            {
                using (var zip = new ZipArchive(staging, ZipArchiveMode.Create, leaveOpen: true))
                {
                    await using var entry = zip.CreateEntry(name, CompressionLevel.Optimal).Open();
                    await source.CopyToAsync(entry, cancellationToken).ConfigureAwait(false);
                }

                staging.Flush(flushToDisk: true);
                staging.Position = 0;
                await VerifyZip(staging, name, source.Length, hash, cancellationToken).ConfigureAwait(false);
            }

            cancellationToken.ThrowIfCancellationRequested();
            File.Move(stagingPath, published);
        }
        finally
        {
            File.Delete(stagingPath);
        }
    }

    private static async Task ValidateRows(FileStream source, string path, TradeClosedDayEvidence evidence, CancellationToken cancellationToken)
    {
        // A bit per certified ID detects duplicates even when the JSONL is out of ID order.
        // Cap the bitmap at 32 MiB and retain larger inputs as raw.
        const int maxTradeCount = 32 * 1024 * 1024 * 8;
        if (evidence.Count > maxTradeCount || evidence.Count > source.Length)
        {
            throw new InvalidDataException($"Unsupported certified trade count for '{path}'.");
        }

        var seen = new BitArray((int)evidence.Count);
        var count = 0;
        var lineNumber = 0;
        using var reader = new StreamReader(source, new UTF8Encoding(false, true), leaveOpen: true);
        while (await reader.ReadLineAsync(cancellationToken).ConfigureAwait(false) is { } line)
        {
            lineNumber++;
            if (string.IsNullOrWhiteSpace(line))
            {
                continue;
            }

            var trade = LocalTradeJsonLineParser.ParseTrade(line, path, lineNumber);
            if (!string.Equals(trade.Key.Exchange.Value, evidence.Exchange, StringComparison.OrdinalIgnoreCase)
                || trade.Key.Symbol.ToString() != evidence.Instrument || DateOnly.FromDateTime(trade.Timestamp.UtcDateTime) != evidence.UtcDate
                || !long.TryParse(trade.Key.TradeId, NumberStyles.None, CultureInfo.InvariantCulture, out var id)
                || id < evidence.FirstId || id > evidence.LastId || !TradeClosedDayEvidence.IsCanonicalId(trade.Key.TradeId, id)
                || seen[(int)(id - evidence.FirstId)])
            {
                throw new InvalidDataException($"Trade at '{path}' line {lineNumber} conflicts with closed-day evidence.");
            }

            seen[(int)(id - evidence.FirstId)] = true;
            count++;
        }

        if (count != evidence.Count)
        {
            throw new InvalidDataException($"Trade count in '{path}' conflicts with closed-day evidence.");
        }

        source.Position = 0;
    }

    private static async Task VerifyZip(Stream stream, string name, long length, byte[] hash, CancellationToken cancellationToken)
    {
        using var zip = new ZipArchive(stream, ZipArchiveMode.Read, leaveOpen: true);
        if (zip.Entries.Count != 1 || zip.Entries[0].FullName != name || zip.Entries[0].Length != length)
        {
            throw new InvalidDataException($"ZIP must contain exactly one root entry named '{name}' with the source length.");
        }

        await using var entry = zip.Entries[0].Open();
        var actual = await SHA256.HashDataAsync(entry, cancellationToken).ConfigureAwait(false);
        if (!actual.AsSpan().SequenceEqual(hash))
        {
            throw new InvalidDataException($"ZIP entry '{name}' differs from the certified source.");
        }
    }

    /// <summary>Deletes by the same handle used to verify the source, without a pathname replacement race.</summary>
    private static class WindowsSource
    {
        [StructLayout(LayoutKind.Sequential)]
        private struct StandardInfo
        {
            public long AllocationSize;
            public long EndOfFile;
            public uint NumberOfLinks;
            public byte DeletePending;
            public byte Directory;
        }

        [DllImport("kernel32.dll", EntryPoint = "CreateFileW", CharSet = CharSet.Unicode, ExactSpelling = true, SetLastError = true)]
        private static extern SafeFileHandle CreateFile(string path, uint access, FileShare share, nint security, FileMode mode, uint flags, nint template);

        [DllImport("kernel32.dll", EntryPoint = "GetFileInformationByHandleEx", SetLastError = true)]
        private static extern bool GetAttributes(SafeFileHandle file, int infoClass, out long info, uint size);

        [DllImport("kernel32.dll", EntryPoint = "GetFileInformationByHandleEx", SetLastError = true)]
        private static extern bool GetStandardInfo(SafeFileHandle file, int infoClass, out StandardInfo info, int size);

        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern bool SetFileInformationByHandle(SafeFileHandle file, int infoClass, ref byte info, uint size);

        internal static FileStream Open(string path)
        {
            const uint readAndDelete = 0x80010000;
            const uint openReparsePoint = 0x00200000;
            const int fileAttributeTagInfo = 9;
            const int fileStandardInfo = 1;

            var handle = CreateFile(path, readAndDelete, FileShare.Read, 0, FileMode.Open, openReparsePoint, 0);
            try
            {
                if (handle.IsInvalid || !GetAttributes(handle, fileAttributeTagInfo, out var attributes, sizeof(long))
                    || !GetStandardInfo(handle, fileStandardInfo, out var info, Marshal.SizeOf<StandardInfo>()))
                {
                    throw new Win32Exception(Marshal.GetLastWin32Error());
                }
                if (((FileAttributes)attributes & (FileAttributes.ReparsePoint | FileAttributes.Directory)) != 0 || info.NumberOfLinks != 1)
                {
                    throw new IOException($"Archive source '{path}' must be a regular file without links.");
                }

                return new FileStream(handle, FileAccess.Read);
            }
            catch
            {
                handle.Dispose();
                throw;
            }
        }

        internal static void DeleteOnClose(FileStream source)
        {
            const int fileDispositionInfo = 4;
            byte delete = 1;
            if (!SetFileInformationByHandle(source.SafeFileHandle, fileDispositionInfo, ref delete, sizeof(byte)))
            {
                throw new Win32Exception(Marshal.GetLastWin32Error());
            }
        }
    }
}
