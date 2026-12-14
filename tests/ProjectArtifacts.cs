using System.Collections.Concurrent;
using System.Diagnostics;

namespace QuantaCandle.Testing;

/// <summary>Owns the temporary artifact directories created by this test host or offline replay.</summary>
internal static class ProjectArtifacts
{
    private const string RunVariable = "QUANTACANDLE_ARTIFACT_RUN";
    private const string RootVariable = "QUANTACANDLE_ARTIFACT_ROOT";
    private const string KeepVariable = "QUANTACANDLE_KEEP_ARTIFACTS";
    private const string Marker = ".quanta-artifact-owner";

    private static readonly ConcurrentDictionary<string, (string Parent, string Owner)> Owned = new();
    private static readonly Lazy<string> Run = new(FindOrCreateRun);

    static ProjectArtifacts() => AppDomain.CurrentDomain.ProcessExit += (_, _) =>
    {
        foreach (var path in Owned.Keys.OrderByDescending(path => path.Length))
        {
            try { DeleteDirectory(path); }
            catch (IOException ex)
            {
                Console.Error.WriteLine(ex.Message);
                if (Environment.ExitCode == 0) Environment.ExitCode = 1;
            }
        }
    };

    internal static string RunDirectory => Run.Value;

    internal static DirectoryInfo CreateDirectory(string prefix) => CreateOwned(RunDirectory, prefix);

    internal static void CompleteRun()
    {
        if (Run.IsValueCreated && Owned.ContainsKey(RunDirectory)) DeleteDirectory(RunDirectory);
    }

    internal static void ConfigureChild(ProcessStartInfo process)
    {
        var temp = CreateDirectory("child-temp-").FullName;
        process.Environment[RunVariable] = RunDirectory;
        foreach (var name in new[] { "TEMP", "TMP", "TMPDIR" }) process.Environment[name] = temp;
    }

    internal static void DeleteDirectory(string path)
    {
        var full = Path.GetFullPath(path);
        if (!Owned.TryGetValue(full, out var owned))
            throw new IOException($"Refusing to clean unowned QuantaCandle artifact directory '{full}'.");
        if (Environment.GetEnvironmentVariable(KeepVariable) == "1") return;

        try
        {
            if (!string.Equals(Path.GetDirectoryName(full), owned.Parent, StringComparison.Ordinal))
                throw new IOException("The artifact is outside its owning directory.");

            CheckAncestors(full);
            var marker = Path.Combine(full, Marker);
            CheckNoLink(marker);
            if (File.ReadAllText(marker) != owned.Owner) throw new IOException("The ownership marker does not match.");

            var directories = new Stack<string>();
            directories.Push(full);
            while (directories.TryPop(out var directory))
            {
                CheckNoLink(directory);
                foreach (var entry in Directory.EnumerateFileSystemEntries(directory))
                    if ((CheckNoLink(entry) & FileAttributes.Directory) != 0) directories.Push(entry);
            }

            Directory.Delete(full, recursive: true);
            Owned.TryRemove(full, out _);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            throw new IOException($"Cannot clean QuantaCandle artifact directory '{full}': {ex.Message}", ex);
        }
    }

    private static DirectoryInfo CreateOwned(string parent, string prefix)
    {
        parent = Path.TrimEndingDirectorySeparator(Path.GetFullPath(parent));
        CheckAncestors(parent, allowMissing: true);
        Directory.CreateDirectory(parent);
        CheckAncestors(parent);

        var owner = Guid.NewGuid().ToString("N");
        var full = Path.Combine(parent, prefix + owner[..12]);
        if (!string.Equals(Path.GetDirectoryName(full), parent, StringComparison.Ordinal))
            throw new IOException($"Invalid QuantaCandle artifact directory '{full}'.");
        if (File.Exists(full) || Directory.Exists(full))
            throw new IOException($"QuantaCandle artifact directory already exists '{full}'.");

        var directory = Directory.CreateDirectory(full);
        CheckNoLink(full);
        using (var stream = new FileStream(Path.Combine(full, Marker), FileMode.CreateNew))
        using (var writer = new StreamWriter(stream))
            writer.Write(owner);
        Owned.TryAdd(full, (parent, owner));
        return directory;
    }

    private static void CheckAncestors(string path, bool allowMissing = false)
    {
        for (DirectoryInfo? directory = new(path); directory != null; directory = directory.Parent)
        {
            try { CheckNoLink(directory.FullName); }
            catch (IOException ex) when (allowMissing && ex is FileNotFoundException or DirectoryNotFoundException) { }
        }
    }

    private static FileAttributes CheckNoLink(string path)
    {
        var attributes = File.GetAttributes(path);
        if ((attributes & FileAttributes.ReparsePoint) != 0)
            throw new IOException($"Refusing to traverse a link or reparse point '{path}'.");
        return attributes;
    }

    private static string FindOrCreateRun()
    {
        var inherited = Environment.GetEnvironmentVariable(RunVariable);
        if (!string.IsNullOrWhiteSpace(inherited))
        {
            if (!Path.IsPathFullyQualified(inherited) || !Directory.Exists(inherited))
                throw new InvalidOperationException($"Invalid inherited QuantaCandle artifact run '{inherited}'.");
            CheckAncestors(inherited);
            return inherited;
        }

        var checkout = FindCheckout(AppContext.BaseDirectory) ?? FindCheckout(Environment.CurrentDirectory);
        var configured = Environment.GetEnvironmentVariable(RootVariable);
        if (checkout == null && string.IsNullOrWhiteSpace(configured))
            throw new InvalidOperationException($"Cannot locate the QuantaCandle checkout. Set {RootVariable} to an artifact directory.");

        var root = string.IsNullOrWhiteSpace(configured)
            ? Path.Combine(checkout!, "test-artifacts")
            : Path.GetFullPath(configured, checkout ?? Environment.CurrentDirectory);
        var name = typeof(ProjectArtifacts).Assembly.GetName().Name!;
        return CreateOwned(root, $"{name}-{DateTime.UtcNow:yyyyMMddTHHmmssfff}-").FullName;
    }

    private static string? FindCheckout(string start)
    {
        for (DirectoryInfo? directory = new(start); directory != null; directory = directory.Parent)
            if (File.Exists(Path.Combine(directory.FullName, "src", "QuantaCandle.slnx"))) return directory.FullName;
        return null;
    }
}
