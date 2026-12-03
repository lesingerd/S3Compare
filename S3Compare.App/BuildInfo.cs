using System.IO;
using System.Reflection;
using System.Text.RegularExpressions;

namespace S3Compare.App;

/// <summary>Version, git commit and build time of an assembly (set by Directory.Build.props).</summary>
public sealed record BuildInfo(string Version, string Commit, string BuildTimeUtc)
{
    /// <summary>The running program.</summary>
    public static BuildInfo Current { get; } = For(Assembly.GetEntryAssembly() ?? typeof(BuildInfo).Assembly);

    public static BuildInfo For(Assembly assembly)
    {
        string info = assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
            ?? assembly.GetName().Version?.ToString(3) ?? "0.0.0";
        int plus = info.IndexOf('+');
        string version = plus >= 0 ? info[..plus] : info;
        string commit = plus >= 0 ? info[(plus + 1)..] : "unknown";
        string built = assembly.GetCustomAttributes<AssemblyMetadataAttribute>().FirstOrDefault(a => a.Key == "BuildTimeUtc")?.Value ?? "unknown";
        return new BuildInfo(version, commit, built);
    }

    /// <summary>"1.5.0 (commit abc1234, built 2026-12-02 21:05 UTC)".</summary>
    public string Display => $"{Version} (commit {Commit}, built {BuildTimeUtc} UTC)";
}

/// <summary>One version's section of CHANGELOG.md.</summary>
public sealed record ChangelogEntry(string Version, string Date, string Changes);

/// <summary>CHANGELOG.md, embedded in this assembly, so the tool carries the history it was built with.</summary>
public static class Changelog
{
    private static readonly Lazy<IReadOnlyList<ChangelogEntry>> _entries = new(Load);

    /// <summary>Newest first.</summary>
    public static IReadOnlyList<ChangelogEntry> Entries => _entries.Value;

    public static ChangelogEntry? For(string version) => Entries.FirstOrDefault(e => e.Version == version);

    private static IReadOnlyList<ChangelogEntry> Load()
    {
        using var stream = typeof(Changelog).Assembly.GetManifestResourceStream("S3Compare.CHANGELOG.md");
        if (stream == null) return Array.Empty<ChangelogEntry>();
        using var reader = new StreamReader(stream);
        return Parse(reader.ReadToEnd());
    }

    /// <summary>Sections start with "## 1.5.0 - 2026-12-02"; everything up to the next "## " is that version's changes.</summary>
    public static IReadOnlyList<ChangelogEntry> Parse(string markdown)
    {
        var list = new List<ChangelogEntry>();
        var header = new Regex(@"^##\s+(?<v>\d+\.\d+\.\d+)\s*(?:[-–—]\s*(?<d>.+))?$");
        string? version = null, date = null;
        var body = new List<string>();
        void Flush()
        {
            if (version != null) list.Add(new ChangelogEntry(version, date ?? string.Empty, string.Join("\n", body).Trim()));
            body.Clear();
        }
        foreach (var raw in markdown.Replace("\r\n", "\n").Split('\n'))
        {
            var m = header.Match(raw.TrimEnd());
            if (m.Success) { Flush(); version = m.Groups["v"].Value; date = m.Groups["d"].Value.Trim(); continue; }
            if (raw.StartsWith("## ", StringComparison.Ordinal)) { Flush(); version = null; continue; }
            if (version != null) body.Add(raw.TrimEnd());
        }
        Flush();
        return list;
    }
}
