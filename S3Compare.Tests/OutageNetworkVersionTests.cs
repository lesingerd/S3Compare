using System.Reflection;
using Amazon.S3;
using Amazon.S3.Model;
using S3Compare.App;
using S3Compare.App.Models;
using S3Compare.App.Services;

namespace S3Compare.Tests;

/// <summary>An S3 client whose first N LIST calls fail with a connection reset.</summary>
public class FlakyS3Proxy : DispatchProxy
{
    public int Requests;
    public int FailFirst = 1;

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        if (targetMethod?.Name != nameof(IAmazonS3.ListObjectsV2Async)) throw new NotSupportedException(targetMethod?.Name);
        int n = Interlocked.Increment(ref Requests);
        if (n <= FailFirst) return Task.FromException<ListObjectsV2Response>(new HttpRequestException("connection reset (simulated)"));
        return Task.FromResult(new ListObjectsV2Response { IsTruncated = false, S3Objects = [new S3Object { Key = "k", Size = 1, ETag = "\"e\"", LastModified = DateTime.UtcNow }] });
    }

    public static (IAmazonS3 Client, FlakyS3Proxy Proxy) Create(int failFirst)
    {
        var client = DispatchProxy.Create<IAmazonS3, FlakyS3Proxy>();
        var proxy = (FlakyS3Proxy)(object)client;
        proxy.FailFirst = failFirst;
        return (client, proxy);
    }
}

public class OutageRetryTests
{
    private static AmazonS3Lister Lister(IAmazonS3 s3, TimeSpan window, List<string> reports, TimeSpan? maxBackoff = null)
        => new(s3, maxAttempts: 3, retryDelay: TimeSpan.FromMilliseconds(5), outageWindow: window,
               report: m => { lock (reports) reports.Add(m); }, maxBackoff: maxBackoff ?? TimeSpan.FromMilliseconds(20));

    [Fact]
    public async Task ConnectionResets_LongerThanTheQuickRetries_AreRiddenOut_WithinTheOutageWindow()
    {
        var (s3, proxy) = FlakyS3Proxy.Create(failFirst: 8);
        var reports = new List<string>();

        var page = await Lister(s3, TimeSpan.FromSeconds(30), reports).ListPageAsync("a", "pre/", null, null, null, 1000);

        Assert.Single(page.Objects);
        Assert.Equal(9, proxy.Requests);
        Assert.Equal(2, reports.Count);
        Assert.Contains("failed 3 times", reports[0]);
        Assert.Contains("connection reset", reports[0]);
        Assert.Contains("retrying for up to 30 s", reports[0]);
        Assert.Contains("recovered on attempt 9", reports[1]);
        Assert.Contains("no data lost", reports[1]);
    }

    [Fact]
    public async Task AnOutageLongerThanTheWindow_FailsWithTheOriginalError_AndSaysItGaveUp()
    {
        var (s3, proxy) = FlakyS3Proxy.Create(failFirst: int.MaxValue);
        var reports = new List<string>();

        await Assert.ThrowsAsync<HttpRequestException>(() => Lister(s3, TimeSpan.FromMilliseconds(300), reports).ListPageAsync("a", null, null, null, null, 10));

        Assert.True(proxy.Requests > 3, "kept trying after the quick attempts");
        Assert.Equal(2, reports.Count);
        Assert.Contains("gave up after", reports[1]);
    }

    [Fact]
    public async Task WithoutAnOutageWindow_OnlyTheQuickAttemptsAreMade()
    {
        var (s3, proxy) = FlakyS3Proxy.Create(failFirst: int.MaxValue);
        var reports = new List<string>();

        await Assert.ThrowsAsync<HttpRequestException>(() => Lister(s3, TimeSpan.Zero, reports).ListPageAsync("a", null, null, null, null, 10));

        Assert.Equal(3, proxy.Requests);
        Assert.Empty(reports);
    }

    [Fact]
    public async Task CancellingDuringTheOutageWait_StopsAtOnce()
    {
        var (s3, _) = FlakyS3Proxy.Create(failFirst: int.MaxValue);
        var lister = Lister(s3, TimeSpan.FromMinutes(5), new List<string>(), maxBackoff: TimeSpan.FromSeconds(30));
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(500));
        var sw = System.Diagnostics.Stopwatch.StartNew();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => lister.ListPageAsync("a", null, null, null, null, 10, cts.Token));

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5), $"stopped after {sw.Elapsed}");
    }

    [Fact]
    public void TransientRetrySeconds_DefaultsTo120_AndIsValidated()
    {
        Assert.Equal(120, new ScanPerformanceOptions().TransientRetrySeconds);
        Assert.Empty(new ScanPerformanceOptions { TransientRetrySeconds = 0 }.Validate());
        Assert.Contains(new ScanPerformanceOptions { TransientRetrySeconds = 3601 }.Validate(), e => e.Contains("TransientRetrySeconds"));
    }
}

public class NetworkProbeTests
{
    [Fact]
    public void EndpointUri_FollowsTheClientFactoryRules()
    {
        Assert.Equal("https://s3.eu-central-1.wasabisys.com/", NetworkProbe.EndpointUri(new S3BucketConfig { EndpointUrl = "s3.eu-central-1.wasabisys.com" }).ToString());
        Assert.Equal("http://minio.local:9000/", NetworkProbe.EndpointUri(new S3BucketConfig { EndpointUrl = " http://minio.local:9000 " }).ToString());
        Assert.Equal("https://s3.us-west-2.amazonaws.com/", NetworkProbe.EndpointUri(new S3BucketConfig { EndpointUrl = "", Region = "us-west-2" }).ToString());
    }

    [Fact]
    public async Task Probe_OfAnUnresolvableHost_StopsAtDns_WithoutThrowing()
    {
        var report = await NetworkProbe.ProbeAsync(new Uri("https://no-such-host.invalid"), CancellationToken.None);
        Assert.Contains("RESULT: FAILED at DNS", report);
    }

    [Fact]
    public async Task Probe_OfAClosedPort_StopsAtTcp_WithoutThrowing()
    {
        var report = await NetworkProbe.ProbeAsync(new Uri("https://127.0.0.1:1"), CancellationToken.None);
        Assert.Contains("RESULT: FAILED at TCP connect", report);
    }

    [Fact]
    public void ConnectionFailures_AreRecognised_ThroughInnerExceptions()
    {
        Assert.True(BucketComparisonEngine.IsConnectionFailure(new Amazon.Runtime.AmazonServiceException("x", new IOException("forcibly closed"))));
        Assert.False(BucketComparisonEngine.IsConnectionFailure(new InvalidOperationException("bad data")));
    }

    [Fact]
    public void DiagnosticsPanel_ShowsTheNetworkCheck()
    {
        var text = DiagnosticsFormatter.Format(new ComparisonStatistics { NetworkCheck = "at scan start (10:00:00):\n  Bucket A:\n    RESULT: OK." });
        Assert.Contains("Network check    : at scan start", text);
        Assert.Contains("RESULT: OK.", text);
    }
}

public class BuildInfoTests
{
    [Fact]
    public void Version_IsStampedWithTheCommitAndBuildTime()
    {
        var b = BuildInfo.For(typeof(BuildInfo).Assembly);
        Assert.Matches(@"^1\.\d+\.\d+$", b.Version);
        Assert.NotEqual("unknown", b.Commit);
        Assert.NotEqual("unknown", b.BuildTimeUtc);
    }

    [Fact]
    public void Changelog_IsEmbedded_AndHasASectionForTheCurrentVersion()
    {
        var b = BuildInfo.For(typeof(BuildInfo).Assembly);
        Assert.True(Changelog.Entries.Count >= 5);
        Assert.Equal(b.Version, Changelog.Entries[0].Version); // newest section first, and it is the version being built (bump both together)
        Assert.False(string.IsNullOrWhiteSpace(Changelog.For(b.Version)!.Changes));
    }

    [Fact]
    public void Changelog_Parse_SplitsSections()
    {
        var e = Changelog.Parse("# Changelog\nintro\n\n## 1.2.0 - 2026-01-02\n- b\n- c\n\n## 1.1.0 - 2026-01-01\n- a\n");
        Assert.Equal(2, e.Count);
        Assert.Equal("1.2.0", e[0].Version);
        Assert.Equal("2026-01-02", e[0].Date);
        Assert.Equal("- b\n- c", e[0].Changes);
        Assert.Equal("- a", e[1].Changes);
    }
}
