using S3Compare.App.Models;
using S3Compare.App.Services;
using Xunit;

namespace S3Compare.Tests;

public class DifferenceClipboardTests
{
    [Fact]
    public void Format_HasAHeader_AndOneTabSeparatedLinePerRow_InOrder()
    {
        var rows = new[]
        {
            new ObjectDifference { Id = 1, Key = "vm/a.bin", Type = DifferenceType.MissingInBucketB, BucketASize = 2048, Details = "only in A", DetectedAt = new DateTime(2026, 12, 22, 9, 15, 0) },
            new ObjectDifference { Id = 2, Key = "vm/b\tc.bin", Type = DifferenceType.SizeMismatch, BucketASize = 1, BucketBSize = 2, Details = "line1\nline2" },
        };

        var lines = DifferenceClipboardFormatter.Format(rows).Split("\r\n", StringSplitOptions.RemoveEmptyEntries);

        Assert.Equal(3, lines.Length);
        Assert.Equal(DifferenceClipboardFormatter.Header, lines[0]);
        int columns = lines[0].Split('\t').Length;
        Assert.All(lines, l => Assert.Equal(columns, l.Split('\t').Length));
        Assert.StartsWith("1\tMissing in Bucket B\tvm/a.bin\t", lines[1]);
        Assert.EndsWith("2026-12-22 09:15:00", lines[1]);
        Assert.StartsWith("2\t", lines[2]);
        Assert.Contains("vm/b c.bin", lines[2]);
        Assert.Contains("line1 line2", lines[2]);
    }
}
