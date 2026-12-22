using System.Globalization;
using System.Text;
using S3Compare.App.Models;

namespace S3Compare.App.Services;

/// <summary>
/// The Differences Log's selected rows as tab-separated text with a header line, the same columns as the grid, so they
/// paste straight into Excel or a ticket. Tabs and line breaks inside values become spaces.
/// </summary>
public static class DifferenceClipboardFormatter
{
    public const string Header =
        "#\tType\tObject Key / Path\tBucket A Size\tBucket B Size\tExisting Partner Metadata\tExplanation & Details\tDetected";

    public static string Format(IEnumerable<ObjectDifference> rows)
    {
        var sb = new StringBuilder();
        sb.Append(Header).Append("\r\n");
        foreach (var d in rows)
        {
            sb.Append(string.Join("\t",
                d.Id.ToString(CultureInfo.InvariantCulture), Clean(d.TypeDisplay), Clean(d.Key), d.BucketASizeDisplay, d.BucketBSizeDisplay,
                Clean(d.MetadataSummary), Clean(d.Details), d.DetectedAt.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture))).Append("\r\n");
        }
        return sb.ToString();
    }

    private static string Clean(string? s) => string.IsNullOrEmpty(s) ? string.Empty : s.Replace('\t', ' ').Replace('\r', ' ').Replace('\n', ' ');
}
