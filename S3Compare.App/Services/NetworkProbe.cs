using System.IO;
using System.Net.Http;
using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using S3Compare.App.Models;

namespace S3Compare.App.Services;

/// <summary>
/// Traces the network path from this process to an S3 endpoint, one step at a time: who the process runs as and whether a
/// user is logged on, DNS, the proxy .NET would use, the TCP connect, and the TLS handshake (protocol and the certificate the
/// far end presented). Shown in the Diagnostics panel and the diagnostics log so a scan that works while a user is logged on and fails otherwise can be
/// compared from two screenshots: a different certificate issuer, proxy or DNS answer shows a per-user VPN or inspection agent.
/// Never throws.
/// </summary>
public static class NetworkProbe
{
    /// <summary>The URL the S3 client talks to (same rules as <see cref="S3ClientFactory.CreateClient"/>).</summary>
    public static Uri EndpointUri(S3BucketConfig config)
    {
        string url = (config.EndpointUrl ?? string.Empty).Trim();
        if (url.Length == 0)
        {
            string region = string.IsNullOrWhiteSpace(config.Region) ? "us-east-1" : config.Region.Trim();
            url = $"https://s3.{region}.amazonaws.com";
        }
        else if (!url.StartsWith("http://", StringComparison.OrdinalIgnoreCase) && !url.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
        {
            url = "https://" + url;
        }
        return new Uri(url);
    }

    /// <summary>Who the process runs as and which interactive sessions exist (explorer.exe per session).</summary>
    public static string DescribeSessionContext()
    {
        try
        {
            string account;
            try { account = System.Security.Principal.WindowsIdentity.GetCurrent().Name; }
            catch { account = $"{Environment.UserDomainName}\\{Environment.UserName}"; }

            int ownSession = Process.GetCurrentProcess().SessionId;
            var sessions = new SortedSet<int>();
            foreach (var p in Process.GetProcessesByName("explorer"))
            {
                try { sessions.Add(p.SessionId); } catch { }
                finally { p.Dispose(); }
            }
            string users = sessions.Count == 0
                ? "NO user logged on (no desktop session)"
                : $"{sessions.Count} user desktop session(s) open (session {string.Join(", ", sessions)})";
            return $"Process runs as {account} in session {ownSession}; {users}.";
        }
        catch (Exception ex)
        {
            return $"Session context unavailable: {ex.Message}";
        }
    }

    /// <summary>Runs the probe and returns a multi-line report. Each step has its own timeout; the whole probe takes at most about 20 s.</summary>
    public static async Task<string> ProbeAsync(Uri endpoint, CancellationToken cancellationToken)
    {
        var sb = new StringBuilder();
        string host = endpoint.IdnHost;
        int port = endpoint.Port > 0 ? endpoint.Port : (endpoint.Scheme == "http" ? 80 : 443);
        sb.AppendLine($"Endpoint: {endpoint.Scheme}://{host}:{port}");
        sb.AppendLine(DescribeSessionContext());

        // Proxy that HttpClient (and so the AWS SDK) uses for this URL
        Uri? proxy = null;
        try
        {
            var p = HttpClient.DefaultProxy;
            if (!p.IsBypassed(endpoint))
            {
                var u = p.GetProxy(endpoint);
                if (u != null && !u.Equals(endpoint)) proxy = u;
            }
            sb.AppendLine(proxy == null ? "Proxy: none (direct connection)" : $"Proxy: {proxy.Host}:{proxy.Port}");
        }
        catch (Exception ex)
        {
            sb.AppendLine($"Proxy: could not be determined ({ex.Message})");
        }

        // DNS
        IPAddress[] addresses;
        var sw = Stopwatch.StartNew();
        try
        {
            string lookup = proxy?.Host ?? host;
            addresses = await Dns.GetHostAddressesAsync(lookup, cancellationToken).WaitAsync(TimeSpan.FromSeconds(5), cancellationToken).ConfigureAwait(false);
            sb.AppendLine($"DNS {lookup}: {string.Join(", ", addresses.Take(4).Select(a => a.ToString()))}{(addresses.Length > 4 ? $" (+{addresses.Length - 4})" : string.Empty)} ({sw.ElapsedMilliseconds} ms)");
            if (addresses.Length == 0) { sb.AppendLine("RESULT: FAILED at DNS (no addresses)."); return sb.ToString().TrimEnd(); }
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            sb.AppendLine($"DNS: FAILED after {sw.ElapsedMilliseconds} ms: {Short(ex)}");
            sb.AppendLine("RESULT: FAILED at DNS.");
            return sb.ToString().TrimEnd();
        }

        // TCP
        using var tcp = new TcpClient();
        sw.Restart();
        try
        {
            var target = addresses.FirstOrDefault(a => a.AddressFamily == AddressFamily.InterNetwork) ?? addresses[0];
            int targetPort = proxy?.Port ?? port;
            await tcp.ConnectAsync(target, targetPort, cancellationToken).AsTask().WaitAsync(TimeSpan.FromSeconds(5), cancellationToken).ConfigureAwait(false);
            sb.AppendLine($"TCP connect {target}:{targetPort}: OK ({sw.ElapsedMilliseconds} ms)");
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            sb.AppendLine($"TCP connect: FAILED after {sw.ElapsedMilliseconds} ms: {Short(ex)}");
            sb.AppendLine("RESULT: FAILED at TCP connect (blocked by a firewall, or no route).");
            return sb.ToString().TrimEnd();
        }

        Stream stream = tcp.GetStream();
        if (proxy != null)
        {
            sw.Restart();
            try
            {
                var req = Encoding.ASCII.GetBytes($"CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n\r\n");
                await stream.WriteAsync(req, cancellationToken).ConfigureAwait(false);
                string status = await ReadHttpHeadAsync(stream, cancellationToken).WaitAsync(TimeSpan.FromSeconds(5), cancellationToken).ConfigureAwait(false);
                sb.AppendLine($"Proxy CONNECT: {status} ({sw.ElapsedMilliseconds} ms)");
                if (!status.Contains(" 200")) { sb.AppendLine("RESULT: FAILED at the proxy (it refused the tunnel)."); return sb.ToString().TrimEnd(); }
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                sb.AppendLine($"Proxy CONNECT: FAILED after {sw.ElapsedMilliseconds} ms: {Short(ex)}");
                sb.AppendLine("RESULT: FAILED at the proxy.");
                return sb.ToString().TrimEnd();
            }
        }

        if (endpoint.Scheme != "https")
        {
            sb.AppendLine("RESULT: OK (plain HTTP, no TLS).");
            return sb.ToString().TrimEnd();
        }

        // TLS: accept any certificate so that it can be reported (this connection sends no data and is closed at once).
        X509Certificate2? cert = null;
        SslPolicyErrors policyErrors = SslPolicyErrors.None;
        sw.Restart();
        try
        {
            using var ssl = new SslStream(stream, leaveInnerStreamOpen: false, (_, c, _, errors) =>
            {
                if (c != null) cert = new X509Certificate2(c);
                policyErrors = errors;
                return true;
            });
            await ssl.AuthenticateAsClientAsync(new SslClientAuthenticationOptions { TargetHost = host }, cancellationToken)
                .WaitAsync(TimeSpan.FromSeconds(8), cancellationToken).ConfigureAwait(false);
            sb.AppendLine($"TLS handshake: OK, {ssl.SslProtocol} ({sw.ElapsedMilliseconds} ms)");
            AppendCertificate(sb, cert, policyErrors);
            sb.AppendLine(policyErrors == SslPolicyErrors.None
                ? "RESULT: OK."
                : "RESULT: connected, but the certificate is NOT trusted by this account (an inspection proxy whose CA is installed only for the user?).");
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            sb.AppendLine($"TLS handshake: FAILED after {sw.ElapsedMilliseconds} ms: {Short(ex)}");
            if (cert != null) AppendCertificate(sb, cert, policyErrors);
            sb.AppendLine(ex is IOException or AuthenticationException && ex.ToString().Contains("forcibly closed", StringComparison.OrdinalIgnoreCase)
                ? "RESULT: FAILED at TLS: the connection was reset during the handshake. Something between this machine and the endpoint (firewall, proxy or security agent) refused it; TCP itself worked."
                : "RESULT: FAILED at TLS.");
        }
        finally
        {
            cert?.Dispose();
        }
        return sb.ToString().TrimEnd();
    }

    private static void AppendCertificate(StringBuilder sb, X509Certificate2? cert, SslPolicyErrors errors)
    {
        if (cert == null) { sb.AppendLine("Certificate: none received"); return; }
        sb.AppendLine($"Certificate: {cert.GetNameInfo(X509NameType.SimpleName, false)}; issued by {cert.GetNameInfo(X509NameType.SimpleName, true)} ({cert.Issuer}); valid to {cert.NotAfter.ToUniversalTime():yyyy-MM-dd}; trust: {(errors == SslPolicyErrors.None ? "OK" : errors.ToString())}");
    }

    private static async Task<string> ReadHttpHeadAsync(Stream stream, CancellationToken ct)
    {
        var buf = new byte[1];
        var sb = new StringBuilder();
        while (sb.Length < 8192)
        {
            int n = await stream.ReadAsync(buf, ct).ConfigureAwait(false);
            if (n == 0) break;
            sb.Append((char)buf[0]);
            if (sb.Length >= 4 && sb.ToString(sb.Length - 4, 4) == "\r\n\r\n") break;
        }
        string head = sb.ToString();
        int eol = head.IndexOf("\r\n", StringComparison.Ordinal);
        return eol > 0 ? head[..eol] : (head.Length == 0 ? "(connection closed with no answer)" : head);
    }

    private static string Short(Exception ex)
    {
        var inner = ex;
        while (inner.InnerException != null && inner is not SocketException) inner = inner.InnerException;
        string msg = inner == ex ? ex.Message : $"{ex.Message} -> {inner.Message}";
        return $"{ex.GetType().Name}: {(msg.Length <= 200 ? msg : msg[..197] + "...")}";
    }
}
