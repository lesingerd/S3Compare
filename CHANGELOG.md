# Changelog

Version scheme: `1.<pull request number>.<patch>`. Each section is shown in the About window (click the version badge in
the header). Add a section (and bump `<Version>` in `Directory.Build.props`) with every pull request.

## 1.6.0 - 2026-12-22
- Differences Log: rows can be multi-selected (Ctrl+click, Shift+click, Ctrl+A). New "Copy Selected" button (and Ctrl+C
  in the grid) copies the selected rows with a header line as tab-separated text, in grid order, so they paste into
  Excel. Export Report is unchanged and still exports everything regardless of selection.

## 1.5.0 - 2026-12-03
- Outage retry: a LIST request that still fails after its 3 quick tries with a connection reset, timeout, throttling or
  5xx is retried (back-off up to 30 s) for up to "Outage retry (s)" (new Performance setting, default 120, 0 = off)
  before the scan fails. While it waits, the issue list shows it as DEGRADED ("the scan is paused on this request").
- Network check: at scan start, and again after a scan fails with a connection error, each endpoint is checked step by
  step (account and logon sessions, proxy, DNS, TCP connect, TLS handshake and the certificate presented). The result is
  shown in the Diagnostics panel under "Network check" and written to the diagnostics log; a failed step is a DEGRADED
  issue.
- Versioning: the version, git commit and build time are shown in the title bar and in a version badge in the header;
  clicking the badge opens the About window with the changes in this version and the full history.

## 1.4.0 - 2026-11-23
- Balance uneven scans: the planner descends into big folders, and idle workers split running key ranges (work
  stealing).

## 1.3.0 - 2026-11-23
- Errors are classified by outcome (recovered, skipped, degraded, recorded, failed) in the status bar, the diagnostics
  panel and the log.

## 1.2.0 - 2026-11-23
- Planning visibility: phase chip, planner progress, diagnostics panel, planning time limit, Stop watchdog.

## 1.1.0 - 2026-11-20
- Parallel scan: the keyspace is split into ranges compared at the same time, with prefetching and request throttling.
