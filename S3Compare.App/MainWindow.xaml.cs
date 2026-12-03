using System.ComponentModel;
using System.Windows;
using S3Compare.App.ViewModels;

namespace S3Compare.App;

public partial class MainWindow : Window
{
    private bool _showSecretA = false;
    private bool _showSecretB = false;
    private bool _closeConfirmed = false;

    public MainWindow()
    {
        InitializeComponent();
        var build = BuildInfo.Current;
        Title += $"  —  v{build.Version} ({build.Commit})";
        VersionText.Text = $"v{build.Version}";
        Closing += OnWindowClosing;
        Loaded += async (s, e) =>
        {
            Activate();
            Focus();
            await Task.Delay(2000);
            Topmost = false;
        };
    }

    /// <summary>About window: version, commit, build time, the changes in this version and the full history (from CHANGELOG.md).</summary>
    private void VersionBadge_Click(object sender, System.Windows.Input.MouseButtonEventArgs e)
    {
        var build = BuildInfo.Current;
        var sb = new System.Text.StringBuilder();
        sb.AppendLine($"S3 Bucket Compare {build.Display}");
        sb.AppendLine();
        var current = Changelog.For(build.Version);
        sb.AppendLine($"Changes in {build.Version}{(current != null && current.Date.Length > 0 ? $" ({current.Date})" : string.Empty)}:");
        sb.AppendLine(current?.Changes ?? "  (no changelog section for this version)");
        sb.AppendLine();
        sb.AppendLine("History:");
        foreach (var entry in Changelog.Entries.Where(c => c.Version != build.Version))
        {
            sb.AppendLine();
            sb.AppendLine($"{entry.Version}{(entry.Date.Length > 0 ? $" - {entry.Date}" : string.Empty)}");
            sb.AppendLine(entry.Changes);
        }

        var text = new System.Windows.Controls.TextBox
        {
            Text = sb.ToString().TrimEnd(),
            IsReadOnly = true,
            TextWrapping = TextWrapping.Wrap,
            VerticalScrollBarVisibility = System.Windows.Controls.ScrollBarVisibility.Auto,
            FontFamily = new System.Windows.Media.FontFamily("Consolas"),
            FontSize = 12,
            Padding = new Thickness(8),
            Background = new System.Windows.Media.SolidColorBrush(System.Windows.Media.Color.FromRgb(0x0F, 0x17, 0x2A)),
            Foreground = new System.Windows.Media.SolidColorBrush(System.Windows.Media.Color.FromRgb(0xE2, 0xE8, 0xF0)),
            BorderThickness = new Thickness(0)
        };
        new Window
        {
            Title = $"About S3 Bucket Compare v{build.Version}",
            Owner = this,
            Width = 760,
            Height = 520,
            WindowStartupLocation = WindowStartupLocation.CenterOwner,
            Background = text.Background,
            Content = text
        }.ShowDialog();
    }

    /// <summary>
    /// A running scan must stop cleanly first so its final checkpoint and live CSV are flushed to disk.
    /// </summary>
    private async void OnWindowClosing(object? sender, CancelEventArgs e)
    {
        if (_closeConfirmed || DataContext is not MainViewModel vm || !vm.IsRunning)
            return;

        e.Cancel = true;
        IsEnabled = false;
        try
        {
            await vm.ShutdownAsync();
        }
        finally
        {
            _closeConfirmed = true;
            Close();
        }
    }

    private void TxtSecretKeyA_PasswordChanged(object sender, RoutedEventArgs e)
    {
        if (DataContext is MainViewModel vm && !_showSecretA)
        {
            vm.SecretKeyA = TxtSecretKeyA.Password;
        }
    }

    private void TxtSecretKeyB_PasswordChanged(object sender, RoutedEventArgs e)
    {
        if (DataContext is MainViewModel vm && !_showSecretB)
        {
            vm.SecretKeyB = TxtSecretKeyB.Password;
        }
    }

    private void BtnToggleSecretA_Click(object sender, RoutedEventArgs e)
    {
        if (DataContext is not MainViewModel vm) return;

        _showSecretA = !_showSecretA;
        if (_showSecretA)
        {
            TxtSecretKeyAVisible.Text = TxtSecretKeyA.Password;
            TxtSecretKeyA.Visibility = Visibility.Collapsed;
            TxtSecretKeyAVisible.Visibility = Visibility.Visible;
            BtnToggleSecretA.Content = "🔒";
        }
        else
        {
            TxtSecretKeyA.Password = TxtSecretKeyAVisible.Text;
            vm.SecretKeyA = TxtSecretKeyAVisible.Text;
            TxtSecretKeyAVisible.Visibility = Visibility.Collapsed;
            TxtSecretKeyA.Visibility = Visibility.Visible;
            BtnToggleSecretA.Content = "👁";
        }
    }

    private void BtnToggleSecretB_Click(object sender, RoutedEventArgs e)
    {
        if (DataContext is not MainViewModel vm) return;

        _showSecretB = !_showSecretB;
        if (_showSecretB)
        {
            TxtSecretKeyBVisible.Text = TxtSecretKeyB.Password;
            TxtSecretKeyB.Visibility = Visibility.Collapsed;
            TxtSecretKeyBVisible.Visibility = Visibility.Visible;
            BtnToggleSecretB.Content = "🔒";
        }
        else
        {
            TxtSecretKeyB.Password = TxtSecretKeyBVisible.Text;
            vm.SecretKeyB = TxtSecretKeyBVisible.Text;
            TxtSecretKeyBVisible.Visibility = Visibility.Collapsed;
            TxtSecretKeyB.Visibility = Visibility.Visible;
            BtnToggleSecretB.Content = "👁";
        }
    }
}