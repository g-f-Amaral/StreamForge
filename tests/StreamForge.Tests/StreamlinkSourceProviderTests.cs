using System.Diagnostics;
using System.Text.Json;
using StreamForge.Core;
using StreamForge.Core.Monitoring;
using Xunit;

namespace StreamForge.Tests;

[Collection("FFmpeg processes")]
public sealed class StreamlinkSourceProviderTests
{
    [Fact]
    public async Task ExtractsQualitiesAndOnlyResolvesAnAdvancingHlsManifest()
    {
        using var tool = new ToolFixture();
        await using var media = await HlsTestSource.StartAsync(generateMedia: false);
        var url = new Uri(media.Url("live.m3u8"));
        tool.WriteStreams("hls", url.AbsoluteUri);
        media.SetResponse("live.m3u8", HlsSourceProviderTests.Media(1));
        StreamlinkSourceProvider provider = tool.CreateProvider();

        Assert.Equal(new Version(8, 6, 3), await provider.GetVersionAsync());
        SourceObservation first = await provider.CheckAsync(url, null, default);
        Assert.Equal(SourceStatus.Unknown, first.Status);
        Assert.Null(first.RecordingUrl);
        Assert.Equal("720p60", Assert.Single(first.Qualities).Label);
        Assert.Equal(720, Assert.Single(first.Qualities).Height);

        media.SetResponse("live.m3u8", HlsSourceProviderTests.Media(2));
        SourceObservation live = await provider.CheckAsync(url, first, default);

        Assert.Equal(SourceStatus.Online, live.Status);
        Assert.Equal(url, live.RecordingUrl);
    }

    [Fact]
    public async Task ReportsRestrictionsWithoutExposingTheToolOutput()
    {
        using var tool = new ToolFixture();
        var channel = new Uri("https://www.twitch.tv/example");
        tool.WriteStreams("twitch", "https://example.invalid/media.m3u8?token=private", new { Cookie = "private" });
        StreamlinkSourceProvider provider = tool.CreateProvider();

        SourceObservation headers = await provider.CheckAsync(channel, null, default);
        Assert.Equal(SourceStatus.Restricted, headers.Status);
        Assert.Null(headers.RecordingUrl);

        tool.WriteError("403 Client Error for URL: https://example.invalid/media?token=private");
        SourceObservation denied = await provider.CheckAsync(channel, null, default);
        Assert.Equal(SourceStatus.Restricted, denied.Status);
        Assert.Null(denied.RecordingUrl);
        Assert.DoesNotContain("private", denied.Detail ?? string.Empty);
        Assert.Null(denied.BroadcastId);
    }

    [Fact]
    public async Task KeepsTheTwitchVariantSelectedByStreamlinkInsteadOfReopeningItsMaster()
    {
        using var tool = new ToolFixture();
        const string variant = "https://media.example.invalid/selected.m3u8";
        tool.WriteStreams("twitch", variant, master: "https://media.example.invalid/unfiltered.m3u8");
        int checks = 0;
        using var client = new HttpClient(new ManifestHandler(uri =>
        {
            Assert.Equal(variant, uri.AbsoluteUri);
            return HlsSourceProviderTests.Media(++checks);
        }));
        StreamlinkSourceProvider provider = tool.CreateProvider(hls: new HlsSourceProvider(client));
        var channel = new Uri("https://www.twitch.tv/example");

        SourceObservation first = await provider.CheckAsync(channel, null, default);
        SourceObservation live = await provider.CheckAsync(channel, first, default);

        Assert.Equal(SourceStatus.Online, live.Status);
        Assert.Equal(new Uri(variant), live.RecordingUrl);
        Assert.Equal(2, checks);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CancellationOrTimeoutStopsTheOptionalToolProcess(bool cancel)
    {
        using var tool = new ToolFixture();
        tool.WaitDuringLookup();
        StreamlinkSourceProvider provider = tool.CreateProvider(cancel ? TimeSpan.FromSeconds(30) : TimeSpan.FromSeconds(6));
        Assert.Equal(new Version(8, 6, 3), await provider.GetVersionAsync());
        using var cancellation = new CancellationTokenSource();
        Task<SourceObservation> check = provider.CheckAsync(new Uri("https://www.twitch.tv/example"), null, cancellation.Token);
        await HlsSourceProviderTests.WaitUntilAsync(() => tool.LookupPid is not null);
        using Process child = Process.GetProcessById(tool.LookupPid!.Value);
        try
        {
            if (cancel)
            {
                await cancellation.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => check.WaitAsync(TimeSpan.FromSeconds(15)));
            }
            else
            {
                SourceObservation result = await check.WaitAsync(TimeSpan.FromSeconds(15));
                Assert.Equal(SourceStatus.Unknown, result.Status);
                Assert.Contains("prazo", result.Detail);
            }

            Assert.True(child.HasExited);
        }
        finally
        {
            if (!child.HasExited)
            {
                child.Kill(entireProcessTree: true);
                await child.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
            }
        }
    }

    [StreamlinkIntegrationFact]
    public async Task VerifiedStreamlinkResolvesAnAuthorizedLocalLiveSourceForFFmpeg()
    {
        await using var source = await HlsTestSource.StartAsync();
        var provider = new StreamlinkSourceProvider(Environment.GetEnvironmentVariable("STREAMFORGE_TEST_STREAMLINK_PATH"));
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        Assert.Equal(new Version(8, 6, 3), await provider.GetVersionAsync(deadline.Token));
        var url = new Uri(source.Url("live.m3u8"));
        SourceObservation observation = await provider.CheckAsync(url, null, deadline.Token);
        while (observation.RecordingUrl is null && observation.Status == SourceStatus.Unknown)
        {
            await Task.Delay(500, deadline.Token);
            observation = await provider.CheckAsync(url, observation, deadline.Token);
        }

        Assert.Equal(SourceStatus.Online, observation.Status);
        Uri media = Assert.IsType<Uri>(observation.RecordingUrl);
        await using var manager = new RecordingManager();
        Recording recording = manager.StartRecording(media.AbsoluteUri, source.Destination("streamlink.mkv"));
        await HlsSourceProviderTests.WaitUntilAsync(() => recording.Completion.IsCompleted
            || recording.GetSnapshot().MediaDuration > TimeSpan.Zero);
        RecordingSnapshot result = await recording.StopAsync().WaitAsync(deadline.Token);

        Assert.Equal(RecordingStatus.Stopped, result.Status);
        await FFmpegRecorderIntegrationTests.AssertPlayableAsync(recording.OutputPath);

        await source.GenerateLowVariantAsync();
        source.SetResponse("multi.m3u8", RecordingSettingsTests.Master);
        var master = new Uri(source.Url("multi.m3u8"));
        var quality = new QualityPreference { Mode = QualityMode.MaximumHeight, Height = 200 };
        SourceObservation selected = await provider.CheckAsync(master, null, quality, deadline.Token);
        while (selected is { Status: SourceStatus.Unknown, Manifest: not null })
        {
            await Task.Delay(500, deadline.Token);
            selected = await provider.CheckAsync(master, selected, quality, deadline.Token);
        }

        Assert.Equal(SourceStatus.Online, selected.Status);
        Assert.Equal("/low-live.m3u8", selected.RecordingUrl?.AbsolutePath);
        Assert.Equal(180, selected.SelectedQuality?.Height);
        Assert.True((await provider.CheckAsync(master, selected,
            quality with { Height = 179, Fallback = UnavailableQuality.Best }, deadline.Token)).QualityUnavailable);
    }

    private sealed class ToolFixture : IDisposable
    {
        private readonly DirectoryInfo directory = Directory.CreateTempSubdirectory("streamforge-tool-");

        public int? LookupPid => File.Exists(PathInFixture("pid")) && int.TryParse(File.ReadAllText(PathInFixture("pid")), out int pid)
            ? pid : null;

        public StreamlinkSourceProvider CreateProvider(TimeSpan? timeout = null, HlsSourceProvider? hls = null)
        {
            if (OperatingSystem.IsWindows())
            {
                string script = PathInFixture("tool.ps1");
                File.WriteAllText(script, """
                    $root = $args[0]
                    foreach ($flag in @('--no-config','--no-plugin-cache','--no-plugin-sideloading','--webbrowser=no')) {
                        if ($args -notcontains $flag) { exit 2 }
                    }
                    if ($args -contains '--version') { Write-Output 'streamlink 8.6.3'; exit 0 }
                    if (Test-Path (Join-Path $root 'wait')) {
                        [IO.File]::WriteAllText((Join-Path $root 'pid'), "$PID")
                        Start-Sleep -Seconds 60
                        exit 0
                    }
                    if (Test-Path (Join-Path $root 'error')) {
                        [Console]::Error.WriteLine([IO.File]::ReadAllText((Join-Path $root 'error')))
                        exit 1
                    }
                    [Console]::WriteLine([IO.File]::ReadAllText((Join-Path $root 'output.json')))
                    """);
                string powershell = Path.Combine(Environment.SystemDirectory, "WindowsPowerShell", "v1.0", "powershell.exe");
                return new StreamlinkSourceProvider(powershell, ["-NoProfile", "-NonInteractive", "-File", script, directory.FullName],
                    timeout, hls ?? new HlsSourceProvider());
            }

            string shell = PathInFixture("tool.sh");
            File.WriteAllText(shell, """
                root=$1
                shift
                for flag in --no-config --no-plugin-cache --no-plugin-sideloading --webbrowser=no; do
                    case " $* " in *" $flag "*) ;; *) exit 2 ;; esac
                done
                case " $* " in *" --version "*) printf 'streamlink 8.6.3\n'; exit 0 ;; esac
                if test -f "$root/wait"; then
                    printf '%s' "$$" > "$root/pid"
                    sleep 60
                    exit 0
                fi
                if test -f "$root/error"; then cat "$root/error" >&2; exit 1; fi
                cat "$root/output.json"
                """);
            return new StreamlinkSourceProvider("/bin/sh", [shell, directory.FullName], timeout, hls ?? new HlsSourceProvider());
        }

        public void WriteStreams(string plugin, string url, object? headers = null, string? master = null)
        {
            var stream = new { type = "hls", url, master, headers = headers ?? new { } };
            File.WriteAllText(PathInFixture("output.json"), JsonSerializer.Serialize(new
            {
                plugin,
                streams = new Dictionary<string, object> { ["best"] = stream, ["720p60"] = stream }
            }));
        }

        public void WriteError(string message) => File.WriteAllText(PathInFixture("error"), message);

        public void WaitDuringLookup() => File.WriteAllText(PathInFixture("wait"), string.Empty);

        public void Dispose() => directory.Delete(recursive: true);

        private string PathInFixture(string name) => Path.Combine(directory.FullName, name);
    }

    private sealed class ManifestHandler(Func<Uri, string> manifest) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(new HttpResponseMessage(System.Net.HttpStatusCode.OK)
            {
                RequestMessage = request,
                Content = new StringContent(manifest(request.RequestUri!))
            });
    }
}

[AttributeUsage(AttributeTargets.Method)]
public sealed class StreamlinkIntegrationFactAttribute : FactAttribute
{
    public StreamlinkIntegrationFactAttribute()
    {
        if (Environment.GetEnvironmentVariable("STREAMFORGE_RUN_INTEGRATION_TESTS") != "1"
            || string.IsNullOrEmpty(Environment.GetEnvironmentVariable("STREAMFORGE_TEST_STREAMLINK_PATH")))
        {
            Skip = "Set STREAMFORGE_TEST_STREAMLINK_PATH to run with Streamlink 8.6.3 and the HLS integration fixtures.";
        }
    }
}
