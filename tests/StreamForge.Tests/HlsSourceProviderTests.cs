using StreamForge.Core;
using StreamForge.Core.Monitoring;
using Xunit;

namespace StreamForge.Tests;

[Collection("FFmpeg processes")]
public sealed class HlsSourceProviderTests
{
    [Fact]
    public async Task RequiresManifestAdvancementAndDetectsStaleOrEndedMedia()
    {
        await using var source = await HlsTestSource.StartAsync(generateMedia: false);
        var clock = new AdjustableClock();
        var provider = new HlsSourceProvider(clock: clock);
        var url = new Uri(source.Url("media.m3u8"));
        source.SetResponse("media.m3u8", Media(7));

        SourceObservation first = await provider.CheckAsync(url, null, default);
        SourceObservation unchanged = await provider.CheckAsync(url, first, default);
        Assert.Equal(SourceStatus.Unknown, first.Status);
        Assert.Equal(SourceStatus.Unknown, unchanged.Status);
        Assert.Null(unchanged.RecordingUrl);

        source.SetResponse("media.m3u8", Media(8));
        SourceObservation advanced = await provider.CheckAsync(url, unchanged, default);
        Assert.Equal(SourceStatus.Online, advanced.Status);
        Assert.Equal(url, advanced.RecordingUrl);

        clock.UtcNow += TimeSpan.FromSeconds(4);
        SourceObservation stale = await provider.CheckAsync(url, advanced, default);
        Assert.Equal(SourceStatus.Unknown, stale.Status);
        Assert.Null(stale.RecordingUrl);

        source.SetResponse("media.m3u8", Media(8) + "#EXT-X-ENDLIST\n");
        SourceObservation ended = await provider.CheckAsync(url, stale, default);
        Assert.Equal(SourceStatus.Offline, ended.Status);
        Assert.Null(ended.RecordingUrl);
    }

    [Fact]
    public async Task ReadsMasterQualitiesAndResolvesTheVerifiedVariant()
    {
        await using var source = await HlsTestSource.StartAsync(generateMedia: false);
        var provider = new HlsSourceProvider();
        var master = new Uri(source.Url("live/master.m3u8"));
        source.SetResponse("live/master.m3u8", """
            #EXTM3U
            #EXT-X-STREAM-INF:BANDWIDTH=500000,RESOLUTION=640x360
            low.m3u8
            #EXT-X-STREAM-INF:CODECS="avc1.64001f,mp4a.40.2",BANDWIDTH=1500000,RESOLUTION=1280x720
            hd/index.m3u8
            """);
        source.SetResponse("live/hd/index.m3u8", Media(1));
        SourceObservation first = await provider.CheckAsync(master, null, default);
        source.SetResponse("live/hd/index.m3u8", Media(2));
        SourceObservation live = await provider.CheckAsync(master, first, default);

        Assert.Equal(SourceStatus.Online, live.Status);
        Assert.Equal(new Uri(source.Url("live/hd/index.m3u8")), live.RecordingUrl);
        Assert.Equal([
            new SourceQuality(1280, 720, 1500000) { Codecs = "avc1.64001f,mp4a.40.2" },
            new SourceQuality(640, 360, 500000)
        ], live.Qualities);

        source.SetResponse("live/master.m3u8", """
            #EXTM3U
            #EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="audio",NAME="Main",URI="audio.m3u8"
            #EXT-X-STREAM-INF:BANDWIDTH=1500000,AUDIO="audio"
            hd/index.m3u8
            """);
        SourceObservation alternate = await provider.CheckAsync(master, live, default);
        Assert.Equal(SourceStatus.Online, alternate.Status);
        Assert.Null(alternate.RecordingUrl);
    }

    [Theory]
    [InlineData("200 OK", "<html>not HLS</html>", SourceStatus.Unknown)]
    [InlineData("200 OK", "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:bad,\nsegment.ts", SourceStatus.Unknown)]
    [InlineData("200 OK", "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:1,\nsegment.ts", SourceStatus.Offline)]
    [InlineData("200 OK", "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXT-X-KEY:METHOD=AES-128,URI=\"key\"\n#EXTINF:1,\nsegment.ts", SourceStatus.Restricted)]
    [InlineData("403 Forbidden", "private source token", SourceStatus.Restricted)]
    [InlineData("404 Not Found", "", SourceStatus.Offline)]
    [InlineData("503 Service Unavailable", "private source token", SourceStatus.Unknown)]
    public async Task ReportsDocumentedStatusesWithoutExposingResponsePayload(string status, string body, SourceStatus expected)
    {
        await using var source = await HlsTestSource.StartAsync(generateMedia: false);
        source.SetResponse("media.m3u8", body, status, retryAfter: 40);
        var provider = new HlsSourceProvider();

        SourceObservation observation = await provider.CheckAsync(new Uri(source.Url("media.m3u8")), null, default);

        Assert.Equal(expected, observation.Status);
        Assert.Null(observation.RecordingUrl);
        Assert.DoesNotContain("private source token", observation.Detail ?? string.Empty);
        if (status.StartsWith("503", StringComparison.Ordinal))
        {
            Assert.Equal(TimeSpan.FromSeconds(40), observation.RetryAfter);
        }
    }

    [FFmpegIntegrationFact]
    public async Task MonitorsSyntheticLiveMediaAndResolvesItForTheExistingRecorder()
    {
        await using var fixture = await HlsTestSource.StartAsync();
        var provider = new HlsSourceProvider();
        await using var monitor = new SourceMonitor([provider], maxConcurrentChecks: 2);
        MonitoredSource live = monitor.Register("Live", new Uri(fixture.Url("live.m3u8")), TimeSpan.FromSeconds(1));
        MonitoredSource vod = monitor.Register("VOD", new Uri(fixture.Url("vod.m3u8")), TimeSpan.FromSeconds(1));

        await WaitUntilAsync(() => monitor.GetSnapshots().Any(snapshot => snapshot.Source.Id == live.Id
            && snapshot.Observation.Status == SourceStatus.Online));
        await WaitUntilAsync(() => monitor.GetSnapshots().Any(snapshot => snapshot.Source.Id == vod.Id
            && snapshot.Observation.Status == SourceStatus.Offline));
        SourceSnapshot[] snapshots = monitor.GetSnapshots().ToArray();
        Assert.Contains(snapshots, snapshot => snapshot.Source.Id == vod.Id && snapshot.Observation.Status == SourceStatus.Offline);
        Uri media = Assert.IsType<Uri>(snapshots.Single(snapshot => snapshot.Source.Id == live.Id).Observation.RecordingUrl);

        await using var recorder = new RecordingManager();
        Recording recording = recorder.StartRecording(media.AbsoluteUri, fixture.Destination("monitored.mkv"));
        await WaitUntilAsync(() => recording.Completion.IsCompleted || recording.GetSnapshot().MediaDuration > TimeSpan.Zero);
        RecordingSnapshot result = await recording.StopAsync().WaitAsync(TimeSpan.FromSeconds(25));

        Assert.Equal(RecordingStatus.Stopped, result.Status);
        await FFmpegRecorderIntegrationTests.AssertPlayableAsync(recording.OutputPath);
    }

    internal static string Media(int sequence) =>
        $"#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:{sequence}\n#EXTINF:1,\nsegment{sequence}.ts\n";

    internal static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        while (!condition())
        {
            await Task.Delay(25, deadline.Token);
        }
    }

    private sealed class AdjustableClock : TimeProvider
    {
        public DateTimeOffset UtcNow { get; set; } = DateTimeOffset.UnixEpoch;
        public override DateTimeOffset GetUtcNow() => UtcNow;
    }
}
