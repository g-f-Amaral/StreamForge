using System.Globalization;
using System.Text.Json;
using StreamForge.Core;
using StreamForge.Core.Monitoring;
using Xunit;

namespace StreamForge.Tests;

[Collection("FFmpeg processes")]
public sealed class RecordingSettingsTests
{
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(35);
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(1);

    internal const string Master = """
        #EXTM3U
        #EXT-X-STREAM-INF:BANDWIDTH=2200000,RESOLUTION=480x270,FRAME-RATE=12.000,NAME="high"
        live.m3u8
        #EXT-X-STREAM-INF:BANDWIDTH=1000000,RESOLUTION=320x180,FRAME-RATE=12.000,NAME="low",CODECS="mp4a.40.2"
        low-live.m3u8
        """;

    [Fact]
    public async Task ResolvesHlsVariantsAndAppliesFallbackWithoutExceedingMaximum()
    {
        await using var fixture = await HlsTestSource.StartAsync(generateMedia: false);
        fixture.SetResponse("master.m3u8", Master + """

            #EXT-X-STREAM-INF:BANDWIDTH=2000000,RESOLUTION=320x180,NAME="separate",AUDIO="group"
            alternate.m3u8

            """);
        var hls = new HlsSourceProvider();
        var url = new Uri(fixture.Url("master.m3u8"));
        QualityPreference specific = new() { Mode = QualityMode.Specific, Height = 180, VariantId = "low" };
        QualityPreference max = new() { Mode = QualityMode.MaximumHeight, Height = 240 };
        QualityPreference missing = specific with { Height = 240, VariantId = null };

        Assert.Equal("high", (await Check(new())).SelectedQuality?.VariantId);
        Assert.Equal("low", (await Check(new() { Mode = QualityMode.Worst })).SelectedQuality?.VariantId);
        SourceObservation exact = await Check(specific);
        Assert.Equal("low", exact.SelectedQuality?.VariantId);
        Assert.Equal(12m, exact.SelectedQuality?.FrameRate);
        Assert.Equal(1000000, exact.SelectedQuality?.Bandwidth);
        Assert.Equal("mp4a.40.2", exact.SelectedQuality?.Codecs);
        Assert.Equal("low", (await Check(max)).SelectedQuality?.VariantId);
        Assert.True((await Check(missing)).QualityUnavailable);
        Assert.Equal("low", (await Check(missing with { Fallback = UnavailableQuality.BestBelow })).SelectedQuality?.VariantId);
        Assert.Equal("high", (await Check(missing with { Fallback = UnavailableQuality.Best })).SelectedQuality?.VariantId);
        Assert.True((await Check(max with { Height = 179, Fallback = UnavailableQuality.Best })).QualityUnavailable);
        Assert.True((await Check(specific with { VariantId = "separate" })).QualityUnavailable);
        Assert.DoesNotContain("alternate.m3u8", fixture.RequestSummary());

        fixture.SetResponse("low-live.m3u8", """
            #EXTM3U
            #EXT-X-TARGETDURATION:1
            #EXT-X-KEY:METHOD=AES-128,URI="key.bin"
            #EXTINF:1,
            segment0.ts
            """);
        Assert.Equal(SourceStatus.Restricted, (await Check(specific)).Status);

        Task<SourceObservation> Check(QualityPreference quality) => hls.CheckAsync(url, null, quality, CancellationToken.None);
    }

    [Fact]
    public async Task InvalidSettingsAreRejectedBeforeRegisteringOrChangingTheSource()
    {
        await using var fixture = await HlsTestSource.StartAsync(generateMedia: false);
        await using var service = new AutomaticRecordingService([new HlsSourceProvider()], fixture.Destination("."));
        var url = new Uri(fixture.Url("live.m3u8"));
        RecordingSettings defaults = new();
        Assert.Throws<ArgumentOutOfRangeException>(() => service.Register("Invalid", url, PollInterval, SourceMode.Disabled,
            defaults with { Limits = new() { MaximumDuration = TimeSpan.Zero } }));
        Assert.Empty(service.GetSnapshots());

        MonitoredSource source = service.Register("Source", url, PollInterval, SourceMode.Disabled);
        Assert.Throws<ArgumentException>(() => service.SetRecordingSettings(source.Id,
            defaults with { Quality = new() { Mode = QualityMode.MaximumHeight } }));
        Assert.Throws<ArgumentOutOfRangeException>(() => service.SetRecordingSettings(source.Id,
            defaults with { Limits = new() { SegmentDuration = TimeSpan.FromSeconds(-1) } }));
        Assert.Throws<DirectoryNotFoundException>(() => service.SetRecordingSettings(source.Id,
            defaults with { OutputDirectory = fixture.Destination("missing") }));
        Assert.Equal(defaults, Assert.Single(service.GetSnapshots()).Settings);
    }

    [FFmpegIntegrationFact]
    public async Task AutomaticSourceSelectsVariantAndDisablesOnlyAfterBoundedSegmentedSession()
    {
        await using var fixture = await HlsTestSource.StartAsync();
        await fixture.GenerateLowVariantAsync();
        string customDirectory = Directory.CreateDirectory(fixture.Destination("custom%")).FullName;
        await using var service = new AutomaticRecordingService([new HlsSourceProvider()], fixture.Destination("."));
        var settings = new RecordingSettings
        {
            Quality = new() { Mode = QualityMode.Specific, Height = 180 },
            OutputDirectory = customDirectory,
            Limits = new() { MaximumDuration = TimeSpan.FromSeconds(7), SegmentDuration = TimeSpan.FromSeconds(2.5) },
            AfterCompletion = AfterRecording.DisableSource
        };
        MonitoredSource source = service.Register("Channel: <test>", new Uri(fixture.Url("master.m3u8")), PollInterval,
            SourceMode.AutomaticRecording, settings);
        await HlsSourceProviderTests.WaitUntilAsync(() => Snapshot().Source.Observation.Status == SourceStatus.Offline);
        fixture.SetResponse("master.m3u8", Master);
        await HlsSourceProviderTests.WaitUntilAsync(() => Snapshot().Recording is not null);
        Recording active = Assert.IsType<Recording>(Snapshot().Recording);
        Assert.True(Snapshot().Source.Enabled);
        service.SetRecordingSettings(source.Id, new RecordingSettings());

        RecordingSnapshot session = await active.Completion.WaitAsync(Deadline);
        Assert.Equal(RecordingStatus.Completed, session.Status);
        Assert.InRange(session.MediaDuration.TotalSeconds, 6.7, 7.4);
        Assert.Empty(session.PartialFiles);
        Assert.Equal(new[] { "segment-000001.mkv", "segment-000002.mkv", "segment-000003.mkv" },
            session.OutputFiles.Select(Path.GetFileName));
        double total = 0;
        foreach (string path in session.OutputFiles)
        {
            Assert.StartsWith(customDirectory, path);
            await FFmpegRecorderIntegrationTests.AssertPlayableAsync(path);
            string height = await FFmpegRecorderIntegrationTests.RunToolAsync("ffprobe",
                ["-v", "error", "-select_streams", "v:0", "-show_entries", "stream=height", "-of", "default=nokey=1:noprint_wrappers=1", path]);
            Assert.Equal("180", height.Trim());
            double duration = await ReadSegmentVideoDurationAsync(path);
            Assert.InRange(duration, 1.8, 3.2);
            total += duration;
        }

        Assert.InRange(total, 6.7, 7.6);
        await HlsSourceProviderTests.WaitUntilAsync(() => Snapshot().Mode == SourceMode.Disabled);
        Assert.False(Snapshot().Source.Enabled);
        Assert.Equal(180, Snapshot().SelectedQuality?.Height);
        Assert.Null(Snapshot().Settings.Limits.MaximumDuration);

        AutomaticSourceSnapshot Snapshot() => Assert.Single(service.GetSnapshots());
    }

    [FFmpegIntegrationFact]
    public async Task BoundedAutomaticSessionContinuesMonitoringWithoutRepeatingBroadcast()
    {
        await using var fixture = await HlsTestSource.StartAsync();
        await using var service = new AutomaticRecordingService([new HlsSourceProvider()], fixture.Destination("."));
        service.Register("Channel", new Uri(fixture.Url("live.m3u8")), PollInterval, SourceMode.AutomaticRecording,
            new RecordingSettings { Limits = new() { MaximumDuration = TimeSpan.FromSeconds(4) } });
        await HlsSourceProviderTests.WaitUntilAsync(() => Snapshot().LastRecording is not null);
        RecordingSnapshot completed = Assert.IsType<RecordingSnapshot>(Snapshot().LastRecording);
        Assert.Equal(RecordingStatus.Completed, completed.Status);
        Assert.InRange(await ReadDurationAsync(Assert.Single(completed.OutputFiles)), 3.8, 4.2);
        DateTimeOffset? lastCheck = Snapshot().Source.LastCheckedAt;
        await HlsSourceProviderTests.WaitUntilAsync(() => Snapshot().Source.LastCheckedAt > lastCheck
            && Snapshot().Source.Observation.Status == SourceStatus.Online);
        Assert.Equal(SourceMode.AutomaticRecording, Snapshot().Mode);
        Assert.True(Snapshot().Source.Enabled);
        Assert.Null(Snapshot().Recording);
        Assert.False(Snapshot().Resolving);
        Assert.Single(Directory.GetFiles(fixture.Destination("."), "*.mkv"));

        Guid sourceId = Snapshot().Source.Source.Id;
        service.SetRecordingSettings(sourceId, new RecordingSettings
        {
            AfterCompletion = AfterRecording.DisableSource,
            Limits = new() { MaximumDuration = TimeSpan.FromSeconds(25) }
        });
        Recording manual = Assert.IsType<Recording>(await service.StartManualAsync(sourceId).WaitAsync(Deadline));
        await HlsSourceProviderTests.WaitUntilAsync(() => manual.GetSnapshot().MediaDuration > TimeSpan.Zero);
        RecordingSnapshot stopped = Assert.IsType<RecordingSnapshot>(await service.StopAsync(sourceId).WaitAsync(Deadline));
        Assert.Equal(RecordingStatus.Stopped, stopped.Status);
        Assert.InRange(stopped.MediaDuration.TotalSeconds, 0.01, 24);
        Assert.True(Snapshot().Source.Enabled);
        await FFmpegRecorderIntegrationTests.AssertPlayableAsync(Assert.Single(stopped.OutputFiles));

        AutomaticSourceSnapshot Snapshot() => Assert.Single(service.GetSnapshots());
    }

    [FFmpegIntegrationFact]
    public async Task SimultaneousSegmentedRecordingsCanStopIndividuallyAndPreserveConflictingFiles()
    {
        await using var fixture = await HlsTestSource.StartAsync();
        await using var manager = new RecordingManager();
        var limits = new RecordingLimits { SegmentDuration = TimeSpan.FromSeconds(1.5), MaximumDuration = TimeSpan.FromSeconds(20) };
        string conflictingPath = fixture.Destination("second.mkv");
        Recording first = manager.StartRecording(fixture.Url("live.m3u8"), fixture.Destination("first.mkv"), limits);
        Recording second = manager.StartRecording(fixture.Url("live.m3u8"), conflictingPath, limits);
        await HlsSourceProviderTests.WaitUntilAsync(() => first.GetSnapshot().MediaDuration.TotalSeconds >= 3
            && second.GetSnapshot().MediaDuration.TotalSeconds >= 3);

        RecordingSnapshot stopped = await first.StopAsync().WaitAsync(Deadline);
        Assert.Equal(RecordingStatus.Stopped, stopped.Status);
        Assert.False(second.Completion.IsCompleted);
        Assert.True(stopped.OutputFiles.Count >= 2);
        foreach (string path in stopped.OutputFiles)
        {
            await FFmpegRecorderIntegrationTests.AssertPlayableAsync(path);
        }

        string conflict = Directory.CreateDirectory(Path.ChangeExtension(conflictingPath, null)).FullName;
        string sentinel = Path.Combine(conflict, "segment-000001.mkv");
        await File.WriteAllTextAsync(sentinel, "keep");
        RecordingSnapshot failed = await second.StopAsync().WaitAsync(Deadline);
        Assert.Equal(RecordingStatus.Failed, failed.Status);
        Assert.Equal("keep", await File.ReadAllTextAsync(sentinel));
        Assert.True(failed.OutputFiles.Count >= 2);
        foreach (string path in failed.OutputFiles)
        {
            await FFmpegRecorderIntegrationTests.AssertPlayableAsync(path);
        }
    }

    [FFmpegIntegrationFact]
    public async Task ForcedStopKeepsClosedSegmentsAndThePartialSegment()
    {
        await using var fixture = await HlsTestSource.StartAsync();
        await using var manager = new RecordingManager();
        string destination = fixture.Destination("stalled.mkv");
        Recording recording = manager.StartRecording(fixture.Url("stalled.m3u8"), destination,
            new RecordingLimits { SegmentDuration = TimeSpan.FromSeconds(1) });
        await HlsSourceProviderTests.WaitUntilAsync(() => recording.GetSnapshot().MediaDuration > TimeSpan.Zero);
        RecordingSnapshot result = await recording.StopAsync().WaitAsync(Deadline);

        Assert.Equal(RecordingStatus.Failed, result.Status);
        Assert.False(Directory.Exists(Path.ChangeExtension(destination, null)));
        Assert.NotEmpty(result.OutputFiles);
        foreach (string path in result.OutputFiles)
        {
            await FFmpegRecorderIntegrationTests.AssertPlayableAsync(path);
        }

        Assert.True(File.Exists(Assert.Single(result.PartialFiles)));
    }

    private static async Task<double> ReadSegmentVideoDurationAsync(string path)
    {
        // Some Matroska muxer versions report a container duration based on the session timeline.
        // Measure the actual video carried by this segment and verify it starts on a keyframe.
        string output = await FFmpegRecorderIntegrationTests.RunToolAsync("ffprobe",
            ["-v", "error", "-select_streams", "v:0", "-show_packets", "-show_entries",
                "packet=pts_time,duration_time,flags", "-of", "json", path]);
        using JsonDocument probe = JsonDocument.Parse(output);
        JsonElement[] packets = probe.RootElement.GetProperty("packets").EnumerateArray().ToArray();
        Assert.NotEmpty(packets);
        Assert.StartsWith("K", packets[0].GetProperty("flags").GetString());
        double[] timestamps = packets.Select(packet => ReadTimestamp(packet, "pts_time")).ToArray();
        double end = packets.Max(packet => ReadTimestamp(packet, "pts_time") + ReadTimestamp(packet, "duration_time"));
        return end - timestamps.Min();

        static double ReadTimestamp(JsonElement packet, string field) =>
            double.Parse(packet.GetProperty(field).GetString()!, CultureInfo.InvariantCulture);
    }

    private static async Task<double> ReadDurationAsync(string path)
    {
        string output = await FFmpegRecorderIntegrationTests.RunToolAsync("ffprobe",
            ["-v", "error", "-show_entries", "format=duration", "-of", "default=nokey=1:noprint_wrappers=1", path]);
        return double.Parse(output, CultureInfo.InvariantCulture);
    }
}
