using System.Collections.Concurrent;
using System.Text;
using System.Threading.Channels;
using StreamForge.Core;
using StreamForge.Core.Monitoring;
using Xunit;

namespace StreamForge.Tests;

[Collection("FFmpeg processes")]
public sealed class AutomaticRecordingServiceTests
{
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(25);

    [FFmpegIntegrationFact]
    public async Task RecordsDirectHlsAfterAnOfflineTransitionAndRearmsForTheNextLive()
    {
        await using var fixture = await HlsTestSource.StartAsync();
        fixture.SetResponse("live.m3u8", "", "404 Not Found");
        string existing = fixture.Destination("existing.mkv");
        await File.WriteAllTextAsync(existing, "keep");

        await using var service = new AutomaticRecordingService([new HlsSourceProvider()], OutputFolder(fixture));
        var url = new Uri(fixture.Url("live.m3u8"));
        MonitoredSource automatic = service.Register("Live: <> / test", url, Interval, SourceMode.AutomaticRecording);
        MonitoredSource monitoringOnly = service.Register("Watch only", url, Interval);
        await WaitForAsync(service, automatic, snapshot => snapshot.Source.Observation.Status == SourceStatus.Offline);

        await PublishAdvancingManifestAsync(service, automatic, fixture, 0);
        Recording first = await WaitForRecordingAsync(service, automatic);
        await WaitForAsync(service, monitoringOnly, snapshot => snapshot.Source.Observation.Status == SourceStatus.Online);
        Assert.Null(Snapshot(service, monitoringOnly).Recording);

        fixture.SetResponse("live.m3u8", Playlist(1, 7, ended: true));
        await WaitForAsync(service, automatic, snapshot => snapshot.Source.Observation.Status == SourceStatus.Offline
            && snapshot.LastRecording?.Status == RecordingStatus.Completed);
        await FFmpegRecorderIntegrationTests.AssertPlayableAsync(first.OutputPath);

        fixture.ClearResponse("live.m3u8");
        Recording second = await WaitForRecordingAsync(service, automatic);
        Assert.NotEqual(first.Id, second.Id);
        Assert.NotEqual(first.OutputPath, second.OutputPath);
        RecordingSnapshot? stopped = await service.StopAsync(automatic.Id).WaitAsync(Deadline);
        Assert.True(stopped?.Status == RecordingStatus.Stopped, stopped?.ErrorMessage);
        await FFmpegRecorderIntegrationTests.AssertPlayableAsync(second.OutputPath);

        fixture.SetResponse("live.m3u8", "", "503 Service Unavailable");
        await WaitForAsync(service, automatic, snapshot => snapshot.Source.Observation.Status == SourceStatus.Unknown);
        Assert.Equal(SourceStatus.Online, Snapshot(service, automatic).Source.LastConfirmedStatus);
        fixture.ClearResponse("live.m3u8");
        await WaitForAsync(service, automatic, snapshot => snapshot.Source.Observation.Status == SourceStatus.Online);
        DateTimeOffset? checkedAt = Snapshot(service, automatic).Source.LastCheckedAt;
        await WaitForAsync(service, automatic, snapshot => snapshot.Source.LastCheckedAt > checkedAt);
        Assert.Null(Snapshot(service, automatic).Recording);
        Assert.False(Snapshot(service, automatic).Resolving);
        Assert.Equal("keep", await File.ReadAllTextAsync(existing));
        Assert.Equal(3, Directory.GetFiles(OutputFolder(fixture), "*.mkv").Length);
        Assert.Empty(fixture.PartialFiles());
    }

    [FFmpegIntegrationFact]
    public async Task ManualStopSuppressesTheBroadcastAndAllowsAnExplicitNewSession()
    {
        await using var fixture = await HlsTestSource.StartAsync();
        var provider = new ControlledProvider((_, _, _) => Task.FromResult(Playable(fixture)));
        provider.Set("channel", new SourceObservation(SourceStatus.Online) { BroadcastId = "A" });
        await using var service = new AutomaticRecordingService([provider], OutputFolder(fixture));
        MonitoredSource source = service.Register("Channel", TestUrl("channel"), Interval, SourceMode.AutomaticRecording);

        Recording first = await WaitForRecordingAsync(service, source);
        Assert.Equal(RecordingStatus.Stopped, (await service.StopAsync(source.Id).WaitAsync(Deadline))?.Status);
        provider.Set("channel", new SourceObservation(SourceStatus.Offline));
        await WaitForAsync(service, source, snapshot => snapshot.Source.Observation.Status == SourceStatus.Offline);
        provider.Set("channel", new SourceObservation(SourceStatus.Online) { BroadcastId = "A" });
        await WaitForAsync(service, source, snapshot => snapshot.Source.Observation.BroadcastId == "A");
        Assert.Equal(1, provider.ResolutionCalls("channel"));
        Assert.Null(Snapshot(service, source).Recording);

        Recording manual = Assert.IsType<Recording>(await service.StartManualAsync(source.Id).WaitAsync(Deadline));
        await WaitForMediaAsync(manual);
        Assert.Equal(RecordingStatus.Stopped, (await service.StopAsync(source.Id).WaitAsync(Deadline))?.Status);
        Assert.NotEqual(first.OutputPath, manual.OutputPath);
        Assert.Equal(2, provider.ResolutionCalls("channel"));

        provider.Set("channel", new SourceObservation(SourceStatus.Online) { BroadcastId = "B" });
        Recording next = await WaitForRecordingAsync(service, source);
        Assert.NotEqual(manual.Id, next.Id);
        await service.DisposeAsync().AsTask().WaitAsync(Deadline);

        Assert.Equal(RecordingStatus.Stopped, (await next.Completion).Status);
        foreach (Recording recording in new[] { first, manual, next })
        {
            await FFmpegRecorderIntegrationTests.AssertPlayableAsync(recording.OutputPath);
        }
    }

    [FFmpegIntegrationFact]
    public async Task RecordingAndResolutionFailuresLeaveOtherAutomaticSessionsRunning()
    {
        await using var fixture = await HlsTestSource.StartAsync();
        var provider = new ControlledProvider((name, _, _) => Task.FromResult(name switch
        {
            "restricted" => new SourceObservation(SourceStatus.Restricted),
            "expired" => new SourceObservation(SourceStatus.Offline)
                { MediaNotFound = true, RetryAfter = TimeSpan.FromMinutes(1) },
            "ffmpeg" => new SourceObservation(SourceStatus.Online) { RecordingUrl = new Uri(fixture.Url("missing.m3u8")) },
            _ => Playable(fixture)
        }));
        await using var service = new AutomaticRecordingService([provider], OutputFolder(fixture));

        MonitoredSource first = Register("first");
        MonitoredSource second = Register("second");
        MonitoredSource restricted = Register("restricted");
        MonitoredSource expired = Register("expired");
        MonitoredSource failed = Register("ffmpeg");
        Recording firstRecording = await WaitForRecordingAsync(service, first);
        Recording secondRecording = await WaitForRecordingAsync(service, second);

        await WaitForAsync(service, restricted, snapshot => snapshot.Failure == AutomaticRecordingFailure.Restricted);
        await WaitForAsync(service, expired, snapshot => snapshot.Failure == AutomaticRecordingFailure.MediaUnavailable);
        await WaitForAsync(service, failed, snapshot => snapshot.Failure == AutomaticRecordingFailure.RecorderFailed);
        service.SetMode(first.Id, SourceMode.Monitoring);
        Assert.Same(firstRecording, Snapshot(service, first).Recording);
        Assert.Equal(RecordingStatus.Stopped, (await service.StopAsync(first.Id).WaitAsync(Deadline))?.Status);
        Assert.False(secondRecording.Completion.IsCompleted);
        Assert.Equal(1, provider.ResolutionCalls("restricted"));
        Assert.Equal(1, provider.ResolutionCalls("expired"));
        Assert.Equal(1, provider.ResolutionCalls("ffmpeg"));
        await service.DisposeAsync().AsTask().WaitAsync(Deadline);
        Assert.Equal(RecordingStatus.Stopped, (await secondRecording.Completion).Status);

        await FFmpegRecorderIntegrationTests.AssertPlayableAsync(firstRecording.OutputPath);
        await FFmpegRecorderIntegrationTests.AssertPlayableAsync(secondRecording.OutputPath);

        MonitoredSource Register(string name)
        {
            provider.Set(name, new SourceObservation(SourceStatus.Online));
            return service.Register(name, TestUrl(name), Interval, SourceMode.AutomaticRecording);
        }
    }

    [Fact]
    public async Task DisablingAndDisposingCancelResolutionsAndRespectTheConcurrencyLimit()
    {
        await using var fixture = await HlsTestSource.StartAsync(generateMedia: false);
        var started = Channel.CreateUnbounded<string>();
        var canceled = Channel.CreateUnbounded<string>();
        var provider = new ControlledProvider(async (name, _, cancellationToken) =>
        {
            started.Writer.TryWrite(name);
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                throw new InvalidOperationException("Expected cancellation.");
            }
            finally
            {
                canceled.Writer.TryWrite(name);
            }
        });
        provider.Set("first", new SourceObservation(SourceStatus.Online));
        provider.Set("second", new SourceObservation(SourceStatus.Online));
        await using var service = new AutomaticRecordingService([provider], OutputFolder(fixture), maxConcurrentResolutions: 1);
        MonitoredSource first = service.Register("First", TestUrl("first"), Interval, SourceMode.AutomaticRecording);
        Assert.Equal("first", await started.Reader.ReadAsync().AsTask().WaitAsync(Deadline));
        MonitoredSource second = service.Register("Second", TestUrl("second"), Interval, SourceMode.AutomaticRecording);

        await WaitForAsync(service, second, snapshot => snapshot.Resolving);
        Assert.Equal(0, provider.ResolutionCalls("second"));
        service.SetMode(first.Id, SourceMode.Disabled);
        Assert.Equal("first", await canceled.Reader.ReadAsync().AsTask().WaitAsync(Deadline));
        Assert.Equal("second", await started.Reader.ReadAsync().AsTask().WaitAsync(Deadline));
        await service.DisposeAsync().AsTask().WaitAsync(Deadline);

        Assert.Equal("second", await canceled.Reader.ReadAsync().AsTask().WaitAsync(Deadline));
        Assert.All(service.GetSnapshots(), snapshot =>
        {
            Assert.False(snapshot.Source.Enabled);
            Assert.False(snapshot.Resolving);
            Assert.Null(snapshot.Recording);
        });
        Assert.Empty(Directory.GetFiles(OutputFolder(fixture)));
    }

    [Fact]
    public async Task RetryAfterDelaysRetriesAndRestrictionStopsThemForTheSameBroadcast()
    {
        await using var fixture = await HlsTestSource.StartAsync(generateMedia: false);
        var clock = new AdjustableClock();
        var provider = new ControlledProvider((_, attempt, _) => Task.FromResult(attempt == 1
            ? new SourceObservation(SourceStatus.Unknown) { RetryAfter = TimeSpan.FromSeconds(30) }
            : new SourceObservation(SourceStatus.Restricted)));
        provider.Set("channel", new SourceObservation(SourceStatus.Online) { BroadcastId = "A" });
        await using var service = new AutomaticRecordingService([provider], OutputFolder(fixture), clock: clock);
        MonitoredSource source = service.Register("Channel", TestUrl("channel"), Interval, SourceMode.AutomaticRecording);

        await WaitForAsync(service, source, snapshot => snapshot.Failure == AutomaticRecordingFailure.ResolutionFailed);
        int checks = provider.Checks("channel");
        clock.Advance(TimeSpan.FromSeconds(10));
        await HlsSourceProviderTests.WaitUntilAsync(() => provider.Checks("channel") > checks);
        Assert.Equal(1, provider.ResolutionCalls("channel"));

        clock.Advance(TimeSpan.FromSeconds(30));
        await WaitForAsync(service, source, snapshot => snapshot.Failure == AutomaticRecordingFailure.Restricted);
        checks = provider.Checks("channel");
        clock.Advance(TimeSpan.FromMinutes(1));
        await HlsSourceProviderTests.WaitUntilAsync(() => provider.Checks("channel") > checks);
        Assert.Equal(2, provider.ResolutionCalls("channel"));
    }

    private static async Task PublishAdvancingManifestAsync(AutomaticRecordingService service, MonitoredSource source,
        HlsTestSource fixture, int sequence)
    {
        fixture.SetResponse("live.m3u8", Playlist(sequence, 5));
        await WaitForAsync(service, source, snapshot => snapshot.Source.Observation.Manifest?.Sequence == sequence);
        fixture.SetResponse("live.m3u8", Playlist(sequence + 1, 5));
    }

    private static string Playlist(int sequence, int count, bool ended = false)
    {
        var text = new StringBuilder($"#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:{sequence}\n");
        for (int segment = sequence; segment < sequence + count; segment++)
        {
            text.Append($"#EXTINF:1,\nsegment{segment}.ts\n");
        }

        if (ended)
        {
            text.Append("#EXT-X-ENDLIST\n");
        }

        return text.ToString();
    }

    private static async Task<Recording> WaitForRecordingAsync(AutomaticRecordingService service, MonitoredSource source)
    {
        Recording? recording = null;
        await HlsSourceProviderTests.WaitUntilAsync(() => (recording = Snapshot(service, source).Recording) is not null);
        await WaitForMediaAsync(recording!);
        return recording!;
    }

    private static async Task WaitForMediaAsync(Recording recording)
    {
        await HlsSourceProviderTests.WaitUntilAsync(() => recording.Completion.IsCompleted
            || recording.GetSnapshot().MediaDuration > TimeSpan.Zero);
        Assert.False(recording.Completion.IsCompleted, recording.GetSnapshot().ErrorMessage);
    }

    private static Task WaitForAsync(AutomaticRecordingService service, MonitoredSource source,
        Func<AutomaticSourceSnapshot, bool> predicate) =>
        HlsSourceProviderTests.WaitUntilAsync(() => predicate(Snapshot(service, source)));

    private static AutomaticSourceSnapshot Snapshot(AutomaticRecordingService service, MonitoredSource source) =>
        service.GetSnapshots().Single(snapshot => snapshot.Source.Source.Id == source.Id);

    private static string OutputFolder(HlsTestSource fixture) => Path.GetDirectoryName(fixture.Destination("file.mkv"))!;
    private static Uri TestUrl(string name) => new($"https://example.invalid/{name}");

    private static SourceObservation Playable(HlsTestSource fixture) =>
        new(SourceStatus.Online) { RecordingUrl = new Uri(fixture.Url("live.m3u8")) };

    private sealed class ControlledProvider(Func<string, int, CancellationToken, Task<SourceObservation>> resolve) : ISourceProvider
    {
        private readonly ConcurrentDictionary<string, SourceObservation> observations = new();
        private readonly ConcurrentDictionary<string, int> checks = new();
        private readonly ConcurrentDictionary<string, int> resolutions = new();

        public string Id => "controlled";
        public bool CanHandle(Uri url) => url.Host == "example.invalid";

        public void Set(string name, SourceObservation observation) => observations[name] = observation with
        {
            RecordingUrl = observation.Status == SourceStatus.Online ? TestUrl("stale-media") : null
        };

        public int ResolutionCalls(string name) => resolutions.GetValueOrDefault(name);
        public int Checks(string name) => checks.GetValueOrDefault(name);

        public Task<SourceObservation> CheckAsync(Uri url, SourceObservation? previous, CancellationToken cancellationToken)
        {
            string name = url.AbsolutePath.TrimStart('/');
            // The coordinator clears the cached URL before a fresh resolution; periodic checks retain it.
            if (previous is { Status: SourceStatus.Online, RecordingUrl: null })
            {
                int attempt = resolutions.AddOrUpdate(name, 1, static (_, count) => count + 1);
                return resolve(name, attempt, cancellationToken);
            }

            checks.AddOrUpdate(name, 1, static (_, count) => count + 1);
            return Task.FromResult(observations[name]);
        }
    }

    private sealed class AdjustableClock : TimeProvider
    {
        private long offsetTicks;
        public void Advance(TimeSpan amount) => Interlocked.Add(ref offsetTicks, amount.Ticks);
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UtcNow.AddTicks(Interlocked.Read(ref offsetTicks));
    }
}
