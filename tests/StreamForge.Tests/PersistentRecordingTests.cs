using StreamForge.Core;
using StreamForge.Core.Monitoring;
using StreamForge.Core.Persistence;
using Xunit;

namespace StreamForge.Tests;

[Collection("FFmpeg processes")]
public sealed class PersistentRecordingTests
{
    [FFmpegIntegrationFact]
    public async Task SavesTheModeAfterARealRecordingAndRestoresWithoutAnActiveSession()
    {
        await using var source = await HlsTestSource.StartAsync();
        string directory = source.Destination("settings");
        var preferences = new ApplicationPreferences
        {
            RecordingDirectory = source.Destination("."),
            PollInterval = TimeSpan.FromSeconds(1),
            RecordingDefaults = new()
            {
                Limits = new() { MaximumDuration = TimeSpan.FromSeconds(4) },
                AfterCompletion = AfterRecording.DisableSource
            }
        };
        Guid sourceId;
        await using (var service = AutomaticRecordingService.OpenPersistent(dataDirectory: directory,
            initialPreferences: preferences))
        {
            sourceId = service.Register("Channel", new Uri(source.Url("live.m3u8")), SourceMode.AutomaticRecording).Id;
            await HlsSourceProviderTests.WaitUntilAsync(() => Assert.Single(service.GetSnapshots()).Mode == SourceMode.Disabled);
            RecordingSnapshot result = Assert.IsType<RecordingSnapshot>(Assert.Single(service.GetSnapshots()).LastRecording);
            Assert.Equal(RecordingStatus.Completed, result.Status);
            await FFmpegRecorderIntegrationTests.AssertPlayableAsync(Assert.Single(result.OutputFiles));
            Assert.StartsWith("ffprobe version ", await service.GetFFprobeVersionAsync());
        }

        await using var restored = AutomaticRecordingService.OpenPersistent(dataDirectory: directory);
        AutomaticSourceSnapshot saved = Assert.Single(restored.GetSnapshots());
        Assert.Equal(sourceId, saved.Source.Source.Id);
        Assert.Equal(SourceMode.Disabled, saved.Mode);
        Assert.Equal(SourceStatus.Unknown, saved.Source.Observation.Status);
        Assert.Null(saved.Recording);
        Assert.Null(saved.LastRecording);
    }
}
