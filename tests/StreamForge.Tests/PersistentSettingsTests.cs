using System.Text.Json;
using StreamForge.Core;
using StreamForge.Core.Monitoring;
using StreamForge.Core.Persistence;
using Xunit;

namespace StreamForge.Tests;

public sealed class PersistentSettingsTests
{
    private static readonly Uri Channel = new("https://example.test/channel.m3u8");
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(15);

    [Fact]
    public async Task CreatesAndRestoresPreferencesSourcesAndModesWithoutRestoringObservations()
    {
        using var fixture = new SettingsFixture();
        var preferred = fixture.Preferences with
        {
            PollInterval = TimeSpan.FromSeconds(7),
            FFmpegPath = fixture.PathFor("configured-ffmpeg"),
            FFprobePath = fixture.PathFor("configured-ffprobe"),
            StreamlinkPath = fixture.PathFor("configured-streamlink"),
            RecordingDefaults = new()
            {
                Quality = new() { Mode = QualityMode.Specific, Height = 720, Fallback = UnavailableQuality.BestBelow },
                Limits = new() { MaximumDuration = TimeSpan.FromMinutes(7), SegmentDuration = TimeSpan.FromMinutes(1) },
                AfterCompletion = AfterRecording.DisableSource
            }
        };
        string overrideFolder = fixture.PathFor("unmounted-recordings");
        var originalProvider = new TestProvider("original");
        Guid automaticId;
        Guid disabledId;
        Guid monitoringId;
        await using (AutomaticRecordingService service = fixture.Open(originalProvider, preferred))
        {
            using JsonDocument document = JsonDocument.Parse(await File.ReadAllTextAsync(fixture.SettingsPath));
            Assert.Equal(1, document.RootElement.GetProperty("version").GetInt32());
            Assert.Empty(document.RootElement.GetProperty("sources").EnumerateArray());

            automaticId = service.Register("Automatic", Channel, SourceMode.AutomaticRecording).Id;
            monitoringId = service.Register("Monitoring", Channel).Id;
            disabledId = service.Register("Disabled", Channel, PollInterval, SourceMode.Disabled,
                new RecordingSettings { OutputDirectory = overrideFolder }).Id;
            await WaitUntilAsync(() => service.GetSnapshots().Any(item => item.Source.LastCheckedAt is not null));
            service.SetPreferences(preferred with { PollInterval = TimeSpan.FromSeconds(11) });
        }

        var fallback = new TestProvider("fallback");
        var restoredProvider = new TestProvider("original") { SuspendChecks = true };
        await using var restored = AutomaticRecordingService.OpenPersistent([fallback, restoredProvider], fixture.DataDirectory);
        Assert.Equal(preferred with { PollInterval = TimeSpan.FromSeconds(11) }, restored.Preferences);
        Dictionary<Guid, AutomaticSourceSnapshot> sources = restored.GetSnapshots().ToDictionary(item => item.Source.Source.Id);
        Assert.Equal(3, sources.Count);
        foreach (AutomaticSourceSnapshot item in sources.Values)
        {
            Assert.Equal("original", item.Source.Source.ProviderId);
            Assert.Null(item.Source.LastCheckedAt);
            Assert.Null(item.Source.LastConfirmedStatus);
            Assert.Equal(SourceStatus.Unknown, item.Source.Observation.Status);
            Assert.Null(item.Recording);
            Assert.Null(item.LastRecording);
            Assert.False(item.Resolving);
        }

        Assert.Equal(SourceMode.AutomaticRecording, sources[automaticId].Mode);
        Assert.Equal(preferred.RecordingDefaults with { OutputDirectory = preferred.RecordingDirectory }, sources[automaticId].Settings);
        Assert.Equal(TimeSpan.FromSeconds(7), sources[automaticId].Source.Source.PollInterval);
        Assert.Equal(SourceMode.Disabled, sources[disabledId].Mode);
        Assert.False(sources[disabledId].Source.Enabled);
        Assert.Equal(overrideFolder, sources[disabledId].Settings.OutputDirectory);
        Assert.Equal(SourceMode.Monitoring, sources[monitoringId].Mode);
        Assert.True(sources[monitoringId].Source.Enabled);
        await WaitUntilAsync(() => restoredProvider.Checks > 0);
        Assert.Equal(0, fallback.Checks);
        Assert.Equal(TimeSpan.FromSeconds(11), restored.Register("New defaults", Channel).PollInterval);

        // The configured path is consulted by the real process runner, even when the tool is missing.
        InvalidOperationException missingProbe = await Assert.ThrowsAsync<InvalidOperationException>(
            () => restored.GetFFprobeVersionAsync());
        Assert.Contains("ffprobe", missingProbe.Message);
    }

    [Theory]
    [InlineData("{unreadable", "inválidos")]
    [InlineData("{\"version\":1}", "inválidos")]
    [InlineData("{\"version\":42,\"preferences\":{},\"sources\":[]}", "42")]
    public async Task PreservesCorruptedOrUnsupportedSettings(string contents, string diagnostic)
    {
        using var fixture = new SettingsFixture();
        Directory.CreateDirectory(fixture.DataDirectory);
        await File.WriteAllTextAsync(fixture.SettingsPath, contents);
        InvalidDataException error = Assert.Throws<InvalidDataException>(() => fixture.Open());
        Assert.Contains(diagnostic, error.Message);
        Assert.Equal(contents, await File.ReadAllTextAsync(fixture.SettingsPath));

        // A failed load releases the lease so a corrected or restored file can be reopened.
        File.Delete(fixture.SettingsPath);
        await using var recovered = fixture.Open();
        Assert.Empty(recovered.GetSnapshots());
    }

    [Fact]
    public async Task SavesConcurrentRegistrationsAndPreventsTwoActiveOwners()
    {
        using var fixture = new SettingsFixture();
        await using (var service = fixture.Open())
        {
            Assert.Throws<IOException>(() => fixture.Open());
            await Task.WhenAll(Enumerable.Range(0, 12).Select(index => Task.Run(() =>
                service.Register($"Source {index}", Channel, SourceMode.Disabled))));
            Guid id = service.GetSnapshots()[0].Source.Source.Id;
            service.SetRecordingSettings(id, new RecordingSettings { Quality = new() { Mode = QualityMode.Worst } });
            service.SetMode(id, SourceMode.Monitoring);
            Assert.Empty(Directory.GetFiles(fixture.DataDirectory, "*.tmp"));
        }

        await using var restored = fixture.Open();
        Assert.Equal(12, restored.GetSnapshots().Count);
        AutomaticSourceSnapshot edited = Assert.Single(restored.GetSnapshots(), item => item.Mode == SourceMode.Monitoring);
        Assert.Equal(QualityMode.Worst, edited.Settings.Quality.Mode);
    }

    [Fact]
    public async Task FailedWriteLeavesTheOriginalAndTheRunningSettingsIntact()
    {
        using var fixture = new SettingsFixture();
        await using var service = fixture.Open();
        const string name = "Keep";
        service.Register(name, Channel, SourceMode.Disabled);
        string original = await File.ReadAllTextAsync(fixture.SettingsPath);
        if (OperatingSystem.IsWindows())
        {
            // Deny delete access while still allowing the store to read and validate the original.
            using var shared = new FileStream(fixture.SettingsPath, FileMode.Open, FileAccess.Read, FileShare.Read);
            Exception? failure = Record.Exception(() => service.Register("Discard", Channel, SourceMode.Disabled));
            Assert.True(failure is IOException or UnauthorizedAccessException, failure?.Message);
        }
        else
        {
            UnixFileMode mode = File.GetUnixFileMode(fixture.DataDirectory);
            File.SetUnixFileMode(fixture.DataDirectory, mode & ~UnixFileMode.UserWrite);
            try
            {
                Assert.Throws<UnauthorizedAccessException>(() => service.Register("Discard", Channel, SourceMode.Disabled));
            }
            finally
            {
                File.SetUnixFileMode(fixture.DataDirectory, mode);
            }
        }

        Assert.Equal(original, await File.ReadAllTextAsync(fixture.SettingsPath));
        Assert.Equal(name, Assert.Single(service.GetSnapshots()).Source.Source.Name);
        Assert.Empty(Directory.GetFiles(fixture.DataDirectory, "*.tmp"));
    }

    [Fact]
    public async Task AWriteDoesNotReplaceAFileCorruptedAfterStartup()
    {
        using var fixture = new SettingsFixture();
        await using var service = fixture.Open();
        Guid sourceId = service.Register("Keep disabled", Channel, SourceMode.Disabled).Id;
        const string damaged = "{ truncated";
        await File.WriteAllTextAsync(fixture.SettingsPath, damaged);
        Assert.Throws<InvalidDataException>(() => service.SetMode(sourceId, SourceMode.Monitoring));
        Assert.Equal(damaged, await File.ReadAllTextAsync(fixture.SettingsPath));
        Assert.Equal(SourceMode.Disabled, Assert.Single(service.GetSnapshots()).Mode);
    }

    [Theory]
    [InlineData("https://user:secret@example.test/live.m3u8")]
    [InlineData("https://example.test/live.m3u8?token=secret")]
    [InlineData("https://example.test/live.m3u8#secret")]
    [InlineData("https://example.test/%74oken/secret/live.m3u8")]
    public async Task RejectsRegisteredUrlsThatMayContainSecrets(string url)
    {
        using var fixture = new SettingsFixture();
        await using var service = fixture.Open();
        Assert.Throws<ArgumentException>(() => service.Register("Private", new Uri(url), SourceMode.Disabled));
        Assert.DoesNotContain("secret", await File.ReadAllTextAsync(fixture.SettingsPath));
    }

    [Theory]
    [InlineData("broadcast-A")]
    [InlineData(null)]
    public async Task RestoresTheIntentOfManualStopAndWaitsForANewBroadcast(string? originalId)
    {
        using var fixture = new SettingsFixture();
        var provider = new TestProvider { Status = SourceStatus.Online, BroadcastId = originalId };
        Guid sourceId;
        await using (var service = fixture.Open(provider))
        {
            sourceId = service.Register("Auto", Channel, PollInterval, SourceMode.AutomaticRecording).Id;
            await WaitUntilAsync(() => provider.Resolutions > 0);
            Assert.Null(await service.StopAsync(sourceId).WaitAsync(Deadline));
        }

        string json = await File.ReadAllTextAsync(fixture.SettingsPath);
        Assert.DoesNotContain("temporary-token", json);
        Assert.DoesNotContain("private diagnostic", json);
        Assert.DoesNotContain("broadcast-A", json);

        var restoredProvider = new TestProvider { Status = SourceStatus.Online, BroadcastId = originalId };
        await using var restored = fixture.Open(restoredProvider);
        await WaitUntilAsync(() => restoredProvider.Checks >= 2);
        Assert.Null(Assert.Single(restored.GetSnapshots()).Recording);
        Assert.Equal(0, restoredProvider.Resolutions);

        if (originalId is null)
        {
            restoredProvider.Status = SourceStatus.Unknown;
            await WaitUntilAsync(() => Assert.Single(restored.GetSnapshots()).Source.Observation.Status == SourceStatus.Unknown);
            restoredProvider.Status = SourceStatus.Online;
            int checks = restoredProvider.Checks;
            await WaitUntilAsync(() => restoredProvider.Checks >= checks + 2);
            Assert.Equal(0, restoredProvider.Resolutions);
            restoredProvider.Status = SourceStatus.Offline;
            await WaitUntilAsync(() => Assert.Single(restored.GetSnapshots()).Source.Observation.Status == SourceStatus.Offline);
        }
        else
        {
            restoredProvider.BroadcastId = "broadcast-B";
        }

        restoredProvider.Status = SourceStatus.Online;
        await WaitUntilAsync(() => restoredProvider.Resolutions > 0);
        await restored.StopAsync(sourceId).WaitAsync(Deadline);
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(Deadline);
        while (!condition())
        {
            await Task.Delay(25, deadline.Token);
        }
    }

    private sealed class SettingsFixture : IDisposable
    {
        private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("streamforge-settings-");
        public string DataDirectory => PathFor("data");
        public string SettingsPath => Path.Combine(DataDirectory, "settings.json");
        public ApplicationPreferences Preferences => new() { RecordingDirectory = PathFor("recordings") };

        public string PathFor(string name) => Path.Combine(root.FullName, name);

        public AutomaticRecordingService Open(TestProvider? provider = null, ApplicationPreferences? initial = null) =>
            AutomaticRecordingService.OpenPersistent([provider ?? new TestProvider()], DataDirectory, initial ?? Preferences);

        public void Dispose() => root.Delete(recursive: true);
    }

    private sealed class TestProvider(string id = "fixture") : ISourceProvider
    {
        private int checks;
        private int resolutions;
        private volatile SourceStatus status = SourceStatus.Offline;
        private volatile string? broadcastId;
        public string Id => id;
        public int Checks => Volatile.Read(ref checks);
        public int Resolutions => Volatile.Read(ref resolutions);
        public bool SuspendChecks { get; init; }
        public SourceStatus Status { get => status; set => status = value; }
        public string? BroadcastId { get => broadcastId; set => broadcastId = value; }

        public bool CanHandle(Uri url) => url.IsAbsoluteUri;

        public async Task<SourceObservation> CheckAsync(Uri url, SourceObservation? previous,
            CancellationToken cancellationToken)
        {
            if (previous is { Status: SourceStatus.Online, RecordingUrl: null })
            {
                Interlocked.Increment(ref resolutions);
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }

            Interlocked.Increment(ref checks);
            if (SuspendChecks)
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }

            return new SourceObservation(Status, "private diagnostic")
            {
                BroadcastId = BroadcastId,
                RecordingUrl = Status == SourceStatus.Online ? new Uri("https://example.test/media?token=temporary-token") : null
            };
        }
    }
}
