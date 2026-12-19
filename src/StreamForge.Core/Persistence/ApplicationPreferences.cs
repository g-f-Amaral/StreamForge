using StreamForge.Core.Monitoring;

namespace StreamForge.Core.Persistence;

public sealed record ApplicationPreferences
{
    public string RecordingDirectory { get; init; } = DefaultRecordingDirectory();
    public TimeSpan PollInterval { get; init; } = TimeSpan.FromSeconds(30);
    public RecordingSettings RecordingDefaults { get; init; } = new();
    public string? FFmpegPath { get; init; }
    public string? FFprobePath { get; init; }
    public string? StreamlinkPath { get; init; }

    internal void Validate()
    {
        ValidatePath(RecordingDirectory);
        SourceMonitor.ValidatePollInterval(PollInterval);
        ArgumentNullException.ThrowIfNull(RecordingDefaults);
        RecordingDefaults.Validate(requireExistingDirectory: false);
        if (RecordingDefaults.OutputDirectory is not null)
        {
            ValidatePath(RecordingDefaults.OutputDirectory);
        }

        foreach (string? path in new[] { FFmpegPath, FFprobePath, StreamlinkPath })
        {
            if (path is not null)
            {
                ValidatePath(path);
            }
        }
    }

    internal static void ValidatePath(string path)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        if (!Path.IsPathFullyQualified(path))
        {
            throw new ArgumentException("As configurações persistentes exigem caminhos absolutos.");
        }

        _ = Path.GetFullPath(path);
    }

    private static string DefaultRecordingDirectory()
    {
        string videos = Environment.GetFolderPath(Environment.SpecialFolder.MyVideos);
        return string.IsNullOrWhiteSpace(videos)
            ? Path.Combine(LocalSettingsStore.DefaultDirectory, "Recordings")
            : Path.Combine(videos, "StreamForge");
    }
}
