namespace StreamForge.Core.Monitoring;

public enum SourceStatus
{
    Unknown,
    Offline,
    Online,
    Scheduled,
    Restricted
}

public sealed record SourceQuality(int? Width, int? Height, long Bandwidth)
{
    public string? Label { get; init; }
    public string? VariantId { get; init; }
    public decimal? FrameRate { get; init; }
    public string? Codecs { get; init; }
}

public sealed record SourceObservation(SourceStatus Status, string? Detail = null)
{
    public string? BroadcastId { get; init; }
    public IReadOnlyList<SourceQuality> Qualities { get; init; } = [];
    public SourceQuality? SelectedQuality { get; init; }
    public Uri? RecordingUrl { get; init; }
    public TimeSpan? RetryAfter { get; init; }
    internal HlsProgress? Manifest { get; init; }
    internal bool MediaNotFound { get; init; }
    internal bool QualityUnavailable { get; init; }
    internal bool IncompatibleMedia { get; init; }
}

internal sealed record HlsProgress(string PlaylistPath, long Sequence, int SegmentCount, string LastSegment,
    DateTimeOffset? LastAdvance, TimeSpan TargetDuration);

public sealed record MonitoredSource(Guid Id, string Name, Uri Url, string ProviderId, TimeSpan PollInterval);

public sealed record SourceSnapshot(MonitoredSource Source, bool Enabled, DateTimeOffset? LastCheckedAt,
    SourceStatus? LastConfirmedStatus, SourceObservation Observation);

public interface ISourceProvider
{
    string Id { get; }
    bool CanHandle(Uri url);
    Task<SourceObservation> CheckAsync(Uri url, SourceObservation? previous, CancellationToken cancellationToken);
}
