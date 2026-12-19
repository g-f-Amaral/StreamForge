namespace StreamForge.Core.Monitoring;

public enum QualityMode
{
    Best,
    Worst,
    Specific,
    MaximumHeight
}

public enum UnavailableQuality
{
    Fail,
    BestBelow,
    Best
}

public enum AfterRecording
{
    ContinueMonitoring,
    DisableSource
}

public sealed record QualityPreference
{
    public QualityMode Mode { get; init; }
    public int? Height { get; init; }
    public string? VariantId { get; init; }
    public UnavailableQuality Fallback { get; init; }

    internal void Validate()
    {
        if (!Enum.IsDefined(Mode) || !Enum.IsDefined(Fallback)
            || ((Mode is QualityMode.Specific or QualityMode.MaximumHeight) != (Height is > 0))
            || (Height is not null && Height <= 0)
            || (VariantId is not null && (Mode != QualityMode.Specific || string.IsNullOrWhiteSpace(VariantId))))
        {
            throw new ArgumentException("A preferência de qualidade é inválida.");
        }
    }

    internal bool AcceptsUnknown => Mode is QualityMode.Best or QualityMode.Worst
        || (Mode == QualityMode.Specific && Fallback == UnavailableQuality.Best);

    // The provider supplies its ranking. Streamlink uses height/fps and preserves its native best/worst aliases.
    internal SourceQuality? Select(IReadOnlyList<SourceQuality> ranked)
    {
        return Mode switch
        {
            QualityMode.Best => ranked.FirstOrDefault(),
            QualityMode.Worst => ranked.LastOrDefault(),
            QualityMode.MaximumHeight => HighestAtMost(ranked, Height!.Value),
            _ => ranked.FirstOrDefault(quality => quality.Height == Height
                    && (VariantId is null || quality.VariantId == VariantId))
                ?? (Fallback switch
                {
                    UnavailableQuality.Best => ranked.FirstOrDefault(),
                    UnavailableQuality.BestBelow => HighestAtMost(ranked, Height!.Value - 1),
                    _ => null
                })
        };
    }

    private static SourceQuality? HighestAtMost(IEnumerable<SourceQuality> qualities, int maximum) =>
        qualities.Where(quality => quality.Height is { } height && height <= maximum)
            .OrderByDescending(quality => quality.Height).FirstOrDefault();

    internal static SourceObservation Unavailable(IReadOnlyList<SourceQuality> qualities) =>
        new(SourceStatus.Unknown, "Nenhuma variante compatível atende à preferência de qualidade.")
        { Qualities = qualities, QualityUnavailable = true };
}

public sealed record RecordingSettings
{
    public QualityPreference Quality { get; init; } = new();
    public string? OutputDirectory { get; init; }
    public RecordingLimits Limits { get; init; } = new();
    public AfterRecording AfterCompletion { get; init; }

    internal RecordingSettings Validate(bool requireExistingDirectory = true)
    {
        ArgumentNullException.ThrowIfNull(Quality);
        ArgumentNullException.ThrowIfNull(Limits);
        Quality.Validate();
        Limits.Validate();
        if (!Enum.IsDefined(AfterCompletion))
        {
            throw new ArgumentOutOfRangeException(nameof(AfterCompletion));
        }

        if (OutputDirectory is null)
        {
            return this;
        }

        string path = Path.GetFullPath(OutputDirectory);
        if (requireExistingDirectory && !Directory.Exists(path))
        {
            throw new DirectoryNotFoundException($"A pasta de gravações não existe: {path}");
        }

        return this with { OutputDirectory = path };
    }
}
