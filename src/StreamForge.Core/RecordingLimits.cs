using System.Globalization;

namespace StreamForge.Core;

public sealed record RecordingLimits
{
    public TimeSpan? MaximumDuration { get; init; }
    public TimeSpan? SegmentDuration { get; init; }

    internal void Validate()
    {
        ValidateDuration(MaximumDuration, nameof(MaximumDuration));
        ValidateDuration(SegmentDuration, nameof(SegmentDuration));
    }

    private static void ValidateDuration(TimeSpan? duration, string name)
    {
        if (duration is { Ticks: < TimeSpan.TicksPerMicrosecond })
        {
            throw new ArgumentOutOfRangeException(name, "Informe uma duração positiva de pelo menos um microssegundo.");
        }
    }

    internal static string Seconds(TimeSpan duration) =>
        (duration.Ticks / (decimal)TimeSpan.TicksPerSecond).ToString("0.000000", CultureInfo.InvariantCulture);
}
