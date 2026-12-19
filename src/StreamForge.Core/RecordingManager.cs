namespace StreamForge.Core;

public sealed class RecordingManager : IAsyncDisposable
{
    private readonly object gate = new();
    private readonly HashSet<Recording> activeRecordings = [];
    private readonly FFmpegRecorder recorder;
    private Task? shutdown;

    public RecordingManager(FFmpegRecorder? recorder = null)
    {
        this.recorder = recorder ?? new FFmpegRecorder();
    }

    public Recording StartRecording(string sourceUrl, string outputPath) => StartRecording(sourceUrl, outputPath, new());

    public Recording StartRecording(string sourceUrl, string outputPath, RecordingLimits limits)
    {
        ArgumentNullException.ThrowIfNull(limits);
        limits.Validate();
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(shutdown is not null, this);
            var recording = new Recording(outputPath);
            activeRecordings.Add(recording);
            _ = RunAsync(recording, sourceUrl, limits);
            return recording;
        }
    }

    public IReadOnlyList<Recording> GetActiveRecordings()
    {
        lock (gate)
        {
            return activeRecordings.Where(recording => !recording.Completion.IsCompleted).ToArray();
        }
    }

    public ValueTask DisposeAsync()
    {
        lock (gate)
        {
            shutdown ??= Task.WhenAll(activeRecordings.ToArray().Select(recording => recording.StopAsync()));
            return new ValueTask(shutdown);
        }
    }

    private async Task RunAsync(Recording recording, string sourceUrl, RecordingLimits limits)
    {
        string? error = null;
        try
        {
            await recorder.RecordAsync(sourceUrl, recording.OutputPath, recording.ReportProgress, recording.StopToken,
                limits, recording.ReportFiles)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (recording.StopToken.IsCancellationRequested)
        {
            // The stop was requested before FFmpeg started.
        }
        catch (Exception exception)
        {
            error = exception.Message;
        }

        await recording.CompleteAsync(error).ConfigureAwait(false);

        lock (gate)
        {
            activeRecordings.Remove(recording);
        }
    }
}
