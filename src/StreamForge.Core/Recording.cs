using System.Diagnostics;

namespace StreamForge.Core;

public enum RecordingStatus
{
    Starting,
    Recording,
    Stopping,
    Completed,
    Stopped,
    Failed
}

public sealed record RecordingSnapshot(RecordingStatus Status, TimeSpan Elapsed, TimeSpan MediaDuration,
    string? ErrorMessage)
{
    public IReadOnlyList<string> OutputFiles { get; init; } = [];
    public IReadOnlyList<string> PartialFiles { get; init; } = [];
}

public sealed class Recording
{
    private readonly object gate = new();
    private readonly CancellationTokenSource stop = new();
    private readonly Stopwatch elapsed = Stopwatch.StartNew();
    private readonly TaskCompletionSource<RecordingSnapshot> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private RecordingStatus status = RecordingStatus.Starting;
    private TimeSpan mediaDuration;
    private string? errorMessage;
    private Task? stopRequest;
    private IReadOnlyList<string> outputFiles = [];
    private IReadOnlyList<string> partialFiles = [];

    internal Recording(string outputPath)
    {
        OutputPath = outputPath;
    }

    public Guid Id { get; } = Guid.NewGuid();

    public string OutputPath { get; }

    public Task<RecordingSnapshot> Completion => completion.Task;

    internal CancellationToken StopToken => stop.Token;

    public RecordingSnapshot GetSnapshot()
    {
        lock (gate)
        {
            return new RecordingSnapshot(status, elapsed.Elapsed, mediaDuration, errorMessage)
                { OutputFiles = outputFiles, PartialFiles = partialFiles };
        }
    }

    /// <summary>Requests a graceful stop and returns the final state once the recorder has exited.</summary>
    public Task<RecordingSnapshot> StopAsync()
    {
        lock (gate)
        {
            if (status is RecordingStatus.Starting or RecordingStatus.Recording)
            {
                status = RecordingStatus.Stopping;
                stopRequest = stop.CancelAsync();
            }

            return Completion;
        }
    }

    internal void ReportProgress(TimeSpan timestamp)
    {
        lock (gate)
        {
            if (status == RecordingStatus.Starting)
            {
                status = RecordingStatus.Recording;
            }

            if (timestamp > mediaDuration)
            {
                mediaDuration = timestamp;
            }
        }
    }

    internal void ReportFiles(string[] completed, string[] partial)
    {
        lock (gate)
        {
            outputFiles = Array.AsReadOnly(completed);
            partialFiles = Array.AsReadOnly(partial);
        }
    }

    internal async Task CompleteAsync(string? error)
    {
        Task? pendingStop;
        lock (gate)
        {
            errorMessage = error;
            if (error is not null)
            {
                status = RecordingStatus.Failed;
            }
            else
            {
                status = status == RecordingStatus.Stopping ? RecordingStatus.Stopped : RecordingStatus.Completed;
            }

            elapsed.Stop();
            pendingStop = stopRequest;
        }

        if (pendingStop is not null)
        {
            await pendingStop.ConfigureAwait(false);
        }

        stop.Dispose();
        completion.SetResult(GetSnapshot());
    }
}
