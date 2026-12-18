using StreamForge.Core;
using Xunit;

namespace StreamForge.Tests;

[Collection("FFmpeg processes")]
public sealed class RecordingManagerTests
{
    [Fact]
    public async Task InvalidSourceBecomesAnIndividualFailure()
    {
        await using var manager = new RecordingManager();

        Recording recording = manager.StartRecording("invalid URL", "unused.mkv");
        RecordingSnapshot result = await recording.Completion;

        Assert.Equal(RecordingStatus.Failed, result.Status);
        Assert.Equal(TimeSpan.Zero, result.MediaDuration);
        Assert.NotNull(result.ErrorMessage);
        Assert.Empty(manager.GetActiveRecordings());
    }

    [FFmpegIntegrationFact]
    public async Task LiveRecordingsProgressIndependentlyThroughFailureAndShutdown()
    {
        await using var firstSource = await HlsTestSource.StartAsync();
        await using var secondSource = await HlsTestSource.StartAsync();
        await using var manager = new RecordingManager();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        Recording first = manager.StartRecording(firstSource.Url("live.m3u8"), firstSource.Destination("first.mkv"));
        Recording second = manager.StartRecording(secondSource.Url("live.m3u8"), secondSource.Destination("second.mkv"));
        Assert.NotEqual(first.Id, second.Id);
        await Task.WhenAll(WaitForProgressAsync(first, firstSource, TimeSpan.Zero, deadline.Token),
            WaitForProgressAsync(second, secondSource, TimeSpan.Zero, deadline.Token));
        Assert.Equal(2, manager.GetActiveRecordings().Count);

        Recording failed = manager.StartRecording(secondSource.Url("missing.m3u8"), secondSource.Destination("failed.mkv"));
        RecordingSnapshot failure;
        try
        {
            failure = await failed.Completion.WaitAsync(deadline.Token);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested)
        {
            throw new TimeoutException($"The missing stream did not exit. State: {failed.GetSnapshot()}. HTTP requests: {secondSource.RequestSummary()}");
        }
        Assert.Equal(RecordingStatus.Failed, failure.Status);
        Assert.Contains("HTTP 404", failure.ErrorMessage);
        Assert.Equal(RecordingStatus.Recording, first.GetSnapshot().Status);
        TimeSpan secondDuration = second.GetSnapshot().MediaDuration;

        Task<RecordingSnapshot> firstStop = first.StopAsync();
        Assert.Same(firstStop, first.StopAsync());
        RecordingSnapshot stopped = await firstStop.WaitAsync(deadline.Token);
        Assert.Equal(RecordingStatus.Stopped, stopped.Status);
        Assert.Equal(stopped, first.GetSnapshot());
        await WaitForProgressAsync(second, secondSource, secondDuration, deadline.Token);
        Assert.Same(second, Assert.Single(manager.GetActiveRecordings()));

        Recording third = manager.StartRecording(firstSource.Url("live.m3u8"), firstSource.Destination("third.mkv"));
        await WaitForProgressAsync(third, firstSource, TimeSpan.Zero, deadline.Token);
        Assert.Equal(2, manager.GetActiveRecordings().Count);

        Task shutdown = manager.DisposeAsync().AsTask();
        Assert.Same(shutdown, manager.DisposeAsync().AsTask());
        await shutdown.WaitAsync(deadline.Token);

        Assert.Equal(RecordingStatus.Stopped, (await second.Completion).Status);
        Assert.Equal(RecordingStatus.Stopped, (await third.Completion).Status);
        Assert.Empty(manager.GetActiveRecordings());
        Assert.Throws<ObjectDisposedException>(() => manager.StartRecording(firstSource.Url("live.m3u8"), "unused.mkv"));
        await FFmpegRecorderIntegrationTests.AssertPlayableAsync(first.OutputPath);
        await FFmpegRecorderIntegrationTests.AssertPlayableAsync(second.OutputPath);
        await FFmpegRecorderIntegrationTests.AssertPlayableAsync(third.OutputPath);
    }

    [FFmpegIntegrationFact]
    public async Task FinishedSourceReportsFinalMediaDuration()
    {
        await using var source = await HlsTestSource.StartAsync();
        await using var manager = new RecordingManager();
        Recording recording = manager.StartRecording(source.Url("vod.m3u8"), source.Destination("finished.mkv"));

        RecordingSnapshot result = await recording.Completion.WaitAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(RecordingStatus.Completed, result.Status);
        Assert.True(result.Elapsed > TimeSpan.Zero);
        Assert.True(result.MediaDuration >= TimeSpan.FromSeconds(17), $"Media duration was {result.MediaDuration}.");
        Assert.Null(result.ErrorMessage);
        Assert.Empty(manager.GetActiveRecordings());
    }

    private static async Task WaitForProgressAsync(Recording recording, HlsTestSource source, TimeSpan previous,
        CancellationToken deadline)
    {
        while (!deadline.IsCancellationRequested)
        {
            RecordingSnapshot snapshot = recording.GetSnapshot();
            if (snapshot.Status == RecordingStatus.Recording && snapshot.MediaDuration > previous)
            {
                return;
            }

            Assert.False(recording.Completion.IsCompleted, snapshot.ErrorMessage ?? $"Recording ended in {snapshot.Status}.");
            await Task.Delay(50);
        }

        Assert.Fail($"No recording progress after {previous}. State: {recording.GetSnapshot()}. HTTP requests: {source.RequestSummary()}");
    }
}
