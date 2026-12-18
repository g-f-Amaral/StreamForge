using System.Threading.Channels;
using StreamForge.Core.Monitoring;
using Xunit;

namespace StreamForge.Tests;

public sealed class SourceMonitorTests
{
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task MonitorsMultipleHlsSourcesAndPreservesConfirmedStateOnHttpFailure()
    {
        await using var source = await HlsTestSource.StartAsync(generateMedia: false);
        source.SetResponse("first.m3u8", HlsSourceProviderTests.Media(1));
        source.SetResponse("second.m3u8", HlsSourceProviderTests.Media(2) + "#EXT-X-ENDLIST\n");
        await using var monitor = new SourceMonitor([new HlsSourceProvider()], maxConcurrentChecks: 2);
        MonitoredSource first = monitor.Register("Live", new Uri(source.Url("first.m3u8")), Interval);
        MonitoredSource second = monitor.Register("Ended", new Uri(source.Url("second.m3u8")), Interval);

        await HlsSourceProviderTests.WaitUntilAsync(() => monitor.GetSnapshots().All(snapshot => snapshot.LastCheckedAt is not null));
        Assert.Equal(SourceStatus.Unknown, Snapshot(first).Observation.Status);
        Assert.Equal(SourceStatus.Offline, Snapshot(second).LastConfirmedStatus);
        source.SetResponse("first.m3u8", HlsSourceProviderTests.Media(2));

        await HlsSourceProviderTests.WaitUntilAsync(() => Snapshot(first).Observation.Status == SourceStatus.Online);
        source.SetResponse("first.m3u8", "", "503 Service Unavailable", retryAfter: 40);
        await HlsSourceProviderTests.WaitUntilAsync(() => Snapshot(first).Observation.Status == SourceStatus.Unknown);

        SourceSnapshot degraded = Snapshot(first);
        Assert.Equal(SourceStatus.Online, degraded.LastConfirmedStatus);
        Assert.Equal(TimeSpan.FromSeconds(40), degraded.Observation.RetryAfter);
        Assert.Null(degraded.Observation.RecordingUrl);
        Assert.Equal(SourceStatus.Offline, Snapshot(second).Observation.Status);

        SourceSnapshot Snapshot(MonitoredSource tracked) => monitor.GetSnapshots().Single(snapshot => snapshot.Source.Id == tracked.Id);
    }

    [Fact]
    public async Task ReenablingASourceWaitsForItsPreviousCheckToExit()
    {
        var provider = new ControlledProvider();
        await using var monitor = new SourceMonitor([provider], maxConcurrentChecks: 2);
        MonitoredSource source = monitor.Register("Source", new Uri("https://example.invalid/media"), Interval);
        try
        {
            Probe first = await provider.NextAsync();
            monitor.SetEnabled(source.Id, false);
            await first.Canceled.Task.WaitAsync(TestTimeout);
            Assert.False(Assert.Single(monitor.GetSnapshots()).Enabled);

            monitor.SetEnabled(source.Id, true);
            Assert.Equal(1, provider.ActiveChecks);
            first.AllowExit.TrySetResult();
            Probe next = await provider.NextAsync();

            Assert.NotSame(first, next);
            Assert.Equal(1, provider.ActiveChecks);
            Assert.Equal(1, provider.PeakChecks);
        }
        finally
        {
            provider.AllowAllToExit.TrySetResult();
        }
    }

    [Fact]
    public async Task LimitsConcurrentChecksAndWaitsForCancellationCleanupOnClose()
    {
        var provider = new ControlledProvider();
        await using var monitor = new SourceMonitor([provider], maxConcurrentChecks: 1);
        try
        {
            MonitoredSource first = monitor.Register("First", new Uri("https://example.invalid/first"), Interval);
            Probe firstProbe = await provider.NextAsync();
            MonitoredSource second = monitor.Register("Second", new Uri("https://example.invalid/second"), Interval);

            monitor.SetEnabled(first.Id, false);
            await firstProbe.Canceled.Task.WaitAsync(TestTimeout);
            Assert.Equal(1, provider.ActiveChecks);
            firstProbe.AllowExit.TrySetResult();
            Probe secondProbe = await provider.NextAsync();
            Assert.Equal(second.Url, secondProbe.Url);
            Assert.Equal(1, provider.PeakChecks);

            Task closing = monitor.DisposeAsync().AsTask();
            await secondProbe.Canceled.Task.WaitAsync(TestTimeout);
            Assert.False(closing.IsCompleted);
            secondProbe.AllowExit.TrySetResult();
            await closing.WaitAsync(TestTimeout);

            Assert.Equal(0, provider.ActiveChecks);
            Assert.All(monitor.GetSnapshots(), snapshot => Assert.False(snapshot.Enabled));
            Assert.Throws<ObjectDisposedException>(() => monitor.SetEnabled(second.Id, true));
        }
        finally
        {
            provider.AllowAllToExit.TrySetResult();
        }
    }

    [Fact]
    public async Task HonorsRetryAfterWhenSchedulingTheNextCheck()
    {
        var clock = new ObservedClock();
        await using var source = await HlsTestSource.StartAsync(generateMedia: false);
        source.SetResponse("busy.m3u8", "", "429 Too Many Requests", retryAfter: 60);
        await using var monitor = new SourceMonitor([new HlsSourceProvider()], clock: clock);
        monitor.Register("Busy", new Uri(source.Url("busy.m3u8")), Interval);

        TimeSpan delay = await clock.RetryScheduled.Task.WaitAsync(TestTimeout);

        Assert.Equal(TimeSpan.FromMinutes(1), delay);
        Assert.Equal(SourceStatus.Unknown, Assert.Single(monitor.GetSnapshots()).Observation.Status);
        Assert.Equal("busy.m3u8=1", source.RequestSummary());
    }

    private sealed class ObservedClock : TimeProvider
    {
        public TaskCompletionSource<TimeSpan> RetryScheduled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            if (dueTime > TimeSpan.FromSeconds(15))
            {
                RetryScheduled.TrySetResult(dueTime);
            }

            return base.CreateTimer(callback, state, dueTime, period);
        }
    }

    private sealed class Probe(Uri url)
    {
        public Uri Url { get; } = url;
        public TaskCompletionSource Canceled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource AllowExit { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class ControlledProvider : ISourceProvider
    {
        private readonly Channel<Probe> probes = Channel.CreateUnbounded<Probe>();
        private int active;
        private int peak;

        public string Id => "controlled";
        public int ActiveChecks => Volatile.Read(ref active);
        public int PeakChecks => Volatile.Read(ref peak);
        public TaskCompletionSource AllowAllToExit { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool CanHandle(Uri url) => true;

        public async Task<SourceObservation> CheckAsync(Uri url, SourceObservation? previous, CancellationToken cancellationToken)
        {
            int count = Interlocked.Increment(ref active);
            int observed = Volatile.Read(ref peak);
            while (count > observed)
            {
                int next = Interlocked.CompareExchange(ref peak, count, observed);
                if (next == observed)
                {
                    break;
                }

                observed = next;
            }

            var probe = new Probe(url);
            probes.Writer.TryWrite(probe);
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                throw new InvalidOperationException("Expected cancellation.");
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                probe.Canceled.TrySetResult();
                await Task.WhenAny(probe.AllowExit.Task, AllowAllToExit.Task);
                throw;
            }
            finally
            {
                Interlocked.Decrement(ref active);
            }
        }

        public Task<Probe> NextAsync() => probes.Reader.ReadAsync().AsTask().WaitAsync(TestTimeout);
    }
}
