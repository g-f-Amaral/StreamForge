namespace StreamForge.Core.Monitoring;

public sealed class SourceMonitor : IAsyncDisposable
{
    private static readonly TimeSpan MaxDelay = TimeSpan.FromDays(1);
    private static readonly TimeSpan RestrictedDelay = TimeSpan.FromMinutes(5);

    private readonly object gate = new();
    private readonly Dictionary<Guid, Entry> entries = [];
    private readonly ISourceProvider[] providers;
    private readonly SemaphoreSlim capacity;
    private readonly TimeSpan checkTimeout;
    private readonly TimeProvider clock;
    private Task? shutdown;

    internal event Action<SourceSnapshot>? ObservationUpdated;

    public SourceMonitor(IEnumerable<ISourceProvider> providers, int maxConcurrentChecks = 4,
        TimeSpan? checkTimeout = null, TimeProvider? clock = null)
    {
        ArgumentNullException.ThrowIfNull(providers);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxConcurrentChecks);
        this.providers = providers.ToArray();
        this.checkTimeout = checkTimeout ?? TimeSpan.FromSeconds(15);
        if (this.checkTimeout <= TimeSpan.Zero || this.checkTimeout > MaxDelay)
        {
            throw new ArgumentOutOfRangeException(nameof(checkTimeout));
        }

        capacity = new SemaphoreSlim(maxConcurrentChecks, maxConcurrentChecks);
        this.clock = clock ?? TimeProvider.System;
    }

    public MonitoredSource Register(string name, Uri url, TimeSpan pollInterval, bool enabled = true)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(url);
        if (pollInterval < TimeSpan.FromSeconds(1) || pollInterval > MaxDelay)
        {
            throw new ArgumentOutOfRangeException(nameof(pollInterval), "Use um intervalo entre um segundo e um dia.");
        }

        ISourceProvider provider = providers.FirstOrDefault(candidate => candidate.CanHandle(url))
            ?? throw new ArgumentException("Nenhum provedor reconhece a URL informada.", nameof(url));

        lock (gate)
        {
            ObjectDisposedException.ThrowIf(shutdown is not null, this);
            var source = new MonitoredSource(Guid.NewGuid(), name.Trim(), url, provider.Id, pollInterval);
            var entry = new Entry(source, provider);
            entries.Add(source.Id, entry);
            if (enabled)
            {
                Enable(entry);
            }

            return source;
        }
    }

    public void SetEnabled(Guid id, bool enabled)
    {
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(shutdown is not null, this);
            Entry entry = entries[id];
            if (entry.Snapshot.Enabled == enabled)
            {
                return;
            }

            if (enabled)
            {
                Enable(entry);
            }
            else
            {
                Disable(entry);
            }
        }
    }

    public IReadOnlyList<SourceSnapshot> GetSnapshots()
    {
        lock (gate)
        {
            return entries.Values.Select(entry => entry.Snapshot).ToArray();
        }
    }

    internal ISourceProvider GetProvider(Guid id)
    {
        lock (gate)
        {
            return entries[id].Provider;
        }
    }

    internal bool IsCurrent(SourceSnapshot snapshot)
    {
        lock (gate)
        {
            return ReferenceEquals(entries[snapshot.Source.Id].Snapshot, snapshot);
        }
    }

    public ValueTask DisposeAsync()
    {
        lock (gate)
        {
            if (shutdown is null)
            {
                foreach (Entry entry in entries.Values)
                {
                    Disable(entry);
                }

                shutdown = FinishAsync(entries.Values.Select(entry => entry.Worker).ToArray());
            }

            return new ValueTask(shutdown);
        }
    }

    private async Task FinishAsync(Task[] workers)
    {
        try
        {
            await Task.WhenAll(workers).ConfigureAwait(false);
        }
        finally
        {
            capacity.Dispose();
        }
    }

    private void Enable(Entry entry)
    {
        var run = new Run();
        entry.ActiveRun = run;
        entry.Snapshot = entry.Snapshot with { Enabled = true, Observation = new(SourceStatus.Unknown) };
        entry.Worker = WatchAsync(entry, run, entry.Worker);
    }

    private static void Disable(Entry entry)
    {
        if (entry.ActiveRun is { } run)
        {
            entry.ActiveRun = null;
            run.CancellationTask = run.Stop.CancelAsync();
        }

        entry.Snapshot = entry.Snapshot with
        {
            Enabled = false,
            Observation = entry.Snapshot.Observation with { RecordingUrl = null }
        };
    }

    private async Task WatchAsync(Entry entry, Run run, Task previousWorker)
    {
        // Start work outside the caller's lock and synchronization context.
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        CancellationToken stop = run.Stop.Token;
        try
        {
            await previousWorker.ConfigureAwait(false);
            SourceObservation? previous = null;
            int failures = 0;
            while (!stop.IsCancellationRequested)
            {
                SourceObservation observation = await CheckAsync(entry, previous, stop).ConfigureAwait(false);
                SourceSnapshot snapshot;
                lock (gate)
                {
                    if (entry.ActiveRun != run)
                    {
                        break;
                    }

                    snapshot = entry.Snapshot = entry.Snapshot with
                    {
                        Observation = observation,
                        LastCheckedAt = clock.GetUtcNow(),
                        LastConfirmedStatus = observation.Status == SourceStatus.Unknown
                            ? entry.Snapshot.LastConfirmedStatus : observation.Status
                    };
                }

                ObservationUpdated?.Invoke(snapshot);

                previous = observation;
                failures = observation.Status == SourceStatus.Unknown ? Math.Min(failures + 1, 3) : 0;
                TimeSpan delay = entry.Source.PollInterval * (1 << failures);
                if (observation.Status == SourceStatus.Restricted && delay < RestrictedDelay)
                {
                    delay = RestrictedDelay;
                }

                if (observation.RetryAfter is { } retryAfter && retryAfter > delay)
                {
                    delay = retryAfter;
                }

                while (delay > TimeSpan.Zero)
                {
                    TimeSpan step = delay > MaxDelay ? MaxDelay : delay;
                    await Task.Delay(step, clock, stop).ConfigureAwait(false);
                    delay -= step;
                }
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            // The source was disabled or the monitor closed.
        }
        finally
        {
            lock (gate)
            {
                if (entry.ActiveRun == run)
                {
                    // A failed worker must not leave the source marked as monitored.
                    entry.ActiveRun = null;
                    entry.Snapshot = entry.Snapshot with
                    {
                        Enabled = false,
                        Observation = entry.Snapshot.Observation with { RecordingUrl = null }
                    };
                }
            }

            try
            {
                await run.CancellationTask.ConfigureAwait(false);
            }
            finally
            {
                run.Stop.Dispose();
            }
        }
    }

    private async Task<SourceObservation> CheckAsync(Entry entry, SourceObservation? previous, CancellationToken stop)
    {
        await capacity.WaitAsync(stop).ConfigureAwait(false);
        try
        {
            using var timeout = new CancellationTokenSource(checkTimeout, clock);
            using var check = CancellationTokenSource.CreateLinkedTokenSource(stop, timeout.Token);
            return await entry.Provider.CheckAsync(entry.Source.Url, previous, check.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            return new SourceObservation(SourceStatus.Unknown, "A consulta à fonte excedeu o prazo.");
        }
        catch (Exception)
        {
            return new SourceObservation(SourceStatus.Unknown, "O provedor falhou ao consultar a fonte.");
        }
        finally
        {
            capacity.Release();
        }
    }

    private sealed class Entry(MonitoredSource source, ISourceProvider provider)
    {
        public MonitoredSource Source { get; } = source;
        public ISourceProvider Provider { get; } = provider;
        public SourceSnapshot Snapshot { get; set; } = new(source, false, null, null, new(SourceStatus.Unknown));
        public Run? ActiveRun { get; set; }
        public Task Worker { get; set; } = Task.CompletedTask;
    }

    private sealed class Run
    {
        public CancellationTokenSource Stop { get; } = new();
        public Task CancellationTask { get; set; } = Task.CompletedTask;
    }
}
