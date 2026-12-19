using System.Globalization;
using StreamForge.Core.Persistence;

namespace StreamForge.Core.Monitoring;

public enum SourceMode
{
    Disabled,
    Monitoring,
    AutomaticRecording
}

public enum AutomaticRecordingFailure
{
    ResolutionFailed,
    MediaUnavailable,
    IncompatibleMedia,
    Restricted,
    RecorderFailed,
    QualityUnavailable,
    PersistenceFailed
}

public sealed record AutomaticSourceSnapshot(SourceSnapshot Source, SourceMode Mode, bool Resolving,
    Recording? Recording, RecordingSnapshot? LastRecording, AutomaticRecordingFailure? Failure)
{
    public RecordingSettings Settings { get; init; } = new();
    public SourceQuality? SelectedQuality { get; init; }
}

/// <summary>Coordinates source monitoring and recording, and owns both services for shutdown.</summary>
public sealed partial class AutomaticRecordingService : IAsyncDisposable
{
    private const int MaxResolutionFailures = 3;
    private static readonly TimeSpan ResolutionTimeout = TimeSpan.FromSeconds(20);

    private readonly object gate = new();
    private readonly Dictionary<Guid, Entry> entries = [];
    private readonly SourceMonitor monitor;
    private readonly RecordingManager recorder;
    private readonly StreamlinkSourceProvider? streamlink;
    private readonly string directory;
    private readonly TimeProvider clock;
    private readonly SemaphoreSlim resolutionCapacity;
    private Task? shutdown;

    public AutomaticRecordingService(IEnumerable<ISourceProvider> providers, string outputDirectory,
        RecordingManager? recorder = null, StreamlinkSourceProvider? streamlink = null,
        int maxConcurrentResolutions = 4, TimeProvider? clock = null)
        : this(providers, outputDirectory, recorder, streamlink, true, maxConcurrentResolutions, clock)
    {
    }

    private AutomaticRecordingService(IEnumerable<ISourceProvider> providers, string outputDirectory,
        RecordingManager? recorder, StreamlinkSourceProvider? streamlink, bool requireExistingDirectory,
        int maxConcurrentResolutions = 4, TimeProvider? clock = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(outputDirectory);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxConcurrentResolutions);
        directory = Path.GetFullPath(outputDirectory);
        if (requireExistingDirectory && !Directory.Exists(directory))
        {
            throw new DirectoryNotFoundException("A pasta de gravações não existe.");
        }

        this.clock = clock ?? TimeProvider.System;
        monitor = new SourceMonitor(providers, clock: this.clock);
        monitor.ObservationUpdated += Observe;
        this.recorder = recorder ?? new RecordingManager();
        this.streamlink = streamlink;
        resolutionCapacity = new SemaphoreSlim(maxConcurrentResolutions, maxConcurrentResolutions);
    }

    public MonitoredSource Register(string name, Uri url, TimeSpan pollInterval, SourceMode mode = SourceMode.Monitoring) =>
        RegisterCore(name, url, pollInterval, mode, null);

    public MonitoredSource Register(string name, Uri url, SourceMode mode = SourceMode.Monitoring) =>
        RegisterCore(name, url, null, mode, null);

    public MonitoredSource Register(string name, Uri url, TimeSpan pollInterval, SourceMode mode, RecordingSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        return RegisterCore(name, url, pollInterval, mode, settings);
    }

    private MonitoredSource RegisterCore(string name, Uri url, TimeSpan? pollInterval, SourceMode mode,
        RecordingSettings? settings)
    {
        ValidateMode(mode);
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(shutdown is not null, this);
            settings ??= preferences?.RecordingDefaults ?? new();
            if (preferences is { } defaults)
            {
                SavedSettings.ValidateRegistrationUrl(url);
                settings = settings with { OutputDirectory = settings.OutputDirectory ?? defaults.RecordingDirectory };
                ApplicationPreferences.ValidatePath(settings.OutputDirectory);
            }

            settings = settings.Validate(requireExistingDirectory: store is null);
            var (source, provider) = monitor.PrepareSource(name, url,
                pollInterval ?? preferences?.PollInterval ?? TimeSpan.FromSeconds(30));
            var entry = new Entry(source, provider, mode, settings);
            SaveSettings(changed: entry.Save());
            AddEntry(entry);
            return source;
        }
    }

    public void SetRecordingSettings(Guid sourceId, RecordingSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(shutdown is not null, this);
            Entry entry = entries[sourceId];
            if (preferences is not null)
            {
                settings = settings with { OutputDirectory = settings.OutputDirectory ?? entry.Settings.OutputDirectory };
                ApplicationPreferences.ValidatePath(settings.OutputDirectory!);
            }

            settings = settings.Validate(requireExistingDirectory: store is null);
            SaveSettings(changed: entry.Save() with { Settings = settings });
            entry.Settings = settings;
            entry.Pending?.Cancel();
            if (entry.Failure == AutomaticRecordingFailure.QualityUnavailable && entry.Broadcast is { } broadcast)
            {
                broadcast.Handled = false;
                broadcast.Failures = 0;
                broadcast.RetryAt = default;
            }

            TryStartAutomatic(entry);
        }
    }

    public void SetMode(Guid sourceId, SourceMode mode)
    {
        ValidateMode(mode);
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(shutdown is not null, this);
            Entry entry = entries[sourceId];
            RefreshRecording(entry);
            if (entry.Mode == mode)
            {
                return;
            }

            SaveSettings(changed: entry.Save() with { Mode = mode });
            entry.Mode = mode;
            monitor.SetEnabled(sourceId, mode != SourceMode.Disabled);
            if (entry.Pending is { } pending && (mode == SourceMode.Disabled
                || (pending.Automatic && mode != SourceMode.AutomaticRecording)))
            {
                pending.Cancel();
            }

            TryStartAutomatic(entry);
        }
    }

    public IReadOnlyList<AutomaticSourceSnapshot> GetSnapshots()
    {
        lock (gate)
        {
            foreach (Entry entry in entries.Values)
            {
                RefreshRecording(entry);
            }

            return monitor.GetSnapshots().Select(snapshot =>
            {
                Entry entry = entries[snapshot.Source.Id];
                return new AutomaticSourceSnapshot(snapshot, entry.Mode, entry.Pending is not null,
                    entry.Recording, entry.LastRecording, entry.Failure)
                { Settings = entry.Settings, SelectedQuality = entry.SelectedQuality };
            }).ToArray();
        }
    }

    /// <summary>Explicitly starts a currently online source, including a previously stopped broadcast.</summary>
    public Task<Recording?> StartManualAsync(Guid sourceId, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(shutdown is not null, this);
            Entry entry = entries[sourceId];
            RefreshRecording(entry);
            return CanStart(entry) && entry.Broadcast is { } broadcast && entry.Observed is { } observed
                ? StartResolution(entry, broadcast, observed.Observation, automatic: false, cancellationToken)
                : Task.FromResult<Recording?>(null);
        }
    }

    /// <summary>Stops the session or cancels the pending start, suppressing automatic starts for that broadcast.</summary>
    public async Task<RecordingSnapshot?> StopAsync(Guid sourceId)
    {
        Task<RecordingSnapshot>? stopping = null;
        Task<Recording?>? resolving = null;
        lock (gate)
        {
            Entry entry = entries[sourceId];
            RefreshRecording(entry);
            if (entry.Recording is { } recording)
            {
                stopping = recording.StopAsync();
            }
            else if (entry.Pending is { } pending)
            {
                ClaimBroadcast(entry, pending.Broadcast, stopping: true);
                pending.Cancel();
                resolving = entry.Worker;
            }
        }

        if (resolving is not null)
        {
            await resolving.ConfigureAwait(false);
        }

        return stopping is null ? null : await stopping.ConfigureAwait(false);
    }

    public ValueTask DisposeAsync()
    {
        lock (gate)
        {
            if (shutdown is null)
            {
                monitor.ObservationUpdated -= Observe;
                foreach (Entry entry in entries.Values)
                {
                    entry.Pending?.Cancel();
                }

                shutdown = FinishAsync(entries.Values.Select(entry => entry.Worker).ToArray());
            }

            return new ValueTask(shutdown);
        }
    }

    private async Task FinishAsync(Task<Recording?>[] workers)
    {
        try
        {
            await Task.WhenAll(monitor.DisposeAsync().AsTask(), Task.WhenAll(workers)).ConfigureAwait(false);
        }
        finally
        {
            resolutionCapacity.Dispose();
            try
            {
                await recorder.DisposeAsync().ConfigureAwait(false);
                await Task.WhenAll(entries.Values.Select(entry => entry.RecordingWatcher)).ConfigureAwait(false);
                lock (gate)
                {
                    if (persistenceDirty)
                    {
                        SaveSettings();
                    }
                }
            }
            finally
            {
                store?.Dispose();
            }
        }
    }

    private void Observe(SourceSnapshot snapshot)
    {
        lock (gate)
        {
            if (shutdown is not null || !monitor.IsCurrent(snapshot))
            {
                return;
            }

            Entry entry = entries[snapshot.Source.Id];
            entry.Observed = snapshot;
            RefreshRecording(entry);
            if (snapshot.Observation.Status == SourceStatus.Offline)
            {
                entry.Broadcast = null;
                entry.AwaitingIdentity = false;
                if (entry.WaitForOffline && SaveRuntimeChange(entry.Save() with { WaitForOffline = false }))
                {
                    entry.WaitForOffline = false;
                }

                entry.Failure = null;
                entry.Pending?.Cancel();
            }
            else if (snapshot.Observation.Status == SourceStatus.Restricted)
            {
                entry.Failure = AutomaticRecordingFailure.Restricted;
                if (entry.Broadcast is { } restricted)
                {
                    restricted.Handled = true;
                    restricted.Probe = null;
                }

                entry.Pending?.Cancel();
            }
            else if (snapshot.Observation.Status == SourceStatus.Online)
            {
                Broadcast? broadcast = TrackBroadcast(entry, snapshot.Observation.BroadcastId);
                if (entry.Broadcast != broadcast)
                {
                    entry.Broadcast = broadcast;
                    entry.Failure = null;
                    entry.Pending?.Cancel();
                }

                TryStartAutomatic(entry);
            }
        }
    }

    private static Broadcast? TrackBroadcast(Entry entry, string? id)
    {
        if (string.IsNullOrWhiteSpace(id))
        {
            return entry.Broadcast ?? (entry.IdentifiedBroadcasts.Count == 0 ? new Broadcast() : null);
        }

        if (entry.IdentifiedBroadcasts.TryGetValue(id, out Broadcast? known))
        {
            return known;
        }

        // An identifier arriving late must inherit any stop or start already recorded in this online period.
        Broadcast broadcast = entry.Broadcast is { Id: null } current ? current : new Broadcast();
        broadcast.Id = id;
        entry.IdentifiedBroadcasts.Add(id, broadcast);
        return broadcast;
    }

    private void TryStartAutomatic(Entry entry)
    {
        RefreshRecording(entry);
        if (entry.Mode == SourceMode.AutomaticRecording && CanStart(entry)
            && entry.Broadcast is { Handled: false } broadcast && !SuppressRestoredBroadcast(entry, broadcast.Id)
            && entry.Observed is { } observed
            && broadcast.RetryAt <= clock.GetUtcNow())
        {
            StartResolution(entry, broadcast, observed.Observation, automatic: true, CancellationToken.None);
        }
    }

    private bool CanStart(Entry entry) => entry.Mode != SourceMode.Disabled
        && entry.Pending is null && entry.Recording is null
        && entry.Observed is { Enabled: true, Observation.Status: SourceStatus.Online } observed && monitor.IsCurrent(observed);

    private Task<Recording?> StartResolution(Entry entry, Broadcast broadcast, SourceObservation observation,
        bool automatic, CancellationToken cancellationToken)
    {
        var pending = new Resolution(broadcast, automatic, cancellationToken, entry.Settings);
        entry.Pending = pending;
        entry.Failure = null;
        entry.Worker = ResolveAndStartAsync(entry, pending, observation, broadcast.Id);
        return entry.Worker;
    }

    private async Task<Recording?> ResolveAndStartAsync(Entry entry, Resolution pending, SourceObservation observation,
        string? expectedId)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        try
        {
            SourceObservation resolved = await ResolveAsync(entry, pending, observation, expectedId).ConfigureAwait(false);
            lock (gate)
            {
                if (shutdown is not null || pending.Stop.IsCancellationRequested || entry.Broadcast != pending.Broadcast
                    || entry.Observed is not { Enabled: true, Observation.Status: SourceStatus.Online } current
                    || !monitor.IsCurrent(current) || entry.Mode == SourceMode.Disabled
                    || (pending.Automatic && entry.Mode != SourceMode.AutomaticRecording))
                {
                    return null;
                }

                if (resolved.Status != SourceStatus.Online || !IsRecordingUrl(resolved.RecordingUrl)
                    || (expectedId is not null && resolved.BroadcastId is not null && resolved.BroadcastId != expectedId))
                {
                    SetResolutionFailure(entry, pending, resolved);
                    return null;
                }

                if (!ClaimBroadcast(entry, pending.Broadcast))
                {
                    entry.Failure = AutomaticRecordingFailure.PersistenceFailed;
                    pending.Broadcast.RetryAt = clock.GetUtcNow() + entry.Source.PollInterval;
                    return null;
                }

                pending.Broadcast.Probe = null;
                try
                {
                    Recording recording = recorder.StartRecording(resolved.RecordingUrl!.AbsoluteUri,
                        CreateOutputPath(entry.Source, pending.Settings), pending.Settings.Limits);
                    entry.Recording = recording;
                    entry.AfterSession = pending.Settings.AfterCompletion;
                    entry.SelectedQuality = resolved.SelectedQuality;
                    entry.RecordingWatcher = WatchCompletionAsync(entry, recording);
                    return recording;
                }
                catch (ObjectDisposedException)
                {
                    entry.Failure = AutomaticRecordingFailure.RecorderFailed;
                    return null;
                }
            }
        }
        catch (OperationCanceledException) when (pending.Stop.IsCancellationRequested)
        {
            return null;
        }
        finally
        {
            Task cancellation;
            lock (gate)
            {
                pending.Finishing = true;
                cancellation = pending.CancellationTask;
            }

            try
            {
                await cancellation.ConfigureAwait(false);
            }
            finally
            {
                pending.Stop.Dispose();
                lock (gate)
                {
                    entry.Pending = null;
                }
            }
        }
    }

    private async Task<SourceObservation> ResolveAsync(Entry entry, Resolution pending, SourceObservation observation,
        string? expectedId)
    {
        CancellationToken stop = pending.Stop.Token;
        await resolutionCapacity.WaitAsync(stop).ConfigureAwait(false);
        try
        {
            using var timeout = new CancellationTokenSource(ResolutionTimeout, clock);
            using var check = CancellationTokenSource.CreateLinkedTokenSource(stop, timeout.Token);
            if (entry.Provider is TwitchHelixProvider)
            {
                if (streamlink is null)
                {
                    return new SourceObservation(SourceStatus.Unknown) { IncompatibleMedia = true };
                }

                SourceObservation media = await ProbeVariantAsync(pending, pending.Probe,
                    (prior, token) => streamlink.CheckAsync(entry.Source.Url, prior, pending.Settings.Quality, token),
                    check.Token).ConfigureAwait(false);
                if (media.Status != SourceStatus.Online || media.RecordingUrl is null)
                {
                    return media;
                }

                SourceObservation broadcast = await entry.Provider.CheckAsync(entry.Source.Url, observation, check.Token)
                    .ConfigureAwait(false);
                if (broadcast.Status != SourceStatus.Online)
                {
                    return broadcast with { RecordingUrl = null };
                }

                return broadcast.BroadcastId == expectedId ? media with { BroadcastId = broadcast.BroadcastId }
                    : new SourceObservation(SourceStatus.Unknown);
            }

            SourceObservation previous = observation with { RecordingUrl = null };
            if (entry.Provider is HlsSourceProvider hls)
            {
                return await ProbeVariantAsync(pending, pending.Probe ?? previous,
                    (prior, token) => hls.CheckAsync(entry.Source.Url, prior, pending.Settings.Quality, token),
                    check.Token).ConfigureAwait(false);
            }

            if (entry.Provider is StreamlinkSourceProvider directStreamlink)
            {
                return await ProbeVariantAsync(pending, pending.Probe ?? previous,
                    (prior, token) => directStreamlink.CheckAsync(entry.Source.Url, prior, pending.Settings.Quality, token),
                    check.Token).ConfigureAwait(false);
            }

            if (!pending.Settings.Quality.AcceptsUnknown)
            {
                return QualityPreference.Unavailable(observation.Qualities);
            }

            // Obtain a fresh recording URL from providers without configurable variants.
            return await entry.Provider.CheckAsync(entry.Source.Url, previous, check.Token)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception)
        {
            return new SourceObservation(SourceStatus.Unknown);
        }
        finally
        {
            resolutionCapacity.Release();
        }
    }

    private async Task<SourceObservation> ProbeVariantAsync(Resolution pending, SourceObservation? previous,
        Func<SourceObservation?, CancellationToken, Task<SourceObservation>> check, CancellationToken cancellationToken)
    {
        SourceObservation observation = await check(previous, cancellationToken).ConfigureAwait(false);
        // Automatic retries reuse this observation at the next eligible poll. A manual start can
        // wait for the selected playlist to advance, under the same resolution deadline.
        while (!pending.Automatic && observation is { Status: SourceStatus.Unknown, Manifest: { } manifest })
        {
            TimeSpan delay = observation.RetryAfter ?? manifest.TargetDuration;
            await Task.Delay(delay, clock, cancellationToken).ConfigureAwait(false);
            observation = await check(observation, cancellationToken).ConfigureAwait(false);
        }

        return observation;
    }

    private void SetResolutionFailure(Entry entry, Resolution pending, SourceObservation resolved)
    {
        AutomaticRecordingFailure failure = resolved.Status switch
        {
            SourceStatus.Restricted => AutomaticRecordingFailure.Restricted,
            _ when resolved.QualityUnavailable => AutomaticRecordingFailure.QualityUnavailable,
            _ when resolved.MediaNotFound => AutomaticRecordingFailure.MediaUnavailable,
            SourceStatus.Offline => AutomaticRecordingFailure.MediaUnavailable,
            _ when resolved.IncompatibleMedia || (resolved.Status == SourceStatus.Online && !IsRecordingUrl(resolved.RecordingUrl))
                => AutomaticRecordingFailure.IncompatibleMedia,
            _ => AutomaticRecordingFailure.ResolutionFailed
        };
        entry.Failure = failure;
        if (!pending.Automatic)
        {
            return;
        }

        Broadcast broadcast = pending.Broadcast;
        broadcast.Failures++;
        broadcast.Handled = failure is AutomaticRecordingFailure.Restricted or AutomaticRecordingFailure.IncompatibleMedia
            || failure == AutomaticRecordingFailure.QualityUnavailable || broadcast.Failures >= MaxResolutionFailures;
        if (broadcast.Handled)
        {
            broadcast.Probe = null;
            return;
        }

        broadcast.Probe = resolved with { RecordingUrl = null };
        TimeSpan delay = entry.Source.PollInterval * (1 << (broadcast.Failures - 1));
        if (resolved.RetryAfter is { } retryAfter && retryAfter > delay)
        {
            delay = retryAfter;
        }

        DateTimeOffset now = clock.GetUtcNow();
        broadcast.RetryAt = delay >= DateTimeOffset.MaxValue - now ? DateTimeOffset.MaxValue : now + delay;
    }

    private async Task WatchCompletionAsync(Entry entry, Recording recording)
    {
        await recording.Completion.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        lock (gate)
        {
            if (entry.Recording == recording)
            {
                RefreshRecording(entry);
            }
        }
    }

    private void RefreshRecording(Entry entry)
    {
        if (entry.Recording is not { Completion.IsCompletedSuccessfully: true } recording)
        {
            return;
        }

        entry.LastRecording = recording.Completion.Result;
        entry.Recording = null;
        if (entry.LastRecording.Status == RecordingStatus.Failed)
        {
            entry.Failure = AutomaticRecordingFailure.RecorderFailed;
        }
        else if (entry.LastRecording.Status == RecordingStatus.Completed
            && entry.AfterSession == AfterRecording.DisableSource)
        {
            entry.Mode = SourceMode.Disabled;
            SaveRuntimeChange();
            if (shutdown is null)
            {
                monitor.SetEnabled(entry.Source.Id, false);
            }
        }
    }

    private string CreateOutputPath(MonitoredSource source, RecordingSettings settings)
    {
        string safeName = new(source.Name.Take(48)
            .Select(character => char.IsAsciiLetterOrDigit(character) || character is '-' or '_' ? character : '_').ToArray());
        string timestamp = clock.GetUtcNow().ToString("yyyyMMdd-HHmmss", CultureInfo.InvariantCulture);
        return Path.Combine(settings.OutputDirectory ?? directory, $"{safeName}-{timestamp}-{Guid.NewGuid():N}.mkv");
    }

    private static bool IsRecordingUrl(Uri? url) => url is { IsAbsoluteUri: true, UserInfo.Length: 0 }
        && url.Scheme is "http" or "https";

    private static void ValidateMode(SourceMode mode)
    {
        if (!Enum.IsDefined(mode))
        {
            throw new ArgumentOutOfRangeException(nameof(mode));
        }
    }

    private sealed class Entry(MonitoredSource source, ISourceProvider provider, SourceMode mode, RecordingSettings settings)
    {
        public MonitoredSource Source { get; } = source;
        public ISourceProvider Provider { get; } = provider;
        public SourceMode Mode { get; set; } = mode;
        public SourceSnapshot? Observed { get; set; }
        public Broadcast? Broadcast { get; set; }
        public Dictionary<string, Broadcast> IdentifiedBroadcasts { get; } = new(StringComparer.Ordinal);
        public Resolution? Pending { get; set; }
        public Task<Recording?> Worker { get; set; } = Task.FromResult<Recording?>(null);
        public Recording? Recording { get; set; }
        public RecordingSettings Settings { get; set; } = settings;
        public AfterRecording AfterSession { get; set; }
        public SourceQuality? SelectedQuality { get; set; }
        public Task RecordingWatcher { get; set; } = Task.CompletedTask;
        public RecordingSnapshot? LastRecording { get; set; }
        public AutomaticRecordingFailure? Failure { get; set; }
        public string? HandledBroadcast { get; set; }
        public bool WaitForOffline { get; set; }
        public bool AwaitingIdentity { get; set; }

        public SavedSource Save() => new(Source, Mode, Settings, HandledBroadcast, WaitForOffline);
    }

    private sealed class Broadcast
    {
        public string? Id { get; set; }
        public bool Handled { get; set; }
        public int Failures { get; set; }
        public DateTimeOffset RetryAt { get; set; }
        public SourceObservation? Probe { get; set; }
    }

    private sealed class Resolution(Broadcast broadcast, bool automatic, CancellationToken cancellationToken, RecordingSettings settings)
    {
        private bool cancelRequested;

        public Broadcast Broadcast { get; } = broadcast;
        public bool Automatic { get; } = automatic;
        public RecordingSettings Settings { get; } = settings;
        public SourceObservation? Probe { get; } = broadcast.Probe;
        public CancellationTokenSource Stop { get; } = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        public bool Finishing { get; set; }
        public Task CancellationTask { get; private set; } = Task.CompletedTask;

        public void Cancel()
        {
            if (!Finishing && !cancelRequested)
            {
                cancelRequested = true;
                CancellationTask = Stop.CancelAsync();
            }
        }
    }
}
