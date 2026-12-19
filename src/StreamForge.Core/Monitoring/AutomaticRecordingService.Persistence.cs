using System.Security.Cryptography;
using System.Text;
using StreamForge.Core.Persistence;

namespace StreamForge.Core.Monitoring;

public sealed partial class AutomaticRecordingService
{
    private LocalSettingsStore? store;
    private ApplicationPreferences? preferences;
    private string? activeFFprobePath;
    private bool persistenceDirty;
    private string? persistenceError;

    /// <summary>Opens the local settings and starts fresh monitoring with the configured providers.</summary>
    public static AutomaticRecordingService OpenPersistent(IEnumerable<ISourceProvider>? providers = null,
        string? dataDirectory = null, ApplicationPreferences? initialPreferences = null)
    {
        var localStore = new LocalSettingsStore(dataDirectory ?? LocalSettingsStore.DefaultDirectory);
        try
        {
            SavedSettings saved = localStore.LoadOrCreate(initialPreferences);
            ApplicationPreferences preferences = saved.Preferences;
            ISourceProvider[] configured = providers?.ToArray() ?? [new HlsSourceProvider()];
            StreamlinkSourceProvider configuredStreamlink = preferences.StreamlinkPath is null
                ? configured.OfType<StreamlinkSourceProvider>().FirstOrDefault() ?? new()
                : new(preferences.StreamlinkPath);
            if (preferences.StreamlinkPath is not null)
            {
                configured = configured.Select(provider => provider is StreamlinkSourceProvider
                    ? configuredStreamlink : provider).ToArray();
            }

            var recorder = new RecordingManager(new FFmpegRecorder(preferences.FFmpegPath));
            var service = new AutomaticRecordingService(configured, preferences.RecordingDirectory, recorder,
                configuredStreamlink, requireExistingDirectory: false);
            service.Restore(saved, localStore);
            return service;
        }
        catch
        {
            localStore.Dispose();
            throw;
        }
    }

    public string? SettingsPath => store?.SettingsPath;

    public ApplicationPreferences? Preferences
    {
        get { lock (gate) { return preferences; } }
    }

    /// <summary>Reports the last failed runtime write of automatic settings or broadcast suppression.</summary>
    public string? PersistenceError
    {
        get { lock (gate) { return persistenceError; } }
    }

    /// <summary>Applies defaults to future registrations. Executable paths take effect when reopened.</summary>
    public void SetPreferences(ApplicationPreferences preferences)
    {
        ArgumentNullException.ThrowIfNull(preferences);
        preferences.Validate();
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(shutdown is not null, this);
            if (store is null)
            {
                throw new InvalidOperationException("O serviço foi iniciado sem persistência.");
            }

            SaveSettings(preferences);
            this.preferences = preferences;
        }
    }

    /// <summary>Checks the configured FFprobe separately from recording.</summary>
    public Task<string> GetFFprobeVersionAsync(CancellationToken cancellationToken = default) =>
        FFmpegRecorder.GetFFprobeVersionAsync(activeFFprobePath, cancellationToken);

    private void Restore(SavedSettings saved, LocalSettingsStore localStore)
    {
        lock (gate)
        {
            var restored = saved.Sources.Select(item =>
            {
                var (source, provider) = monitor.PrepareSource(item.Source.Name, item.Source.Url,
                    item.Source.PollInterval, item.Source.Id, item.Source.ProviderId);
                return new Entry(source, provider, item.Mode, item.Settings)
                {
                    HandledBroadcast = item.HandledBroadcast,
                    WaitForOffline = item.WaitForOffline,
                    AwaitingIdentity = item.HandledBroadcast is not null
                };
            }).ToArray();

            preferences = saved.Preferences;
            activeFFprobePath = saved.Preferences.FFprobePath;
            store = localStore;
            foreach (Entry entry in restored)
            {
                AddEntry(entry);
            }
        }
    }

    private void AddEntry(Entry entry)
    {
        monitor.Register(entry.Source, entry.Provider, entry.Mode != SourceMode.Disabled);
        entries.Add(entry.Source.Id, entry);
    }

    private void SaveSettings(ApplicationPreferences? defaults = null, SavedSource? changed = null)
    {
        if (store is null)
        {
            return;
        }

        IEnumerable<SavedSource> snapshot = entries.Values.Select(entry =>
            entry.Source.Id == changed?.Source.Id ? changed : entry.Save());
        if (changed is not null && !entries.ContainsKey(changed.Source.Id))
        {
            snapshot = snapshot.Append(changed);
        }

        store.Save(new SavedSettings(SavedSettings.CurrentVersion, defaults ?? preferences!, snapshot.ToArray()));
        persistenceDirty = false;
        persistenceError = null;
    }

    private bool SaveRuntimeChange(SavedSource? changed = null)
    {
        try
        {
            SaveSettings(changed: changed);
            return true;
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or InvalidDataException)
        {
            persistenceError = "Não foi possível salvar o estado das tarefas. " + exception.Message;
            persistenceDirty = true;
            return false;
        }
    }

    private static string? Fingerprint(string? id) => id is null ? null
        : Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(id)));

    private bool ClaimBroadcast(Entry entry, Broadcast broadcast, bool stopping = false)
    {
        if (store is null)
        {
            broadcast.Handled = true;
            return true;
        }

        string? fingerprint = Fingerprint(broadcast.Id);
        SavedSource updated = entry.Save() with
        {
            HandledBroadcast = fingerprint ?? entry.HandledBroadcast,
            WaitForOffline = fingerprint is null || entry.WaitForOffline
        };
        bool changed = entry.HandledBroadcast != updated.HandledBroadcast || entry.WaitForOffline != updated.WaitForOffline;
        if (changed && !SaveRuntimeChange(updated) && !stopping)
        {
            return false;
        }

        entry.HandledBroadcast = updated.HandledBroadcast;
        entry.WaitForOffline = updated.WaitForOffline;
        broadcast.Handled = true;
        return true;
    }

    private static bool SuppressRestoredBroadcast(Entry entry, string? id) =>
        entry.WaitForOffline || (id is null ? entry.AwaitingIdentity
            : entry.HandledBroadcast is not null && entry.HandledBroadcast == Fingerprint(id));
}
