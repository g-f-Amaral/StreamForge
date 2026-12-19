using System.Text.Json;
using System.Text.Json.Serialization;
using StreamForge.Core.Monitoring;

namespace StreamForge.Core.Persistence;

internal sealed record SavedSource(MonitoredSource Source, SourceMode Mode, RecordingSettings Settings,
    string? HandledBroadcast = null, bool WaitForOffline = false);

internal sealed record SavedSettings(int Version, ApplicationPreferences Preferences, SavedSource[] Sources)
{
    private static readonly HashSet<string> SensitivePathSegments = new(StringComparer.OrdinalIgnoreCase)
    {
        "auth", "authorization", "credential", "credentials", "signature", "sig", "token", "access_token", "jwt"
    };

    public const int CurrentVersion = 1;

    public void Validate()
    {
        ArgumentNullException.ThrowIfNull(Preferences);
        ArgumentNullException.ThrowIfNull(Sources);
        Preferences.Validate();
        var ids = new HashSet<Guid>();
        foreach (SavedSource saved in Sources)
        {
            ArgumentNullException.ThrowIfNull(saved);
            ArgumentNullException.ThrowIfNull(saved.Source);
            ArgumentNullException.ThrowIfNull(saved.Settings);
            MonitoredSource source = saved.Source;
            if (source.Id == Guid.Empty || !ids.Add(source.Id) || !Enum.IsDefined(saved.Mode))
            {
                throw new ArgumentException("As configurações contêm um identificador duplicado ou um modo inválido.");
            }

            ArgumentException.ThrowIfNullOrWhiteSpace(source.Name);
            ArgumentException.ThrowIfNullOrWhiteSpace(source.ProviderId);
            SourceMonitor.ValidatePollInterval(source.PollInterval);
            ValidateRegistrationUrl(source.Url);
            ApplicationPreferences.ValidatePath(saved.Settings.OutputDirectory!);
            saved.Settings.Validate(requireExistingDirectory: false);
            if (saved.HandledBroadcast is { } fingerprint
                && (fingerprint.Length != 64 || !fingerprint.All(char.IsAsciiHexDigitUpper)))
            {
                throw new ArgumentException("As configurações contêm um marcador de transmissão inválido.");
            }
        }
    }

    internal static void ValidateRegistrationUrl(Uri url)
    {
        ArgumentNullException.ThrowIfNull(url);
        if (!url.IsAbsoluteUri || url.Scheme is not ("http" or "https")
            || url.UserInfo.Length != 0 || url.Query.Length != 0 || url.Fragment.Length != 0
            || Uri.UnescapeDataString(url.AbsolutePath).Split('/').Any(IsSensitivePathSegment))
        {
            throw new ArgumentException("Cadastre uma URL pública permanente, sem credenciais, parâmetros de consulta ou fragmento.");
        }
    }

    private static bool IsSensitivePathSegment(string segment) =>
        SensitivePathSegments.Contains(segment.Split('=', 2)[0])
        || segment.StartsWith("eyJ", StringComparison.Ordinal) && segment.Count(character => character == '.') >= 2;
}

internal sealed class LocalSettingsStore : IDisposable
{
    private static readonly JsonSerializerOptions Json = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = true,
        RespectRequiredConstructorParameters = true,
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.CamelCase, allowIntegerValues: false) }
    };

    private readonly object gate = new();
    private readonly FileStream lease;
    private bool disposed;
    private bool hasSavedFile;

    internal static string DefaultDirectory => Path.Combine(
        Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData, Environment.SpecialFolderOption.DoNotVerify),
        "StreamForge");

    internal LocalSettingsStore(string directory)
    {
        ApplicationPreferences.ValidatePath(directory);
        directory = Path.GetFullPath(directory);
        Directory.CreateDirectory(directory);
        SettingsPath = Path.Combine(directory, "settings.json");
        try
        {
            // Hold an exclusive lease for the complete service lifetime. The lock file remains
            // on disk so different processes always contend for the same file.
            lease = new FileStream(Path.Combine(directory, "settings.lock"), FileMode.OpenOrCreate,
                FileAccess.ReadWrite, FileShare.None);
        }
        catch (IOException exception)
        {
            throw new IOException("Não foi possível obter acesso exclusivo às configurações do StreamForge.", exception);
        }
    }

    public string SettingsPath { get; }

    internal SavedSettings LoadOrCreate(ApplicationPreferences? initialPreferences = null)
    {
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            try
            {
                SavedSettings saved = Read();
                hasSavedFile = true;
                return saved;
            }
            catch (FileNotFoundException) when (!hasSavedFile)
            {
                var initial = new SavedSettings(SavedSettings.CurrentVersion, initialPreferences ?? new(), []);
                initial.Validate();
                Directory.CreateDirectory(initial.Preferences.RecordingDirectory);
                Write(initial, replace: false);
                hasSavedFile = true;
                return initial;
            }
        }
    }

    internal void Save(SavedSettings settings)
    {
        settings.Validate();
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            // Preserve a file that has become invalid even if it was valid at startup.
            _ = Read();
            Write(settings, replace: true);
        }
    }

    private SavedSettings Read()
    {
        using FileStream stream = File.OpenRead(SettingsPath);
        try
        {
            using JsonDocument document = JsonDocument.Parse(stream);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty("version", out JsonElement version)
                || version.ValueKind != JsonValueKind.Number
                || !version.TryGetInt32(out int number))
            {
                throw new InvalidDataException("O arquivo de configurações não declara uma versão válida.");
            }

            if (number != SavedSettings.CurrentVersion)
            {
                throw new InvalidDataException($"A versão {number} das configurações não é compatível com este aplicativo.");
            }

            SavedSettings saved = document.RootElement.Deserialize<SavedSettings>(Json)
                ?? throw new InvalidDataException("O arquivo de configurações está vazio.");
            saved.Validate();
            return saved;
        }
        catch (Exception exception) when (exception is JsonException or ArgumentException)
        {
            // JSON parser and URI errors can include values from the file. Do not expose them.
            throw new InvalidDataException("O arquivo de configurações do StreamForge contém dados inválidos.");
        }
    }

    private void Write(SavedSettings settings, bool replace)
    {
        string temporary = Path.Combine(Path.GetDirectoryName(SettingsPath)!, $".settings-{Guid.NewGuid():N}.tmp");
        try
        {
            var options = new FileStreamOptions { Mode = FileMode.CreateNew, Access = FileAccess.Write };
            if (!OperatingSystem.IsWindows())
            {
                options.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
            }

            using (var stream = new FileStream(temporary, options))
            {
                JsonSerializer.Serialize(stream, settings, Json);
                stream.Flush(flushToDisk: true);
            }

            // Both paths are in the same directory, so replacement uses a same-volume rename.
            File.Move(temporary, SettingsPath, overwrite: replace);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            try
            {
                File.Delete(temporary);
            }
            catch (Exception cleanup) when (cleanup is IOException or UnauthorizedAccessException)
            {
                throw new IOException("Não foi possível salvar as configurações nem remover o arquivo temporário.",
                    new AggregateException(exception, cleanup));
            }

            throw;
        }
    }

    public void Dispose()
    {
        lock (gate)
        {
            if (!disposed)
            {
                disposed = true;
                lease.Dispose();
            }
        }
    }
}
