using System.ComponentModel;
using System.Globalization;
using System.Text.Json;

namespace StreamForge.Core.Monitoring;

public sealed class StreamlinkSourceProvider : ISourceProvider
{
    private static readonly Version SupportedVersion = new(8, 6, 3);
    private static readonly HashSet<string> StandardHeaders = new(StringComparer.OrdinalIgnoreCase)
    {
        "Accept", "Accept-Encoding", "Connection", "User-Agent"
    };

    private readonly SemaphoreSlim versionGate = new(1, 1);
    private readonly HlsSourceProvider hls;
    private readonly TimeSpan timeout;
    private StreamlinkCommand? command;
    private Version? version;

    public StreamlinkSourceProvider(string? executablePath = null, TimeSpan? timeout = null)
        : this(executablePath, [], timeout, new HlsSourceProvider())
    {
    }

    internal StreamlinkSourceProvider(string? executablePath, IReadOnlyList<string> prefix, TimeSpan? timeout,
        HlsSourceProvider hls)
    {
        this.timeout = timeout ?? TimeSpan.FromSeconds(12);
        if (this.timeout < TimeSpan.FromMilliseconds(1) || this.timeout > TimeSpan.FromDays(1))
        {
            throw new ArgumentOutOfRangeException(nameof(timeout));
        }

        this.hls = hls;
        if (executablePath is not null)
        {
            command = new StreamlinkCommand(Path.GetFullPath(executablePath), prefix, this.timeout);
        }
    }

    public string Id => "streamlink";

    public bool CanHandle(Uri url) => TwitchHelixProvider.GetChannelLogin(url) is not null
        || (IsPublicHttpUrl(url) && url.AbsolutePath.EndsWith(".m3u8", StringComparison.OrdinalIgnoreCase));

    public async Task<Version?> GetVersionAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            return await DetectVersionAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is IOException or Win32Exception or TimeoutException or AggregateException)
        {
            return null;
        }
    }

    public Task<SourceObservation> CheckAsync(Uri url, SourceObservation? previous, CancellationToken cancellationToken) =>
        CheckAsync(url, previous, null, cancellationToken);

    internal async Task<SourceObservation> CheckAsync(Uri url, SourceObservation? previous,
        QualityPreference? preference, CancellationToken cancellationToken)
    {
        if (!CanHandle(url))
        {
            return new SourceObservation(SourceStatus.Unknown, "A fonte está fora da cobertura do Streamlink neste provedor.")
                { IncompatibleMedia = true };
        }

        string? login = TwitchHelixProvider.GetChannelLogin(url);
        string expectedPlugin = login is null ? "hls" : "twitch";
        string toolUrl = login is null ? $"hls://{url.AbsoluteUri}" : $"https://www.twitch.tv/{login}";
        try
        {
            Version? detected = await DetectVersionAsync(cancellationToken).ConfigureAwait(false);
            if (detected is null)
            {
                return new SourceObservation(SourceStatus.Unknown, "O Streamlink não está disponível ou não informou sua versão.")
                    { IncompatibleMedia = true };
            }

            if (detected != SupportedVersion)
            {
                return new SourceObservation(SourceStatus.Unknown, $"Instale a versão validada do Streamlink ({SupportedVersion}).")
                    { IncompatibleMedia = true };
            }

            StreamlinkResult result = await command!.RunAsync(["--json", toolUrl], cancellationToken).ConfigureAwait(false);
            if (IsRestricted(result.Errors))
            {
                return Restricted();
            }

            if (result.Truncated || string.IsNullOrWhiteSpace(result.Output))
            {
                return new SourceObservation(SourceStatus.Unknown, "O Streamlink devolveu uma resposta incompleta.");
            }

            using JsonDocument json = JsonDocument.Parse(result.Output);
            JsonElement root = json.RootElement;
            string? error = ReadString(root, "error");
            if (error is not null && IsRestricted(error))
            {
                return Restricted();
            }

            if (result.ExitCode != 0 || error is not null)
            {
                // An empty list can also mean that the tool failed to resolve an online source.
                return new SourceObservation(SourceStatus.Unknown, "O Streamlink não confirmou mídia compatível.");
            }

            if (ReadString(root, "plugin") != expectedPlugin || !root.TryGetProperty("streams", out JsonElement streams)
                || streams.ValueKind != JsonValueKind.Object)
            {
                return new SourceObservation(SourceStatus.Unknown, "O Streamlink devolveu um plugin ou formato inesperado.");
            }

            if (!streams.TryGetProperty("best", out JsonElement best))
            {
                return new SourceObservation(SourceStatus.Unknown, "O Streamlink não indicou uma variante padrão.");
            }

            IReadOnlyList<SourceQuality> qualities = ReadQualities(streams);
            SourceQuality? chosen = null;
            JsonElement selected = best;
            if (preference?.Mode == QualityMode.Worst && streams.TryGetProperty("worst", out JsonElement worst))
            {
                selected = worst;
            }
            else if (preference is { Mode: QualityMode.Specific or QualityMode.MaximumHeight })
            {
                // For an explicit Best fallback use the native alias even when its resolution is unknown.
                QualityPreference requested = preference.Fallback == UnavailableQuality.Best
                    ? preference with { Fallback = UnavailableQuality.Fail } : preference;
                chosen = requested.Select(qualities.OrderByDescending(quality => quality.Height)
                    .ThenByDescending(quality => quality.FrameRate).ToArray());
                if (chosen is not null)
                {
                    selected = streams.GetProperty(chosen.Label!);
                }
                else if (preference.Mode != QualityMode.Specific || preference.Fallback != UnavailableQuality.Best)
                {
                    return QualityPreference.Unavailable(qualities);
                }
            }
            else if (preference?.Mode == QualityMode.Worst)
            {
                chosen = qualities.OrderBy(quality => quality.Height is null).ThenBy(quality => quality.Height)
                    .ThenBy(quality => quality.FrameRate).FirstOrDefault();
                if (chosen is not null)
                {
                    selected = streams.GetProperty(chosen.Label!);
                }
            }

            if (ReadString(selected, "type") != "hls")
            {
                return new SourceObservation(SourceStatus.Unknown, "A variante do Streamlink está fora do formato HLS direto.")
                    { IncompatibleMedia = true };
            }

            if (!HasStandardHeaders(selected))
            {
                return new SourceObservation(SourceStatus.Restricted, "A variante exige cabeçalhos que este provedor não encaminha.");
            }

            bool allowMaster = login is null && (preference is null || preference.Mode == QualityMode.Best);
            if (!TryReadMediaUrl(selected, preferMaster: allowMaster, out Uri? media)
                || (login is not null && media!.Scheme != Uri.UriSchemeHttps))
            {
                return new SourceObservation(SourceStatus.Unknown, "O Streamlink não forneceu um manifesto HTTP(S) compatível.")
                    { IncompatibleMedia = true };
            }

            SourceObservation verified = await hls.CheckAsync(media!, previous, null, cancellationToken, allowMaster).ConfigureAwait(false);
            string? selectedUrl = ReadString(selected, "url");
            chosen ??= selectedUrl is null ? null : qualities.FirstOrDefault(quality =>
                ReadString(streams.GetProperty(quality.Label!), "url") == selectedUrl);
            return verified with { Qualities = qualities, SelectedQuality = verified.SelectedQuality ?? chosen };
        }
        catch (TimeoutException)
        {
            return new SourceObservation(SourceStatus.Unknown, "A consulta do Streamlink excedeu o prazo.");
        }
        catch (StreamlinkShutdownException exception)
        {
            return new SourceObservation(SourceStatus.Unknown, exception.Message);
        }
        catch (Win32Exception)
        {
            return new SourceObservation(SourceStatus.Unknown, "Não foi possível iniciar ou encerrar o processo do Streamlink.");
        }
        catch (Exception exception) when (exception is IOException or JsonException or AggregateException)
        {
            return new SourceObservation(SourceStatus.Unknown, "Falha ao processar a consulta do Streamlink.");
        }
    }

    private async Task<Version?> DetectVersionAsync(CancellationToken cancellationToken)
    {
        await versionGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (version is not null)
            {
                return version;
            }

            if (command is null)
            {
                string? executable = FindExecutable();
                if (executable is null)
                {
                    return null;
                }

                command = new StreamlinkCommand(executable, [], timeout);
            }

            StreamlinkResult result = await command.RunAsync(["--version"], cancellationToken).ConfigureAwait(false);
            const string prefix = "streamlink ";
            string output = result.Output.Trim();
            if (result.ExitCode == 0 && !result.Truncated && output.StartsWith(prefix, StringComparison.Ordinal)
                && Version.TryParse(output[prefix.Length..], out Version? detected))
            {
                version = detected;
            }

            return version;
        }
        finally
        {
            versionGate.Release();
        }
    }

    private static string? FindExecutable()
    {
        string executable = OperatingSystem.IsWindows() ? "streamlink.exe" : "streamlink";
        return (Environment.GetEnvironmentVariable("PATH") ?? string.Empty).Split(Path.PathSeparator)
            .Where(Path.IsPathFullyQualified).Select(directory => Path.Combine(directory, executable)).FirstOrDefault(File.Exists);
    }

    private static bool IsPublicHttpUrl(Uri url) => url.IsAbsoluteUri && (url.Scheme is "http" or "https") && url.UserInfo.Length == 0;

    private static bool TryReadMediaUrl(JsonElement stream, bool preferMaster, out Uri? media)
    {
        // The Twitch plugin filters restricted variants. Do not re-select from its unfiltered master playlist.
        string? address = (preferMaster ? ReadString(stream, "master") : null) ?? ReadString(stream, "url");
        return Uri.TryCreate(address, UriKind.Absolute, out media) && IsPublicHttpUrl(media);
    }

    private static bool HasStandardHeaders(JsonElement stream) => !stream.TryGetProperty("headers", out JsonElement headers)
        || (headers.ValueKind == JsonValueKind.Object && headers.EnumerateObject().All(header => StandardHeaders.Contains(header.Name)));

    private static IReadOnlyList<SourceQuality> ReadQualities(JsonElement streams)
    {
        var qualities = new List<SourceQuality>();
        foreach (JsonProperty item in streams.EnumerateObject())
        {
            if (item.Name is "best" or "worst" || item.Name.Length is < 1 or > 32
                || item.Name.Any(character => !char.IsAsciiLetterOrDigit(character) && character is not ('_' or '-' or '+'))
                || ReadString(item.Value, "type") != "hls" || !HasStandardHeaders(item.Value))
            {
                continue;
            }

            int separator = item.Name.IndexOf('p');
            int? height = separator > 0 && int.TryParse(item.Name.AsSpan(0, separator), NumberStyles.None,
                CultureInfo.InvariantCulture, out int pixels) && pixels > 0 ? pixels : null;
            decimal? frameRate = height is not null && decimal.TryParse(item.Name.AsSpan(separator + 1), NumberStyles.None,
                CultureInfo.InvariantCulture, out decimal fps) && fps > 0 ? fps : null;
            qualities.Add(new SourceQuality(null, height, 0)
                { Label = item.Name, VariantId = item.Name, FrameRate = frameRate });
        }

        return qualities.AsReadOnly();
    }

    private static string? ReadString(JsonElement item, string name) => item.ValueKind == JsonValueKind.Object
        && item.TryGetProperty(name, out JsonElement value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null;

    private static bool IsRestricted(string value) => new[]
    {
        "401 Unauthorized", "403 Forbidden", "451 Unavailable", "401 Client Error", "403 Client Error", "451 Client Error",
        "HTTP 401", "HTTP 403", "HTTP 451", "401 status", "403 status", "authentication required", "login required",
        "subscription required", "No client-integrity token acquired", "webbrowser API has been disabled"
    }.Any(fragment => value.Contains(fragment, StringComparison.OrdinalIgnoreCase));

    private static SourceObservation Restricted() => new(SourceStatus.Restricted, "O Streamlink identificou uma restrição de acesso.");
}
