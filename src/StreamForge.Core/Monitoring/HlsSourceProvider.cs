using System.Globalization;
using System.Net;
using System.Text;
using System.Text.RegularExpressions;

namespace StreamForge.Core.Monitoring;

public sealed class HlsSourceProvider : ISourceProvider
{
    private const int MaxManifestCharacters = 256 * 1024;
    private static readonly HttpClient SharedClient = new(new SocketsHttpHandler
    {
        UseCookies = false,
        MaxAutomaticRedirections = 5
    });
    private static readonly Regex Attributes = new("(?:^|,)([A-Z0-9-]+)=(?:\"([^\"]*)\"|([^,]*))", RegexOptions.CultureInvariant);

    private readonly HttpClient client;
    private readonly TimeProvider clock;

    public HlsSourceProvider(HttpClient? client = null, TimeProvider? clock = null)
    {
        this.client = client ?? SharedClient;
        this.clock = clock ?? TimeProvider.System;
    }

    public string Id => "hls";

    public bool CanHandle(Uri url) => IsHttpUrl(url);

    public Task<SourceObservation> CheckAsync(Uri url, SourceObservation? previous, CancellationToken cancellationToken) =>
        CheckAsync(url, previous, null, cancellationToken);

    internal async Task<SourceObservation> CheckAsync(Uri url, SourceObservation? previous,
        QualityPreference? preference, CancellationToken cancellationToken, bool allowMaster = true)
    {
        if (!CanHandle(url))
        {
            return new SourceObservation(SourceStatus.Unknown, "Informe uma URL HLS HTTP(S) sem credenciais embutidas.");
        }

        try
        {
            ManifestResponse root = await ReadManifestAsync(url, cancellationToken).ConfigureAwait(false);
            if (root.Failure is not null)
            {
                return root.Failure;
            }

            Playlist playlist = root.Playlist!;
            if (playlist.Encrypted)
            {
                return new SourceObservation(SourceStatus.Restricted, "O manifesto exige acesso a chaves de criptografia.");
            }

            if (playlist.Variants.Count == 0)
            {
                SourceObservation observed = ObserveMedia(root.Url, playlist, previous, [], true);
                return observed.Status is SourceStatus.Offline or SourceStatus.Restricted
                    || observed.IncompatibleMedia || preference?.AcceptsUnknown != false
                    ? observed : QualityPreference.Unavailable([]);
            }

            if (!allowMaster)
            {
                return new SourceObservation(SourceStatus.Unknown, "O provedor não retornou uma playlist de mídia direta.")
                    { IncompatibleMedia = true };
            }

            Variant[] variants = playlist.Variants.OrderByDescending(variant => variant.Quality.Bandwidth).ToArray();
            IReadOnlyList<SourceQuality> qualities = Array.AsReadOnly(variants.Select(variant => variant.Quality).ToArray());
            Variant? selected = variants[0];
            if (preference is not null)
            {
                SourceQuality? quality = preference.Select(variants.Where(variant => !variant.AlternateMedia)
                    .Select(variant => variant.Quality).ToArray());
                selected = variants.FirstOrDefault(variant => ReferenceEquals(variant.Quality, quality));
                if (selected is null)
                {
                    return QualityPreference.Unavailable(qualities);
                }
            }

            ManifestResponse media = await ReadManifestAsync(selected.Url, cancellationToken).ConfigureAwait(false);
            if (media.Failure is not null)
            {
                return media.Failure.Status == SourceStatus.Offline
                    ? new SourceObservation(SourceStatus.Unknown, "A variante selecionada do manifesto master está indisponível.")
                        { Qualities = qualities, MediaNotFound = true }
                    : media.Failure with { Qualities = qualities };
            }

            return ObserveMedia(media.Url, media.Playlist!, previous, qualities, !selected.AlternateMedia)
                with { SelectedQuality = selected.Quality };
        }
        catch (Exception exception) when (exception is HttpRequestException or IOException)
        {
            return new SourceObservation(SourceStatus.Unknown, "Falha temporária ao consultar o manifesto HLS.");
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return new SourceObservation(SourceStatus.Unknown, "A consulta HTTP excedeu o prazo.");
        }
    }

    private SourceObservation ObserveMedia(Uri url, Playlist playlist, SourceObservation? previous,
        IReadOnlyList<SourceQuality> qualities, bool compatibleVariant)
    {
        if (playlist.Encrypted)
        {
            return new SourceObservation(SourceStatus.Restricted, "O manifesto exige acesso a chaves de criptografia.")
                { Qualities = qualities };
        }

        if (playlist.Variants.Count != 0 || playlist.TargetDuration == 0)
        {
            return new SourceObservation(SourceStatus.Unknown, "A fonte não expôs uma playlist de mídia HLS suportada.")
                { Qualities = qualities, IncompatibleMedia = true };
        }

        if (playlist.Ended)
        {
            return new SourceObservation(SourceStatus.Offline, "Playlist encerrada ou vídeo sob demanda.")
                { Qualities = qualities };
        }

        if (playlist.LastSegment is not { } tail)
        {
            return new SourceObservation(SourceStatus.Unknown, "A playlist ainda não contém segmentos.")
                { Qualities = qualities };
        }

        string path = url.GetLeftPart(UriPartial.Path);
        DateTimeOffset now = clock.GetUtcNow();
        DateTimeOffset? lastAdvance = null;
        if (previous?.Manifest is { } prior && prior.PlaylistPath == path && playlist.Sequence >= prior.Sequence)
        {
            bool advanced = playlist.Sequence > prior.Sequence || playlist.SegmentCount > prior.SegmentCount
                || tail != prior.LastSegment;
            lastAdvance = advanced ? now : prior.LastAdvance;
        }

        bool online = lastAdvance is { } advance && now - advance <= TimeSpan.FromSeconds(3d * playlist.TargetDuration);
        return new SourceObservation(online ? SourceStatus.Online : SourceStatus.Unknown,
            online ? (compatibleVariant ? null : "A variante padrão depende de mídia alternativa no manifesto master.")
                : "Aguardando avanço do manifesto para confirmar a transmissão.")
        {
            Qualities = qualities,
            RecordingUrl = online && compatibleVariant ? url : null,
            Manifest = new HlsProgress(path, playlist.Sequence, playlist.SegmentCount, tail, lastAdvance,
                TimeSpan.FromSeconds(playlist.TargetDuration))
        };
    }

    private async Task<ManifestResponse> ReadManifestAsync(Uri url, CancellationToken cancellationToken)
    {
        using HttpResponseMessage response = await client.GetAsync(url, HttpCompletionOption.ResponseHeadersRead, cancellationToken)
            .ConfigureAwait(false);
        Uri effectiveUrl = response.RequestMessage?.RequestUri ?? url;
        SourceObservation? failure = (int)response.StatusCode switch
        {
            401 or 403 or 451 => new(SourceStatus.Restricted, $"Acesso restrito ao manifesto (HTTP {(int)response.StatusCode})."),
            404 or 410 => new SourceObservation(SourceStatus.Offline, $"Manifesto indisponível (HTTP {(int)response.StatusCode}).")
                { MediaNotFound = true },
            _ when !response.IsSuccessStatusCode => new(SourceStatus.Unknown, $"Falha ao consultar o manifesto (HTTP {(int)response.StatusCode})."),
            _ => null
        };
        if (failure is not null)
        {
            TimeSpan? delay = response.Headers.RetryAfter?.Delta;
            if (delay is null && response.Headers.RetryAfter?.Date is { } date)
            {
                delay = date - clock.GetUtcNow();
            }

            return new(effectiveUrl, null, failure with { RetryAfter = delay > TimeSpan.Zero ? delay : null });
        }

        if (!IsHttpUrl(effectiveUrl))
        {
            return new(effectiveUrl, null, new SourceObservation(SourceStatus.Restricted, "O redirecionamento HLS não é permitido."));
        }

        await using Stream stream = await response.Content.ReadAsStreamAsync(cancellationToken).ConfigureAwait(false);
        using var reader = new StreamReader(stream, Encoding.UTF8);
        var text = new StringBuilder();
        var buffer = new char[4096];
        int read;
        while ((read = await reader.ReadAsync(buffer.AsMemory(), cancellationToken).ConfigureAwait(false)) != 0)
        {
            if (text.Length + read > MaxManifestCharacters)
            {
                return new(effectiveUrl, null, new SourceObservation(SourceStatus.Unknown, "O manifesto HLS excedeu o limite de leitura."));
            }

            text.Append(buffer, 0, read);
        }

        Playlist? playlist = ParsePlaylist(text.ToString(), effectiveUrl);
        return new(effectiveUrl, playlist,
            playlist is null ? new SourceObservation(SourceStatus.Unknown, "Manifesto HLS inválido ou incompatível.")
                { IncompatibleMedia = true } : null);
    }

    private static Playlist? ParsePlaylist(string text, Uri baseUrl)
    {
        using var reader = new StringReader(text);
        if (reader.ReadLine() != "#EXTM3U")
        {
            return null;
        }

        var playlist = new Playlist();
        Dictionary<string, string>? streamInfo = null;
        bool segmentPending = false;
        string byteRange = string.Empty;
        while (reader.ReadLine()?.Trim() is { } line)
        {
            if (line.Length == 0)
            {
                continue;
            }

            if (line[0] != '#')
            {
                if (!Uri.TryCreate(baseUrl, line, out Uri? mediaUrl) || !IsHttpUrl(mediaUrl))
                {
                    return null;
                }

                if (streamInfo is not null)
                {
                    if (!long.TryParse(streamInfo.GetValueOrDefault("BANDWIDTH"), NumberStyles.None,
                            CultureInfo.InvariantCulture, out long bandwidth) || bandwidth <= 0)
                    {
                        return null;
                    }

                    string[]? dimensions = streamInfo.GetValueOrDefault("RESOLUTION")?.Split('x', 2);
                    int? width = dimensions is [var w, _] && int.TryParse(w, out int parsedWidth) && parsedWidth > 0
                        ? parsedWidth : null;
                    int? height = dimensions is [_, var h] && int.TryParse(h, out int parsedHeight) && parsedHeight > 0
                        ? parsedHeight : null;
                    bool alternate = streamInfo.ContainsKey("AUDIO") || streamInfo.ContainsKey("VIDEO");
                    decimal? frameRate = decimal.TryParse(streamInfo.GetValueOrDefault("FRAME-RATE"), NumberStyles.AllowDecimalPoint,
                        CultureInfo.InvariantCulture, out decimal fps) && fps > 0 ? fps : null;
                    var quality = new SourceQuality(width, height, bandwidth)
                    {
                        FrameRate = frameRate,
                        Codecs = streamInfo.GetValueOrDefault("CODECS"),
                        Label = streamInfo.GetValueOrDefault("NAME"),
                        VariantId = streamInfo.GetValueOrDefault("STABLE-VARIANT-ID") ?? streamInfo.GetValueOrDefault("NAME")
                    };
                    playlist.Variants.Add(new Variant(mediaUrl, quality, alternate));
                    streamInfo = null;
                }
                else if (segmentPending)
                {
                    playlist.LastSegment = mediaUrl.GetLeftPart(UriPartial.Path) + byteRange;
                    playlist.SegmentCount++;
                    segmentPending = false;
                    byteRange = string.Empty;
                }
                else
                {
                    return null;
                }

                continue;
            }

            string[] parts = line.Split(':', 2);
            string value = parts.Length == 2 ? parts[1] : string.Empty;
            switch (parts[0])
            {
                case "#EXT-X-STREAM-INF":
                    if (streamInfo is not null || segmentPending)
                    {
                        return null;
                    }

                    streamInfo = ParseAttributes(value);
                    break;
                case "#EXTINF":
                    if (segmentPending || streamInfo is not null || !decimal.TryParse(value.Split(',', 2)[0],
                            NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out _))
                    {
                        return null;
                    }

                    segmentPending = true;
                    break;
                case "#EXT-X-BYTERANGE":
                    byteRange = "#" + value;
                    break;
                case "#EXT-X-TARGETDURATION":
                    if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out int duration) || duration <= 0)
                    {
                        return null;
                    }

                    playlist.TargetDuration = duration;
                    break;
                case "#EXT-X-MEDIA-SEQUENCE":
                    if (!long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out long sequence))
                    {
                        return null;
                    }

                    playlist.Sequence = sequence;
                    break;
                case "#EXT-X-ENDLIST":
                    playlist.Ended = true;
                    break;
                case "#EXT-X-PLAYLIST-TYPE" when value == "VOD":
                    playlist.Ended = true;
                    break;
                case "#EXT-X-KEY" or "#EXT-X-SESSION-KEY":
                    playlist.Encrypted |= ParseAttributes(value).GetValueOrDefault("METHOD") != "NONE";
                    break;
            }
        }

        return streamInfo is not null || segmentPending || (playlist.Variants.Count != 0 && playlist.TargetDuration != 0)
            ? null : playlist;
    }

    private static Dictionary<string, string> ParseAttributes(string value)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (Match match in Attributes.Matches(value))
        {
            result[match.Groups[1].Value] = match.Groups[2].Success ? match.Groups[2].Value : match.Groups[3].Value;
        }

        return result;
    }

    private static bool IsHttpUrl(Uri url) => url.IsAbsoluteUri && (url.Scheme is "http" or "https") && url.UserInfo.Length == 0;

    private sealed record ManifestResponse(Uri Url, Playlist? Playlist, SourceObservation? Failure);
    private sealed record Variant(Uri Url, SourceQuality Quality, bool AlternateMedia);

    private sealed class Playlist
    {
        public List<Variant> Variants { get; } = [];
        public string? LastSegment { get; set; }
        public int SegmentCount { get; set; }
        public int TargetDuration { get; set; }
        public long Sequence { get; set; }
        public bool Ended { get; set; }
        public bool Encrypted { get; set; }
    }
}
