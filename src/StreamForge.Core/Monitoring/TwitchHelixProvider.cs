using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;

namespace StreamForge.Core.Monitoring;

public sealed class TwitchHelixProvider : ISourceProvider
{
    private const int MaxBatchSize = 100;
    private static readonly Uri StreamsEndpoint = new("https://api.twitch.tv/helix/streams");
    private static readonly HttpClient SharedClient = new(new SocketsHttpHandler
    {
        AllowAutoRedirect = false,
        UseCookies = false
    });

    private readonly HttpClient client;
    private readonly TimeProvider clock;
    private readonly string clientId;
    private readonly AuthenticationHeaderValue authorization;
    private readonly object rateLimitGate = new();
    private DateTimeOffset rateLimitedUntil;

    public TwitchHelixProvider(string clientId, string appAccessToken, HttpClient? client = null, TimeProvider? clock = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(clientId);
        ArgumentException.ThrowIfNullOrWhiteSpace(appAccessToken);
        if (clientId.Any(character => !char.IsAsciiLetterOrDigit(character)))
        {
            throw new ArgumentException("Client ID da Twitch inválido.", nameof(clientId));
        }

        if (appAccessToken.Any(character => !char.IsAsciiLetterOrDigit(character)
            && character is not ('-' or '_' or '.' or '~' or '+' or '/' or '=')))
        {
            throw new ArgumentException("Token de aplicativo da Twitch inválido.", nameof(appAccessToken));
        }

        this.clientId = clientId;
        this.client = client ?? SharedClient;
        this.clock = clock ?? TimeProvider.System;
        authorization = new AuthenticationHeaderValue("Bearer", appAccessToken);
    }

    public string Id => "twitch";

    public bool CanHandle(Uri url) => GetChannelLogin(url) is not null;

    public async Task<SourceObservation> CheckAsync(Uri url, SourceObservation? previous,
        CancellationToken cancellationToken)
    {
        if (GetChannelLogin(url) is not { } login)
        {
            return new SourceObservation(SourceStatus.Unknown, "Informe o endereço de um canal da Twitch.");
        }

        IReadOnlyDictionary<string, SourceObservation> results = await CheckLoginsAsync([login], cancellationToken)
            .ConfigureAwait(false);
        return results[login];
    }

    /// <summary>Consults up to 100 distinct channels and returns observations keyed by channel login.</summary>
    public Task<IReadOnlyDictionary<string, SourceObservation>> CheckChannelsAsync(IEnumerable<Uri> channels,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(channels);
        string[] logins = channels.Select(channel => GetChannelLogin(channel)
            ?? throw new ArgumentException("Informe apenas endereços de canais da Twitch.", nameof(channels)))
            .Distinct(StringComparer.Ordinal).Take(MaxBatchSize + 1).ToArray();
        if (logins.Length > MaxBatchSize)
        {
            throw new ArgumentException("A Helix aceita até 100 canais por consulta.", nameof(channels));
        }

        return CheckLoginsAsync(logins, cancellationToken);
    }

    private async Task<IReadOnlyDictionary<string, SourceObservation>> CheckLoginsAsync(string[] logins,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (logins.Length == 0)
        {
            return new Dictionary<string, SourceObservation>();
        }

        lock (rateLimitGate)
        {
            TimeSpan remaining = rateLimitedUntil - clock.GetUtcNow();
            if (remaining > TimeSpan.Zero)
            {
                return ForAll(logins, RateLimited(remaining));
            }
        }

        var url = new UriBuilder(StreamsEndpoint)
        {
            Query = $"first={logins.Length}&{string.Join('&', logins.Select(login => $"user_login={login}"))}"
        };
        using var request = new HttpRequestMessage(HttpMethod.Get, url.Uri);
        request.Headers.Add("Client-Id", clientId);
        request.Headers.Authorization = authorization;

        try
        {
            using HttpResponseMessage response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken)
                .ConfigureAwait(false);
            if (response.StatusCode == HttpStatusCode.TooManyRequests)
            {
                DateTimeOffset now = clock.GetUtcNow();
                TimeSpan delay = GetRateLimitDelay(response, now);
                lock (rateLimitGate)
                {
                    DateTimeOffset reset = now + delay;
                    if (reset > rateLimitedUntil)
                    {
                        rateLimitedUntil = reset;
                    }
                }

                return ForAll(logins, RateLimited(delay));
            }

            if (response.StatusCode is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
            {
                return ForAll(logins, new SourceObservation(SourceStatus.Restricted,
                    $"A Helix recusou as credenciais ou o acesso (HTTP {(int)response.StatusCode})."));
            }

            if (!response.IsSuccessStatusCode)
            {
                return ForAll(logins, new SourceObservation(SourceStatus.Unknown,
                    $"A consulta à Helix falhou (HTTP {(int)response.StatusCode})."));
            }

            await using Stream body = await response.Content.ReadAsStreamAsync(cancellationToken).ConfigureAwait(false);
            using JsonDocument json = await JsonDocument.ParseAsync(body, cancellationToken: cancellationToken).ConfigureAwait(false);
            return ParseStreams(json.RootElement, logins);
        }
        catch (Exception exception) when (exception is HttpRequestException or IOException or JsonException)
        {
            return ForAll(logins, new SourceObservation(SourceStatus.Unknown, "Falha temporária ao consultar a Helix."));
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return ForAll(logins, new SourceObservation(SourceStatus.Unknown, "A consulta à Helix excedeu o prazo."));
        }
    }

    private static Dictionary<string, SourceObservation> ParseStreams(JsonElement root, string[] logins)
    {
        if (root.ValueKind != JsonValueKind.Object || !root.TryGetProperty("data", out JsonElement data)
            || data.ValueKind != JsonValueKind.Array)
        {
            return ForAll(logins, new SourceObservation(SourceStatus.Unknown, "A Helix devolveu uma resposta inválida."));
        }

        Dictionary<string, SourceObservation> results = ForAll(logins, new SourceObservation(SourceStatus.Offline));
        foreach (JsonElement item in data.EnumerateArray())
        {
            if (item.ValueKind != JsonValueKind.Object || !item.TryGetProperty("user_login", out JsonElement user)
                || user.ValueKind != JsonValueKind.String || !item.TryGetProperty("id", out JsonElement broadcast)
                || broadcast.ValueKind != JsonValueKind.String || !item.TryGetProperty("type", out JsonElement type)
                || type.ValueKind != JsonValueKind.String)
            {
                return ForAll(logins, new SourceObservation(SourceStatus.Unknown, "A Helix devolveu uma transmissão inválida."));
            }

            string login = user.GetString()!.ToLowerInvariant();
            if (results.ContainsKey(login))
            {
                string? broadcastId = broadcast.GetString();
                results[login] = type.GetString() == "live" && !string.IsNullOrWhiteSpace(broadcastId)
                    ? new SourceObservation(SourceStatus.Online) { BroadcastId = broadcastId }
                    : new SourceObservation(SourceStatus.Unknown, "A Helix não confirmou o estado da transmissão.");
            }
        }

        return results;
    }

    private static TimeSpan GetRateLimitDelay(HttpResponseMessage response, DateTimeOffset now)
    {
        TimeSpan? retry = response.Headers.RetryAfter?.Delta ?? response.Headers.RetryAfter?.Date - now;
        if (response.Headers.TryGetValues("Ratelimit-Reset", out IEnumerable<string>? values)
            && long.TryParse(values.FirstOrDefault(), NumberStyles.None, CultureInfo.InvariantCulture, out long reset)
            && reset <= DateTimeOffset.MaxValue.ToUnixTimeSeconds())
        {
            TimeSpan untilReset = DateTimeOffset.FromUnixTimeSeconds(reset) - now;
            if (retry is null || untilReset > retry)
            {
                retry = untilReset;
            }
        }

        return retry is { } delay && delay > TimeSpan.Zero ? delay : TimeSpan.FromMinutes(1);
    }

    private static SourceObservation RateLimited(TimeSpan delay) =>
        new(SourceStatus.Unknown, "O limite de consultas da Helix foi atingido.") { RetryAfter = delay };

    private static Dictionary<string, SourceObservation> ForAll(string[] logins, SourceObservation observation) =>
        logins.ToDictionary(login => login, _ => observation, StringComparer.Ordinal);

    internal static string? GetChannelLogin(Uri url)
    {
        if (!url.IsAbsoluteUri || url.Scheme is not ("http" or "https") || !url.IsDefaultPort || url.UserInfo.Length != 0
            || url.IdnHost is not ("twitch.tv" or "www.twitch.tv"))
        {
            return null;
        }

        string path = url.AbsolutePath.TrimEnd('/');
        if (path.Length < 2)
        {
            return null;
        }

        string login = path[1..].ToLowerInvariant();
        if (login.Length is < 1 or > 25 || login.Any(character => !char.IsAsciiLetterOrDigit(character) && character != '_'))
        {
            return null;
        }

        return login is "directory" or "videos" or "clips" or "settings" or "search" or "downloads" or "login"
            or "signup" or "subscriptions" or "inventory" or "drops" or "team" or "store" or "turbo" or "moderator"
            ? null : login;
    }
}
