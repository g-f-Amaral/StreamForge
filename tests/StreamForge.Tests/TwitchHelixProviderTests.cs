using System.Net;
using System.Net.Http.Headers;
using StreamForge.Core.Monitoring;
using Xunit;

namespace StreamForge.Tests;

public sealed class TwitchHelixProviderTests
{
    [Theory]
    [InlineData("https://www.twitch.tv/Example_Channel/", true)]
    [InlineData("https://www.twitch.tv/", false)]
    [InlineData("https://www.twitch.tv/videos/42", false)]
    [InlineData("https://clips.twitch.tv/example", false)]
    [InlineData("https://www.twitch.tv.example.invalid/example", false)]
    [InlineData("https://user:password@www.twitch.tv/example", false)]
    public void RecognizesChannelAddressesOnly(string url, bool expected)
    {
        var provider = new TwitchHelixProvider("clientid", "app_token");

        Assert.Equal(expected, provider.CanHandle(new Uri(url)));
    }

    [Fact]
    public async Task QueriesChannelLoginsInOneRequestAndKeepsMediaSeparate()
    {
        var handler = new HelixHandler(request =>
        {
            Assert.Equal("api.twitch.tv", request.RequestUri?.Host);
            Assert.Equal("/helix/streams?first=2&user_login=live&user_login=offline", request.RequestUri?.PathAndQuery);
            Assert.Equal("clientid", Assert.Single(request.Headers.GetValues("Client-Id")));
            Assert.Equal(new AuthenticationHeaderValue("Bearer", "app_token"), request.Headers.Authorization);
            return Response(HttpStatusCode.OK, """{"data":[{"id":"987","user_login":"live","type":"live"}]}""");
        });
        using var client = new HttpClient(handler);
        var provider = new TwitchHelixProvider("clientid", "app_token", client);

        IReadOnlyDictionary<string, SourceObservation> observations = await provider.CheckChannelsAsync(
            [Channel("Live"), Channel("offline"), Channel("LIVE")]);

        Assert.Equal(1, handler.Calls);
        Assert.Equal(SourceStatus.Online, observations["live"].Status);
        Assert.Equal("987", observations["live"].BroadcastId);
        Assert.Null(observations["live"].RecordingUrl);
        Assert.Equal(SourceStatus.Offline, observations["offline"].Status);
    }

    [Theory]
    [InlineData(HttpStatusCode.Unauthorized, SourceStatus.Restricted)]
    [InlineData(HttpStatusCode.Forbidden, SourceStatus.Restricted)]
    [InlineData(HttpStatusCode.ServiceUnavailable, SourceStatus.Unknown)]
    [InlineData(HttpStatusCode.OK, SourceStatus.Unknown)]
    public async Task ReportsAuthorizationFailuresAndInvalidResponsesSafely(HttpStatusCode code, SourceStatus status)
    {
        var handler = new HelixHandler(_ => Response(code, """{"message":"private value"}"""));
        using var client = new HttpClient(handler);
        var provider = new TwitchHelixProvider("clientid", "app_token", client);

        SourceObservation observation = await provider.CheckAsync(Channel("live"), null, default);

        Assert.Equal(status, observation.Status);
        Assert.DoesNotContain("private value", observation.Detail ?? string.Empty);
        Assert.Equal(1, handler.Calls);
    }

    [Fact]
    public async Task SharesRateLimitAcrossSourcesUntilHelixReset()
    {
        var clock = new AdjustableClock();
        var handler = new HelixHandler(_ =>
        {
            HttpResponseMessage response = Response(HttpStatusCode.TooManyRequests, "{}");
            response.Headers.RetryAfter = new RetryConditionHeaderValue(TimeSpan.FromSeconds(5));
            response.Headers.Add("Ratelimit-Reset", "30");
            return response;
        });
        using var client = new HttpClient(handler);
        var provider = new TwitchHelixProvider("clientid", "app_token", client, clock);

        SourceObservation first = await provider.CheckAsync(Channel("first"), null, default);
        clock.UtcNow += TimeSpan.FromSeconds(10);
        SourceObservation suppressed = await provider.CheckAsync(Channel("second"), null, default);

        Assert.Equal(TimeSpan.FromSeconds(30), first.RetryAfter);
        Assert.Equal(TimeSpan.FromSeconds(20), suppressed.RetryAfter);
        Assert.Equal(1, handler.Calls);

        clock.UtcNow += TimeSpan.FromSeconds(20);
        await provider.CheckAsync(Channel("second"), null, default);
        Assert.Equal(2, handler.Calls);
    }

    private static Uri Channel(string login) => new($"https://www.twitch.tv/{login}");

    private static HttpResponseMessage Response(HttpStatusCode code, string body) =>
        new(code) { Content = new StringContent(body) };

    private sealed class HelixHandler(Func<HttpRequestMessage, HttpResponseMessage> respond) : HttpMessageHandler
    {
        public int Calls { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Calls++;
            return Task.FromResult(respond(request));
        }
    }

    private sealed class AdjustableClock : TimeProvider
    {
        public DateTimeOffset UtcNow { get; set; } = DateTimeOffset.UnixEpoch;
        public override DateTimeOffset GetUtcNow() => UtcNow;
    }
}
