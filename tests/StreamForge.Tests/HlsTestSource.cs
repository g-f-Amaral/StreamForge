using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace StreamForge.Tests;

internal sealed class HlsTestSource : IAsyncDisposable
{
    private const int SegmentCount = 18;
    private readonly DirectoryInfo directory;
    private readonly string media;
    private readonly string output;
    private readonly TcpListener listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource shutdown = new();
    private readonly Lazy<Stopwatch> liveTime = new(Stopwatch.StartNew);
    private readonly ConcurrentDictionary<string, int> requestCounts = new();
    private readonly ConcurrentDictionary<string, FixtureResponse> responses = new();
    private Task server = Task.CompletedTask;

    private HlsTestSource(DirectoryInfo directory)
    {
        this.directory = directory;
        media = Directory.CreateDirectory(Path.Combine(directory.FullName, "media")).FullName;
        output = Directory.CreateDirectory(Path.Combine(directory.FullName, "output")).FullName;
    }

    public static async Task<HlsTestSource> StartAsync(bool generateMedia = true)
    {
        var source = new HlsTestSource(Directory.CreateTempSubdirectory("streamforge-hls-"));
        try
        {
            if (generateMedia)
            {
                await source.GenerateMediaAsync("", "480x270");
            }

            source.listener.Start();
            source.server = source.ServeAsync();
            return source;
        }
        catch
        {
            await source.DisposeAsync();
            throw;
        }
    }

    public Task GenerateLowVariantAsync() => GenerateMediaAsync("low-", "320x180");

    private Task GenerateMediaAsync(string prefix, string resolution) =>
        FFmpegRecorderIntegrationTests.RunToolAsync("ffmpeg",
            ["-nostdin", "-v", "error", "-f", "lavfi", "-i", $"testsrc2=size={resolution}:rate=12",
             "-f", "lavfi", "-i", "sine=frequency=440", "-t", SegmentCount.ToString(),
             "-c:v", "mpeg2video", "-b:v", "2M", "-g", "12", "-c:a", "aac",
             "-f", "hls", "-hls_time", "1", "-hls_list_size", "0",
             "-hls_segment_filename", Path.Combine(media, $"{prefix}segment%d.ts"),
             Path.Combine(media, $"{prefix}vod.m3u8")]);

    public string Url(string name) => $"http://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}/{name}";

    public string Destination(string name) => Path.Combine(output, name);

    public IEnumerable<FileInfo> PartialFiles() => new DirectoryInfo(output).EnumerateFiles("*.partial.mkv");

    public string RequestSummary() => string.Join(", ", requestCounts.Select(entry => $"{entry.Key}={entry.Value}"));

    public void SetResponse(string name, string body, string status = "200 OK", int? retryAfter = null) =>
        responses[name] = new FixtureResponse(status, Encoding.UTF8.GetBytes(body), retryAfter);

    public void ClearResponse(string name) => responses.TryRemove(name, out _);

    public async ValueTask DisposeAsync()
    {
        await shutdown.CancelAsync();
        try
        {
            await server;
        }
        finally
        {
            listener.Stop();
            shutdown.Dispose();
            directory.Delete(recursive: true);
        }
    }

    private async Task ServeAsync()
    {
        var requests = new List<Task>();
        try
        {
            while (!shutdown.IsCancellationRequested)
            {
                TcpClient client = await listener.AcceptTcpClientAsync(shutdown.Token);
                requests.RemoveAll(request => request.IsCompletedSuccessfully);
                requests.Add(HandleClientAsync(client));
            }
        }
        catch (OperationCanceledException) when (shutdown.IsCancellationRequested)
        {
        }
        finally
        {
            await Task.WhenAll(requests);
        }
    }

    private async Task HandleClientAsync(TcpClient client)
    {
        using (client)
        {
            try
            {
                await RespondAsync(client.GetStream(), shutdown.Token);
            }
            catch (OperationCanceledException) when (shutdown.IsCancellationRequested)
            {
                // The fixture is shutting down.
            }
            catch (IOException)
            {
                // FFmpeg may close a connection when a recording is stopped.
            }
        }
    }

    private async Task RespondAsync(NetworkStream stream, CancellationToken cancellationToken)
    {
        using var input = new StreamReader(stream, Encoding.ASCII, leaveOpen: true);
        string? request = await input.ReadLineAsync(cancellationToken);
        if (request is null)
        {
            return;
        }

        while (!string.IsNullOrEmpty(await input.ReadLineAsync(cancellationToken)))
        {
        }

        string name = request.Split(' ')[1].Split('?')[0].TrimStart('/');
        requestCounts.AddOrUpdate(name, 1, static (_, count) => count + 1);
        byte[]? body;
        responses.TryGetValue(name, out FixtureResponse? response);
        if (response is not null)
        {
            body = response.Body;
        }
        else if (name is "live.m3u8" or "low-live.m3u8" or "stalled.m3u8")
        {
            body = Encoding.ASCII.GetBytes(CreateLivePlaylist(stalled: name == "stalled.m3u8", prefix: name == "low-live.m3u8" ? "low-" : ""));
        }
        else
        {
            string path = Path.Combine(media, Path.GetFileName(name));
            body = File.Exists(path) ? await File.ReadAllBytesAsync(path, cancellationToken) : null;
        }

        string status = response?.Status ?? (body is null ? "404 Not Found" : "200 OK");
        string contentType = name.EndsWith(".m3u8", StringComparison.Ordinal)
            ? "application/vnd.apple.mpegurl" : "video/mp2t";
        string retryAfter = response?.RetryAfter is { } seconds ? $"Retry-After: {seconds}\r\n" : string.Empty;
        await stream.WriteAsync(Encoding.ASCII.GetBytes($"HTTP/1.1 {status}\r\nConnection: close\r\n"
            + $"Content-Length: {body?.Length ?? 0}\r\nContent-Type: {contentType}\r\n{retryAfter}\r\n"), cancellationToken);
        if (body is not null)
        {
            await stream.WriteAsync(body, cancellationToken);
        }
    }

    private string CreateLivePlaylist(bool stalled, string prefix)
    {
        int sequence = stalled ? 0 : (int)liveTime.Value.Elapsed.TotalSeconds;
        var playlist = new StringBuilder("#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:1\n");
        playlist.Append($"#EXT-X-MEDIA-SEQUENCE:{sequence}\n");
        for (int segment = sequence; segment < sequence + 5; segment++)
        {
            int index = segment % SegmentCount;
            if (segment > 0 && index == 0)
            {
                playlist.Append("#EXT-X-DISCONTINUITY\n");
            }

            playlist.Append($"#EXTINF:1.000000,\n{prefix}segment{index}.ts\n");
        }

        return playlist.ToString();
    }

    private sealed record FixtureResponse(string Status, byte[] Body, int? RetryAfter);
}
