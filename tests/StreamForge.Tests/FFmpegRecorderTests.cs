using StreamForge.Core;
using Xunit;

namespace StreamForge.Tests;

public sealed class FFmpegRecorderTests
{
    [Theory]
    [InlineData("not a URL")]
    [InlineData("file:///media/playlist.m3u8")]
    public async Task RecordAsyncRejectsSourcesOutsideHttp(string source)
    {
        var recorder = new FFmpegRecorder();

        var exception = await Assert.ThrowsAsync<ArgumentException>(
            () => recorder.RecordAsync(source, "recording.mkv"));

        Assert.Equal("sourceUrl", exception.ParamName);
    }

    [Fact]
    public async Task RecordAsyncPreservesAnExistingRecording()
    {
        DirectoryInfo directory = Directory.CreateTempSubdirectory();
        try
        {
            string output = Path.Combine(directory.FullName, "recording.mkv");
            await File.WriteAllTextAsync(output, "existing recording");
            var recorder = new FFmpegRecorder(Path.Combine(directory.FullName, "missing-ffmpeg"));

            await Assert.ThrowsAsync<IOException>(
                () => recorder.RecordAsync("https://example.invalid/playlist.m3u8", output));

            Assert.Equal("existing recording", await File.ReadAllTextAsync(output));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task GetVersionAsyncExplainsWhenFFmpegCannotStart()
    {
        string missingExecutable = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N"), "ffmpeg");
        var recorder = new FFmpegRecorder(missingExecutable);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => recorder.GetVersionAsync());

        Assert.Contains("FFmpeg", exception.Message);
        Assert.Contains("PATH", exception.Message);
    }
}
