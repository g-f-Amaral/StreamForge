using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using StreamForge.Core;
using Xunit;

namespace StreamForge.Tests;

[Collection("FFmpeg processes")]
public sealed class FFmpegRecorderIntegrationTests
{
    private readonly FFmpegRecorder recorder = new();

    [FFmpegIntegrationFact]
    public async Task RecordsPlayableMkvAndPreservesSourceStreams()
    {
        await using var source = await HlsTestSource.StartAsync();
        string destination = source.Destination("complete.mkv");
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        Assert.StartsWith("ffmpeg version ", await recorder.GetVersionAsync(stop.Token));
        await recorder.RecordAsync(source.Url("vod.m3u8"), destination, stop.Token);

        await AssertPlayableAsync(destination);
        string[] hashArguments = ["-map", "0:v:0", "-map", "0:a:0", "-f", "streamhash", "-"];
        string inputHash = await RunToolAsync("ffmpeg", ["-v", "error", "-i", source.Url("vod.m3u8"), .. hashArguments]);
        string outputHash = await RunToolAsync("ffmpeg", ["-v", "error", "-i", destination, .. hashArguments]);
        Assert.Equal(inputHash, outputHash);
        Assert.Empty(source.PartialFiles());
    }

    [FFmpegIntegrationFact]
    public async Task StopsLiveRecordingAndFinalizesMkv()
    {
        await using var source = await HlsTestSource.StartAsync();
        string destination = source.Destination("stopped.mkv");

        await StopActiveRecordingAsync(source, "live.m3u8", destination);

        await AssertPlayableAsync(destination);
        Assert.Empty(source.PartialFiles());
    }

    [FFmpegIntegrationFact]
    public async Task RepeatedStopsFinalizeFilesAndLeaveNoRecordingProcess()
    {
        await using var manager = new RecordingManager(recorder);
        for (int cycle = 0; cycle < 3; cycle++)
        {
            await using var source = await HlsTestSource.StartAsync();
            string destination = source.Destination("cycle.mkv");
            Recording recording = manager.StartRecording(source.Url("live.m3u8"), destination);
            using var readiness = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            while (!recording.Completion.IsCompleted && recording.GetSnapshot().MediaDuration == TimeSpan.Zero)
            {
                await Task.Delay(50, readiness.Token);
            }

            Assert.Equal(RecordingStatus.Recording, recording.GetSnapshot().Status);
            using Process? child = OperatingSystem.IsLinux() || OperatingSystem.IsWindows()
                ? await GetRecordingProcessAsync() : null;
            RecordingSnapshot result = await recording.StopAsync().WaitAsync(TimeSpan.FromSeconds(25));

            Assert.Equal(RecordingStatus.Stopped, result.Status);
            Assert.Empty(manager.GetActiveRecordings());
            if (child is not null)
            {
                Assert.True(child.HasExited, $"FFmpeg process {child.Id} survived cycle {cycle + 1}.");
            }
            await AssertPlayableAsync(destination);
            Assert.Empty(source.PartialFiles());
        }
    }

    [FFmpegIntegrationFact]
    public async Task TimesOutWhenLiveSourceStopsAdvancingAndKeepsPartialFile()
    {
        await using var source = await HlsTestSource.StartAsync();
        string destination = source.Destination("stalled.mkv");

        var error = await Assert.ThrowsAsync<TimeoutException>(
            () => StopActiveRecordingAsync(source, "stalled.m3u8", destination));

        FileInfo partial = Assert.Single(source.PartialFiles());
        Assert.True(partial.Length > 0);
        Assert.Contains(partial.FullName, error.Message);
        Assert.False(File.Exists(destination));
    }

    [FFmpegIntegrationFact]
    public async Task PreservesBothFilesWhenDestinationAppearsDuringRecording()
    {
        await using var source = await HlsTestSource.StartAsync();
        string destination = source.Destination("conflict.mkv");

        var error = await Assert.ThrowsAsync<IOException>(() => StopActiveRecordingAsync(
            source, "live.m3u8", destination, () => File.WriteAllTextAsync(destination, "existing recording")));

        FileInfo partial = Assert.Single(source.PartialFiles());
        Assert.Equal("existing recording", await File.ReadAllTextAsync(destination));
        Assert.Contains(partial.FullName, error.Message);
        await AssertPlayableAsync(partial.FullName);
    }

    [FFmpegIntegrationFact]
    public async Task ReportsSafeHttpDiagnosticWithoutSourceCredentials()
    {
        await using var source = await HlsTestSource.StartAsync();
        string destination = source.Destination("missing.mkv");
        string url = source.Url("missing.m3u8?token=private-source-token");
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var error = await Assert.ThrowsAsync<IOException>(() => recorder.RecordAsync(url, destination, stop.Token));

        Assert.Contains("HTTP 404", error.Message);
        Assert.DoesNotContain("private-source-token", error.ToString());
        Assert.DoesNotContain(source.Url(""), error.ToString());
        Assert.False(File.Exists(destination));
    }

    private async Task StopActiveRecordingAsync(HlsTestSource source, string playlist, string destination,
        Func<Task>? beforeStop = null)
    {
        using var stop = new CancellationTokenSource();
        using var readiness = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        Task recording = recorder.RecordAsync(source.Url(playlist), destination, stop.Token);
        Process? child = null;
        bool readyToStop = false;
        try
        {
            while (!recording.IsCompleted && !readiness.IsCancellationRequested && !source.PartialFiles().Any(HasWrittenData))
            {
                await Task.Delay(50);
            }

            Assert.False(readiness.IsCancellationRequested, $"FFmpeg did not write data. HTTP requests: {source.RequestSummary()}");
            Assert.False(recording.IsCompleted, "Expected the HLS recording to still be active.");
            if (OperatingSystem.IsLinux() || OperatingSystem.IsWindows())
            {
                child = await GetRecordingProcessAsync();
            }

            if (beforeStop is not null)
            {
                await beforeStop();
            }

            readyToStop = true;
        }
        finally
        {
            using (child)
            {
                await stop.CancelAsync();
                try
                {
                    Task completion = recording.WaitAsync(TimeSpan.FromSeconds(25));
                    if (readyToStop)
                    {
                        await completion;
                    }
                    else
                    {
                        // Preserve the readiness failure if cleanup also throws.
                        await completion.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                    }
                }
                finally
                {
                    if (child is not null)
                    {
                        Assert.True(child.HasExited, $"FFmpeg process {child.Id} survived after RecordAsync returned.");
                    }
                }
            }
        }
    }

    private static bool HasWrittenData(FileInfo file)
    {
        try
        {
            // Directory entries on Windows can report a stale length while FFmpeg holds the file open.
            using var stream = File.Open(file.FullName, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            return stream.Length > 0;
        }
        catch (FileNotFoundException)
        {
            // FFmpeg can finish and the recorder move the file after enumeration.
            return false;
        }
    }

    private static async Task<Process> GetRecordingProcessAsync()
    {
        if (OperatingSystem.IsWindows())
        {
            string command = "Get-CimInstance -ClassName Win32_Process "
                + $"-Filter \"ParentProcessId = {Environment.ProcessId} AND Name = 'ffmpeg.exe'\" "
                + "| Select-Object -ExpandProperty ProcessId";
            string output = await RunToolAsync("powershell.exe", ["-NoProfile", "-NonInteractive", "-Command", command]);
            string pid = Assert.Single(output.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
            return Process.GetProcessById(int.Parse(pid, CultureInfo.InvariantCulture));
        }

        // Parent IDs in /proc distinguish this recording from unrelated FFmpeg processes.
        int? childId = null;
        string parent = $"PPid:\t{Environment.ProcessId}";
        foreach (Process candidate in Process.GetProcessesByName("ffmpeg"))
        {
            using (candidate)
            {
                try
                {
                    if (File.ReadLines($"/proc/{candidate.Id}/status").Contains(parent))
                    {
                        Assert.Null(childId);
                        childId = candidate.Id;
                    }
                }
                catch (FileNotFoundException)
                {
                    // An unrelated process can exit during enumeration.
                }
                catch (DirectoryNotFoundException)
                {
                    // Its PID directory may already be gone.
                }
            }
        }

        Assert.NotNull(childId);
        return Process.GetProcessById(childId.Value);
    }

    internal static async Task AssertPlayableAsync(string path)
    {
        Assert.True(new FileInfo(path).Length > 0);
        await RunToolAsync("ffmpeg", ["-v", "error", "-xerror", "-i", path, "-f", "null", "-"]);
        try
        {
            string probe = await RunToolAsync("ffprobe", ["-v", "error", "-show_entries",
                "format=format_name:stream=codec_name", "-of", "default=noprint_wrappers=1", path]);
            Assert.Contains("format_name=matroska", probe);
            Assert.Contains("codec_name=mpeg2video", probe);
            Assert.Contains("codec_name=aac", probe);
        }
        catch (Win32Exception exception) when (exception.NativeErrorCode is 2 or 3)
        {
            // The decoding check above also works with FFmpeg installations without FFprobe.
        }
    }

    internal static async Task<string> RunToolAsync(string executable, string[] arguments)
    {
        var start = new ProcessStartInfo(executable)
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true
        };
        foreach (string argument in arguments)
        {
            start.ArgumentList.Add(argument);
        }

        using Process process = Process.Start(start) ?? throw new InvalidOperationException($"Cannot run {executable}.");
        Task<string> output = process.StandardOutput.ReadToEndAsync();
        Task<string> errors = process.StandardError.ReadToEndAsync();
        Task exit = process.WaitForExitAsync();
        try
        {
            await exit.WaitAsync(TimeSpan.FromSeconds(30));
        }
        catch (TimeoutException)
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
            }

            await exit;
            throw;
        }

        Assert.True(process.ExitCode == 0, $"{executable} exited with {process.ExitCode}: {await errors}");
        return await output;
    }
}

[AttributeUsage(AttributeTargets.Method)]
public sealed class FFmpegIntegrationFactAttribute : FactAttribute
{
    public FFmpegIntegrationFactAttribute()
    {
        if (Environment.GetEnvironmentVariable("STREAMFORGE_RUN_INTEGRATION_TESTS") != "1")
        {
            Skip = "Set STREAMFORGE_RUN_INTEGRATION_TESTS=1 to run with a local FFmpeg installation.";
        }
    }
}
