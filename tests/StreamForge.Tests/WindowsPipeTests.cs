using System.Diagnostics;
using StreamForge.Core;
using Xunit;

namespace StreamForge.Tests;

public sealed class WindowsPipeTests
{
    [WindowsFact]
    public async Task DisposingProcessAndStreamDoesNotInterruptBlockedSynchronousRead()
    {
        using Process process = StartSilentProcess();
        using Process child = Process.GetProcessById(process.Id);
        using StreamWriter input = process.StandardInput;
        using StreamReader output = process.StandardOutput;
        Task blocked = Task.CompletedTask;
        try
        {
            Assert.Equal("ready", (await output.ReadLineAsync().WaitAsync(TimeSpan.FromSeconds(10)))?.Trim());
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            blocked = Task.Factory.StartNew(() =>
            {
                entered.SetResult();
                return output.ReadLine();
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.ThrowsAsync<TimeoutException>(() => blocked.WaitAsync(TimeSpan.FromMilliseconds(250)));
            process.Dispose();
            await Task.Run(output.Dispose).WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.ThrowsAsync<TimeoutException>(() => blocked.WaitAsync(TimeSpan.FromMilliseconds(250)));
        }
        finally
        {
            if (!child.HasExited)
            {
                child.Kill();
            }

            await child.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
            await blocked.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        Assert.True(blocked.IsCompleted);
    }

    [WindowsFact]
    public async Task InterruptsAndJoinsPipeReaderWhileWriterRemainsOpen()
    {
        using Process process = StartSilentProcess();
        using StreamWriter input = process.StandardInput;
        using StreamReader output = process.StandardOutput;
        using var cancellation = new CancellationTokenSource();
        ProcessPipeReader? reader = null;
        try
        {
            Assert.Equal("ready", (await output.ReadLineAsync().WaitAsync(TimeSpan.FromSeconds(10)))?.Trim());
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            reader = new ProcessPipeReader(synchronous =>
            {
                Assert.True(synchronous);
                entered.SetResult();
                output.ReadLine();
                return Task.CompletedTask;
            }, cancellation.Token);

            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.ThrowsAsync<TimeoutException>(() => reader.Completion.WaitAsync(TimeSpan.FromMilliseconds(250)));

            await ProcessPipeReader.FinishAsync(processExited: false, cancellation, [reader]);

            Assert.True(reader.Completion.IsCompletedSuccessfully);
            Assert.False(process.HasExited);
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill();
            }

            await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
            if (reader is not null)
            {
                await reader.Completion.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
    }

    private static Process StartSilentProcess() =>
        Process.Start(new ProcessStartInfo("cmd.exe", "/d /c \"echo ready & set /p unused=\"")
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardInput = true,
            RedirectStandardOutput = true
        })!;
}

[AttributeUsage(AttributeTargets.Method)]
public sealed class WindowsFactAttribute : FactAttribute
{
    public WindowsFactAttribute()
    {
        if (!OperatingSystem.IsWindows())
        {
            Skip = "Requires native Windows process pipes.";
        }
    }
}
