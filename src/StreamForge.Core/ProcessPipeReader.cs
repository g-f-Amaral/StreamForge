using System.ComponentModel;
using System.Diagnostics;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace StreamForge.Core;

internal sealed class ProcessPipeReader
{
    private static readonly TimeSpan DrainTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan InterruptTimeout = TimeSpan.FromSeconds(3);
    private const uint ThreadTerminate = 0x0001;
    private const int ErrorNotFound = 1168;

    private readonly object gate = new();
    private SafeWaitHandle? windowsThread;
    private int openThreadError;

    internal ProcessPipeReader(Func<bool, Task> read, CancellationToken cancellationToken)
    {
        // Redirected Windows process pipes use blocking I/O, including through FileStream.ReadAsync.
        Completion = OperatingSystem.IsWindows()
            ? Task.Factory.StartNew(() => ReadOnWindows(read, cancellationToken), CancellationToken.None,
                TaskCreationOptions.LongRunning, TaskScheduler.Default)
            : ReadAsync(read, false, cancellationToken);
    }

    internal Task Completion { get; }

    internal static async Task FinishAsync(bool processExited, CancellationTokenSource cancellation,
        IReadOnlyList<ProcessPipeReader> readers)
    {
        Task all = Task.WhenAll(readers.Select(reader => reader.Completion));
        if (processExited)
        {
            try
            {
                await all.WaitAsync(DrainTimeout).ConfigureAwait(false);
                return;
            }
            catch (TimeoutException)
            {
                if (all.IsCompleted)
                {
                    await all.ConfigureAwait(false);
                    return;
                }

                // A writer can retain a pipe even after the tracked process has exited.
            }
        }

        cancellation.Cancel();
        long started = Stopwatch.GetTimestamp();
        int interruptError = 0;
        while (!all.IsCompleted && Stopwatch.GetElapsedTime(started) < InterruptTimeout)
        {
            foreach (ProcessPipeReader reader in readers)
            {
                int error = reader.InterruptRead();
                if (error != 0)
                {
                    interruptError = error;
                }
            }

            // A read can begin just after the previous interruption attempt.
            await Task.WhenAny(all, Task.Delay(25)).ConfigureAwait(false);
        }

        if (!all.IsCompleted)
        {
            _ = all.ContinueWith(static task => { _ = task.Exception; }, CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            throw new IOException("Não foi possível confirmar o encerramento das leituras dos pipes do FFmpeg.",
                interruptError != 0 ? new Win32Exception(interruptError) : null);
        }

        await all.ConfigureAwait(false);
        if (processExited)
        {
            throw new IOException("Os pipes do FFmpeg permaneceram abertos após a saída do processo. As leituras foram interrompidas.");
        }
    }

    private void ReadOnWindows(Func<bool, Task> read, CancellationToken cancellationToken)
    {
        using SafeWaitHandle thread = OpenThread(ThreadTerminate, false, GetCurrentThreadId());
        int error = thread.IsInvalid ? Marshal.GetLastPInvokeError() : 0;
        lock (gate)
        {
            openThreadError = error;
            windowsThread = thread.IsInvalid ? null : thread;
        }

        try
        {
            ReadAsync(read, true, cancellationToken).GetAwaiter().GetResult();
        }
        finally
        {
            lock (gate)
            {
                windowsThread = null;
            }
        }
    }

    private static async Task ReadAsync(Func<bool, Task> read, bool synchronous, CancellationToken cancellationToken)
    {
        try
        {
            if (!cancellationToken.IsCancellationRequested)
            {
                await read(synchronous).ConfigureAwait(false);
            }
        }
        catch (Exception exception) when (cancellationToken.IsCancellationRequested
            && exception is OperationCanceledException or ObjectDisposedException or IOException)
        {
            // The shutdown operation reports why the reads were interrupted.
        }
    }

    private int InterruptRead()
    {
        lock (gate)
        {
            if (windowsThread is null)
            {
                return openThreadError;
            }

            if (CancelSynchronousIo(windowsThread))
            {
                return 0;
            }

            int error = Marshal.GetLastPInvokeError();
            return error == ErrorNotFound ? 0 : error;
        }
    }

    [DllImport("kernel32.dll")]
    private static extern uint GetCurrentThreadId();

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern SafeWaitHandle OpenThread(uint access, [MarshalAs(UnmanagedType.Bool)] bool inherit, uint threadId);

    [DllImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool CancelSynchronousIo(SafeWaitHandle thread);
}
