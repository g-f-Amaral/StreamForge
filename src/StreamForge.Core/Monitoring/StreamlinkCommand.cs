using System.Diagnostics;
using System.Text;

namespace StreamForge.Core.Monitoring;

internal sealed class StreamlinkCommand(string executable, IReadOnlyList<string> prefix, TimeSpan timeout)
{
    private const int OutputLimit = 256 * 1024;
    private const int ErrorLimit = 16 * 1024;
    private static readonly TimeSpan ExitTimeout = TimeSpan.FromSeconds(3);
    private static readonly string[] Flags =
    [
        "--no-config", "--no-plugin-cache", "--no-plugin-sideloading", "--webbrowser=no",
        "--http-ignore-env", "--auto-version-check=no", "--retry-streams", "0"
    ];

    internal async Task<StreamlinkResult> RunAsync(string[] arguments, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var start = new ProcessStartInfo(executable)
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true
        };
        foreach (string argument in prefix.Concat(Flags).Concat(arguments))
        {
            start.ArgumentList.Add(argument);
        }

        using Process process = Process.Start(start) ?? throw new IOException("Não foi possível iniciar o Streamlink.");
        using StreamReader stdout = process.StandardOutput;
        using StreamReader stderr = process.StandardError;
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        using var drain = new CancellationTokenSource();
        using var exitWatch = new CancellationTokenSource();
        CancellationToken drainToken = drain.Token;
        budget.CancelAfter(timeout);

        Capture output = default;
        Capture errors = default;
        var outputReader = new ProcessPipeReader(async synchronous =>
            output = await CaptureAsync(stdout, OutputLimit, synchronous, drainToken).ConfigureAwait(false), drainToken);
        var errorReader = new ProcessPipeReader(async synchronous =>
            errors = await CaptureAsync(stderr, ErrorLimit, synchronous, drainToken).ConfigureAwait(false), drainToken);
        Task exit = process.WaitForExitAsync(exitWatch.Token);
        Exception? stopFailure = null;
        try
        {
            await exit.WaitAsync(budget.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (budget.IsCancellationRequested)
        {
            try
            {
                await StopAsync(process, exit).ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is InvalidOperationException or System.ComponentModel.Win32Exception
                or AggregateException or TimeoutException)
            {
                stopFailure = exception;
            }

            if (stopFailure is null)
            {
                cancellationToken.ThrowIfCancellationRequested();
                throw new TimeoutException("A consulta do Streamlink excedeu o prazo.");
            }
        }
        finally
        {
            if (!exit.IsCompleted)
            {
                await exitWatch.CancelAsync().ConfigureAwait(false);
            }

            await exit.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            try
            {
                await ProcessPipeReader.FinishAsync(exit.IsCompletedSuccessfully, drain, [outputReader, errorReader])
                    .ConfigureAwait(false);
            }
            catch (IOException exception)
            {
                if (stopFailure is not null)
                {
                    stopFailure = new AggregateException(stopFailure, exception);
                }
                else
                {
                    throw new StreamlinkShutdownException("A consulta falhou durante o fechamento dos pipes do Streamlink.", exception);
                }
            }
        }

        if (stopFailure is not null)
        {
            throw new StreamlinkShutdownException("Não foi possível confirmar o encerramento da árvore do Streamlink.", stopFailure);
        }

        return new StreamlinkResult(process.ExitCode, output.Text, errors.Text, output.Truncated || errors.Truncated);
    }

    private static async Task StopAsync(Process process, Task exit)
    {
        if (!process.HasExited)
        {
            try
            {
                process.Kill(entireProcessTree: true);
            }
            catch (InvalidOperationException) when (process.HasExited)
            {
                // The process exited before the termination request reached it.
            }
        }

        await exit.WaitAsync(ExitTimeout).ConfigureAwait(false);
    }

    private static async Task<Capture> CaptureAsync(StreamReader reader, int limit, bool synchronous,
        CancellationToken cancellationToken)
    {
        var captured = new StringBuilder();
        var buffer = new char[4096];
        bool truncated = false;
        while (!cancellationToken.IsCancellationRequested)
        {
            int read = synchronous ? reader.Read(buffer, 0, buffer.Length)
                : await reader.ReadAsync(buffer.AsMemory(), cancellationToken).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            int toKeep = Math.Min(read, limit - captured.Length);
            captured.Append(buffer, 0, toKeep);
            truncated |= toKeep < read;
        }

        return new Capture(captured.ToString(), truncated);
    }

    private readonly record struct Capture(string Text, bool Truncated);
}

internal sealed record StreamlinkResult(int ExitCode, string Output, string Errors, bool Truncated);

internal sealed class StreamlinkShutdownException(string message, Exception innerException) : IOException(message, innerException);
