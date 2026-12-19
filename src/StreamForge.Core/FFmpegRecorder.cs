using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;

namespace StreamForge.Core;

public sealed class FFmpegRecorder
{
    private static readonly TimeSpan VersionTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan StopTimeout = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan ForcedExitTimeout = TimeSpan.FromSeconds(5);
    private static readonly (string Fragment, string Message)[] KnownErrors =
    [
        ("401 Unauthorized", "A fonte exige autenticação (HTTP 401)."),
        ("403 Forbidden", "A fonte recusou o acesso (HTTP 403)."),
        ("404 Not Found", "A fonte ou um segmento HLS não foi encontrado (HTTP 404)."),
        ("Connection refused", "A conexão com a fonte foi recusada."),
        ("Connection timed out", "A conexão com a fonte excedeu o tempo limite."),
        ("Failed to resolve hostname", "Não foi possível resolver o servidor da fonte."),
        ("No space left on device", "O destino ficou sem espaço disponível."),
        ("Permission denied", "O FFmpeg encontrou um erro de permissão."),
        ("Invalid data found when processing input", "O FFmpeg encontrou dados de mídia inválidos."),
        ("Could not write header", "O FFmpeg não conseguiu escrever o cabeçalho MKV.")
    ];

    private readonly string executable;

    public FFmpegRecorder(string? executablePath = null)
    {
        executable = executablePath is null ? "ffmpeg" : Path.GetFullPath(executablePath);
    }

    public Task<string> GetVersionAsync(CancellationToken cancellationToken = default) =>
        GetVersionAsync("FFmpeg", null, cancellationToken);

    internal static Task<string> GetFFprobeVersionAsync(string? executablePath, CancellationToken cancellationToken) =>
        new FFmpegRecorder(executablePath).GetVersionAsync("ffprobe", executablePath is null ? "ffprobe" : null, cancellationToken);

    private async Task<string> GetVersionAsync(string tool, string? executableOverride, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        using var process = StartProcess(["-version"], redirectOutput: true, executableOverride: executableOverride, tool: tool);
        using StreamReader output = process.StandardOutput;
        using StreamReader errors = process.StandardError;
        using var drain = new CancellationTokenSource();
        using var exitWatch = new CancellationTokenSource();
        CancellationToken drainToken = drain.Token;
        string? versionOutput = null;
        var versionReader = new ProcessPipeReader(async synchronous => versionOutput = synchronous
            ? output.ReadToEnd() : await output.ReadToEndAsync(drainToken).ConfigureAwait(false), drainToken);
        var diagnostic = new ProcessPipeReader(async synchronous =>
        {
            if (synchronous)
            {
                errors.BaseStream.CopyTo(Stream.Null);
            }
            else
            {
                await errors.BaseStream.CopyToAsync(Stream.Null, drainToken).ConfigureAwait(false);
            }
        }, drainToken);

        Task exit = process.WaitForExitAsync(exitWatch.Token);
        await WaitWithCleanupAsync(WaitForVersionAsync(process, exit, tool, cancellationToken), exit, exitWatch, drain,
            [versionReader, diagnostic]).ConfigureAwait(false);

        using var lines = new StringReader(versionOutput ?? string.Empty);
        string? version = lines.ReadLine();
        if (process.ExitCode != 0 || version?.StartsWith($"{tool.ToLowerInvariant()} version ", StringComparison.Ordinal) != true)
        {
            throw new InvalidOperationException($"O executável indicado não retornou uma versão válida de {tool}.");
        }

        return version;
    }

    private static async Task WaitForVersionAsync(Process process, Task exit, string tool, CancellationToken cancellationToken)
    {
        try
        {
            await exit.WaitAsync(VersionTimeout, cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException exception)
        {
            await KillAsync(process, exit).ConfigureAwait(false);
            throw new TimeoutException($"O executável {tool} não respondeu à consulta de versão.", exception);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            await KillAsync(process, exit).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Records an HLS source until it ends or the stop token requests a graceful stop.
    /// A successful stop saves the recording at the requested path.
    /// </summary>
    public Task RecordAsync(string sourceUrl, string outputPath, CancellationToken stopToken = default) =>
        RecordAsync(sourceUrl, outputPath, null, stopToken);

    internal async Task RecordAsync(string sourceUrl, string outputPath, Action<TimeSpan>? reportProgress,
        CancellationToken stopToken, RecordingLimits? limits = null, Action<string[], string[]>? reportFiles = null)
    {
        limits?.Validate();
        if (!Uri.TryCreate(sourceUrl, UriKind.Absolute, out Uri? source)
            || (source.Scheme != Uri.UriSchemeHttp && source.Scheme != Uri.UriSchemeHttps))
        {
            throw new ArgumentException("Informe uma URL HLS HTTP ou HTTPS válida.", nameof(sourceUrl));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(outputPath);
        string destination = Path.GetFullPath(outputPath);
        if (!Path.GetExtension(destination).Equals(".mkv", StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException("Use a extensão .mkv no arquivo de saída.", nameof(outputPath));
        }

        string directory = Path.GetDirectoryName(destination)!;
        if (!Directory.Exists(directory))
        {
            throw new DirectoryNotFoundException($"A pasta de destino não existe: {directory}");
        }

        if (File.Exists(destination) || Directory.Exists(destination))
        {
            throw new IOException($"O caminho de destino já existe: {destination}");
        }

        stopToken.ThrowIfCancellationRequested();
        SegmentedOutput? segments = limits?.SegmentDuration is not null ? new SegmentedOutput(destination) : null;
        string workingPath = segments?.WorkingDirectory ?? Path.Combine(directory, $".{Guid.NewGuid():N}.partial.mkv");
        var arguments = new List<string> { "-hide_banner", "-loglevel", "error", "-nostats", "-n", "-stdin" };
        if (reportProgress is not null)
        {
            arguments.AddRange(["-progress", "pipe:1", "-stats_period", "0.5"]);
        }

        arguments.AddRange(["-protocol_whitelist", "http,https,tcp,tls,crypto", "-f", "hls"]);
        if (limits?.MaximumDuration is not null)
        {
            // Recent HLS demuxers can include the skipped start of the live window in the input timeline.
            // Begin at the first available segment so that skipped time does not consume the -t budget.
            arguments.AddRange(["-live_start_index", "0"]);
        }

        arguments.AddRange(["-i", sourceUrl, "-c", "copy", "-abort_on", "empty_output"]);
        if (limits?.MaximumDuration is { } maximumDuration)
        {
            arguments.AddRange(["-t", RecordingLimits.Seconds(maximumDuration)]);
        }

        if (segments is not null)
        {
            segments.AddArguments(arguments, limits!.SegmentDuration!.Value);
        }
        else
        {
            arguments.AddRange(["-f", "matroska", workingPath]);
        }

        try
        {
            await RecordProcessAsync(arguments, workingPath, destination, segments, reportProgress, reportFiles, stopToken)
                .ConfigureAwait(false);
        }
        catch (Exception exception) when (segments is not null)
        {
            throw new IOException($"{exception.Message} Os segmentos gerados foram mantidos em {workingPath}.", exception);
        }
    }

    private async Task RecordProcessAsync(List<string> arguments, string workingPath, string destination,
        SegmentedOutput? segments, Action<TimeSpan>? reportProgress, Action<string[], string[]>? reportFiles,
        CancellationToken stopToken)
    {
        using var process = StartProcess(arguments, redirectInput: true, redirectOutput: reportProgress is not null,
            workingDirectory: segments?.WorkingDirectory);
        using StreamWriter input = process.StandardInput;
        using StreamReader errors = process.StandardError;
        using StreamReader? output = reportProgress is null ? null : process.StandardOutput;
        using var drain = new CancellationTokenSource();
        using var exitWatch = new CancellationTokenSource();
        CancellationToken drainToken = drain.Token;
        string? detail = null;
        var diagnostic = new ProcessPipeReader(async synchronous =>
            detail = await ReadDiagnosticAsync(errors, synchronous, drainToken).ConfigureAwait(false), drainToken);
        var readers = new List<ProcessPipeReader> { diagnostic };
        if (output is not null && reportProgress is not null)
        {
            readers.Add(new ProcessPipeReader(synchronous => ReadProgressAsync(output, reportProgress, synchronous, drainToken), drainToken));
        }

        Task exit = process.WaitForExitAsync(exitWatch.Token);
        try
        {
            await WaitWithCleanupAsync(WaitForRecordingAsync(process, input, exit, workingPath, stopToken), exit,
                exitWatch, drain, readers).ConfigureAwait(false);
        }
        catch
        {
            if (segments is not null && process.HasExited)
            {
                var (completed, partial) = segments.ReadFiles(workingPath);
                reportFiles?.Invoke(completed, partial);
            }

            throw;
        }

        if (segments is not null)
        {
            var (completed, partial) = segments.ReadFiles(workingPath);
            reportFiles?.Invoke(completed, partial);
            if (process.ExitCode != 0 || completed.Length == 0 || partial.Length != 0)
            {
                throw new IOException($"O FFmpeg não concluiu a gravação segmentada (código {process.ExitCode})."
                    + (detail is null ? string.Empty : $" {detail}"));
            }

            segments.Publish();
            reportFiles?.Invoke(completed.Select(path => Path.Combine(segments.Destination, Path.GetFileName(path))).ToArray(), []);
            return;
        }

        var recording = new FileInfo(workingPath);
        if (process.ExitCode != 0 || !recording.Exists || recording.Length == 0)
        {
            reportFiles?.Invoke([], recording.Exists ? [workingPath] : []);
            throw new IOException($"O FFmpeg não concluiu a gravação (código {process.ExitCode})."
                + (detail is not null ? $" {detail}" : string.Empty)
                + (recording.Exists ? $" O arquivo parcial está em {workingPath}." : string.Empty));
        }

        try
        {
            File.Move(workingPath, destination, overwrite: false);
            reportFiles?.Invoke([destination], []);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            reportFiles?.Invoke([workingPath], []);
            throw new IOException($"Não foi possível mover a gravação para {destination}."
                + $" O arquivo foi mantido em {workingPath}.", exception);
        }
    }

    private static async Task WaitForRecordingAsync(Process process, StreamWriter input, Task exit,
        string workingPath, CancellationToken stopToken)
    {
        try
        {
            await exit.WaitAsync(stopToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopToken.IsCancellationRequested)
        {
            await StopAsync(process, input, exit, workingPath).ConfigureAwait(false);
        }
    }

    private static async Task WaitWithCleanupAsync(Task operation, Task exit, CancellationTokenSource exitWatch,
        CancellationTokenSource drain, IReadOnlyList<ProcessPipeReader> readers)
    {
        Exception? processError = null;
        try
        {
            await operation.ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            processError = exception;
            throw;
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
                await ProcessPipeReader.FinishAsync(exit.IsCompletedSuccessfully, drain, readers).ConfigureAwait(false);
            }
            catch (Exception cleanupError) when (processError is not null)
            {
                throw new IOException($"{processError.Message} {cleanupError.Message}",
                    new AggregateException(processError, cleanupError));
            }
        }
    }

    private static async Task ReadProgressAsync(StreamReader output, Action<TimeSpan> reportProgress,
        bool synchronous, CancellationToken cancellationToken)
    {
        const string timestampKey = "out_time_us=";
        const long ticksPerMicrosecond = 10;
        while (!cancellationToken.IsCancellationRequested)
        {
            string? line = synchronous ? output.ReadLine() : await output.ReadLineAsync(cancellationToken).ConfigureAwait(false);
            if (line is null)
            {
                break;
            }

            if (line.StartsWith(timestampKey, StringComparison.Ordinal)
                && long.TryParse(line.AsSpan(timestampKey.Length), NumberStyles.Integer,
                    CultureInfo.InvariantCulture, out long microseconds)
                && microseconds >= 0 && microseconds <= long.MaxValue / ticksPerMicrosecond)
            {
                reportProgress(TimeSpan.FromTicks(microseconds * ticksPerMicrosecond));
            }
        }
    }

    private static async Task<string?> ReadDiagnosticAsync(StreamReader errors, bool synchronous,
        CancellationToken cancellationToken)
    {
        // FFmpeg can include URLs and credentials in stderr. Only fixed messages leave this method.
        const int overlap = 64;
        var buffer = new char[4096];
        int retained = 0;
        string? diagnostic = null;
        while (!cancellationToken.IsCancellationRequested)
        {
            int read = synchronous ? errors.Read(buffer, retained, buffer.Length - retained)
                : await errors.ReadAsync(buffer.AsMemory(retained), cancellationToken).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            if (diagnostic is not null)
            {
                continue;
            }

            ReadOnlySpan<char> text = buffer.AsSpan(0, retained + read);
            foreach (var (fragment, message) in KnownErrors)
            {
                if (text.Contains(fragment, StringComparison.OrdinalIgnoreCase))
                {
                    diagnostic = message;
                    break;
                }
            }

            retained = Math.Min(text.Length, overlap);
            text[^retained..].CopyTo(buffer);
        }

        return diagnostic;
    }

    private Process StartProcess(IEnumerable<string> arguments, bool redirectInput = false, bool redirectOutput = false,
        string? workingDirectory = null, string? executableOverride = null, string tool = "FFmpeg")
    {
        var startInfo = new ProcessStartInfo(executableOverride ?? executable)
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardInput = redirectInput,
            RedirectStandardOutput = redirectOutput,
            RedirectStandardError = true,
            WorkingDirectory = workingDirectory ?? string.Empty
        };

        foreach (string argument in arguments)
        {
            startInfo.ArgumentList.Add(argument);
        }

        try
        {
            return Process.Start(startInfo)
                ?? throw new InvalidOperationException($"Não foi possível iniciar o processo de {tool}.");
        }
        catch (Win32Exception exception)
        {
            throw new InvalidOperationException(
                $"Não foi possível iniciar o executável {tool}. Verifique o PATH ou o caminho do executável.", exception);
        }
    }

    private static async Task StopAsync(Process process, StreamWriter input, Task exit, string workingPath)
    {
        if (exit.IsCompleted)
        {
            await exit.ConfigureAwait(false);
            return;
        }

        using var timeout = new CancellationTokenSource(StopTimeout);
        try
        {
            try
            {
                await input.WriteLineAsync("q".AsMemory(), timeout.Token).ConfigureAwait(false);
                await input.FlushAsync(timeout.Token).ConfigureAwait(false);
            }
            catch (IOException)
            {
                // FFmpeg may close its input pipe while exiting on its own.
            }

            await exit.WaitAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException exception) when (timeout.IsCancellationRequested)
        {
            if (await KillAsync(process, exit).ConfigureAwait(false))
            {
                throw new TimeoutException(
                    $"O FFmpeg não encerrou em {StopTimeout.TotalSeconds:0} segundos e foi interrompido."
                    + (File.Exists(workingPath) ? $" O arquivo parcial está em {workingPath}." : string.Empty), exception);
            }
        }
    }

    private static async Task<bool> KillAsync(Process process, Task exit)
    {
        bool killed = false;
        if (!process.HasExited)
        {
            try
            {
                process.Kill(entireProcessTree: true);
                killed = true;
            }
            catch (InvalidOperationException) when (process.HasExited)
            {
                // The process exited between the wait and the termination attempt.
            }
            catch (Exception exception) when (exception is Win32Exception or InvalidOperationException or AggregateException)
            {
                throw new IOException($"Não foi possível confirmar o encerramento da árvore do FFmpeg (PID {process.Id}).",
                    exception);
            }
        }

        try
        {
            await exit.WaitAsync(ForcedExitTimeout).ConfigureAwait(false);
        }
        catch (TimeoutException exception)
        {
            throw new IOException($"O FFmpeg (PID {process.Id}) pode continuar ativo após a tentativa de encerramento.", exception);
        }

        return killed;
    }
}
