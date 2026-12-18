using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;

namespace StreamForge.Core;

public sealed class FFmpegRecorder
{
    private static readonly TimeSpan VersionTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan StopTimeout = TimeSpan.FromSeconds(15);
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

    public async Task<string> GetVersionAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        using var process = StartProcess(["-version"], redirectOutput: true);
        Task<string> output = process.StandardOutput.ReadToEndAsync();
        Task drainErrors = process.StandardError.BaseStream.CopyToAsync(Stream.Null);
        Task exit = process.WaitForExitAsync();

        try
        {
            await exit.WaitAsync(VersionTimeout, cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException exception)
        {
            await KillAsync(process, exit).ConfigureAwait(false);
            throw new TimeoutException("O FFmpeg não respondeu à consulta de versão.", exception);
        }
        catch (OperationCanceledException)
        {
            await KillAsync(process, exit).ConfigureAwait(false);
            throw;
        }
        finally
        {
            await Task.WhenAll(output, drainErrors).ConfigureAwait(false);
        }

        using var lines = new StringReader(await output.ConfigureAwait(false));
        string? version = lines.ReadLine();
        if (process.ExitCode != 0 || version?.StartsWith("ffmpeg version ", StringComparison.Ordinal) != true)
        {
            throw new InvalidOperationException("O executável indicado não retornou uma versão válida do FFmpeg.");
        }

        return version;
    }

    /// <summary>
    /// Records an HLS source until it ends or the stop token requests a graceful stop.
    /// A successful stop saves the recording at the requested path.
    /// </summary>
    public Task RecordAsync(string sourceUrl, string outputPath, CancellationToken stopToken = default) =>
        RecordAsync(sourceUrl, outputPath, null, stopToken);

    internal async Task RecordAsync(string sourceUrl, string outputPath, Action<TimeSpan>? reportProgress,
        CancellationToken stopToken)
    {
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
        string workingPath = Path.Combine(directory, $".{Guid.NewGuid():N}.partial.mkv");
        using var process = StartProcess(
            [
                "-hide_banner", "-loglevel", "error", "-nostats", "-n", "-stdin",
                "-progress", "pipe:1", "-stats_period", "0.5",
                "-protocol_whitelist", "http,https,tcp,tls,crypto", "-f", "hls", "-i", sourceUrl,
                "-c", "copy", "-abort_on", "empty_output", "-f", "matroska", workingPath
            ],
            redirectInput: true,
            redirectOutput: true);

        using var drainCancellation = new CancellationTokenSource();
        Task<string?> diagnostic = ReadDiagnosticAsync(process.StandardError, drainCancellation.Token);
        Task progress = ReadProgressAsync(process.StandardOutput, reportProgress, drainCancellation.Token);
        Task exit = process.WaitForExitAsync();
        string? detail;
        try
        {
            await exit.WaitAsync(stopToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopToken.IsCancellationRequested)
        {
            await StopAsync(process, exit, workingPath).ConfigureAwait(false);
        }
        finally
        {
            // A failed termination must not leave us waiting on the open pipes.
            if (!exit.IsCompletedSuccessfully)
            {
                drainCancellation.Cancel();
            }

            await Task.WhenAll(diagnostic, progress).ConfigureAwait(false);
            detail = await diagnostic.ConfigureAwait(false);
        }

        var recording = new FileInfo(workingPath);
        if (process.ExitCode != 0 || !recording.Exists || recording.Length == 0)
        {
            throw new IOException($"O FFmpeg não concluiu a gravação (código {process.ExitCode})."
                + (detail is not null ? $" {detail}" : string.Empty)
                + (recording.Exists ? $" O arquivo parcial está em {workingPath}." : string.Empty));
        }

        try
        {
            File.Move(workingPath, destination, overwrite: false);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            throw new IOException($"Não foi possível mover a gravação para {destination}."
                + $" O arquivo foi mantido em {workingPath}.", exception);
        }
    }

    private static async Task ReadProgressAsync(StreamReader output, Action<TimeSpan>? reportProgress,
        CancellationToken cancellationToken)
    {
        const string timestampKey = "out_time_us=";
        const long ticksPerMicrosecond = 10;
        try
        {
            while (await output.ReadLineAsync(cancellationToken).ConfigureAwait(false) is { } line)
            {
                if (reportProgress is not null && line.StartsWith(timestampKey, StringComparison.Ordinal)
                    && long.TryParse(line.AsSpan(timestampKey.Length), NumberStyles.Integer,
                        CultureInfo.InvariantCulture, out long microseconds)
                    && microseconds >= 0 && microseconds <= long.MaxValue / ticksPerMicrosecond)
                {
                    reportProgress(TimeSpan.FromTicks(microseconds * ticksPerMicrosecond));
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The original process error is reported by the caller.
        }
    }

    private static async Task<string?> ReadDiagnosticAsync(StreamReader errors, CancellationToken cancellationToken)
    {
        // FFmpeg can include URLs and credentials in stderr. Only fixed messages leave this method.
        const int overlap = 64;
        var buffer = new char[4096];
        int retained = 0;
        string? diagnostic = null;
        try
        {
            int read;
            while ((read = await errors.ReadAsync(buffer.AsMemory(retained), cancellationToken).ConfigureAwait(false)) > 0)
            {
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
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The original process error is reported by the caller.
        }

        return diagnostic;
    }

    private Process StartProcess(string[] arguments, bool redirectInput = false, bool redirectOutput = false)
    {
        var startInfo = new ProcessStartInfo(executable)
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardInput = redirectInput,
            RedirectStandardOutput = redirectOutput,
            RedirectStandardError = true
        };

        foreach (string argument in arguments)
        {
            startInfo.ArgumentList.Add(argument);
        }

        try
        {
            return Process.Start(startInfo)
                ?? throw new InvalidOperationException("Não foi possível iniciar o processo do FFmpeg.");
        }
        catch (Win32Exception exception)
        {
            throw new InvalidOperationException(
                "Não foi possível iniciar o FFmpeg. Verifique o PATH ou o caminho do executável.", exception);
        }
    }

    private static async Task StopAsync(Process process, Task exit, string workingPath)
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
                await process.StandardInput.WriteLineAsync("q".AsMemory(), timeout.Token).ConfigureAwait(false);
                await process.StandardInput.FlushAsync(timeout.Token).ConfigureAwait(false);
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
        }

        await exit.ConfigureAwait(false);
        return killed;
    }
}
