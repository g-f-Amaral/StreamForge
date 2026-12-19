namespace StreamForge.Core;

internal sealed class SegmentedOutput
{
    private const string ListName = "segments.txt";
    private const string Pattern = "segment-%06d.mkv";

    public SegmentedOutput(string destination)
    {
        Destination = Path.ChangeExtension(destination, null);
        if (File.Exists(Destination) || Directory.Exists(Destination))
        {
            throw new IOException($"O caminho de destino já existe: {Destination}");
        }

        WorkingDirectory = Path.Combine(Path.GetDirectoryName(destination)!, $".{Guid.NewGuid():N}.partial");
        Directory.CreateDirectory(WorkingDirectory);
    }

    public string Destination { get; }
    public string WorkingDirectory { get; }

    public void AddArguments(List<string> arguments, TimeSpan segmentDuration) =>
        arguments.AddRange(["-f", "segment", "-segment_format", "matroska",
            "-segment_time", RecordingLimits.Seconds(segmentDuration), "-reset_timestamps", "1",
            "-segment_start_number", "1", "-segment_list_type", "flat", "-segment_list", ListName, Pattern]);

    public (string[] Completed, string[] Partial) ReadFiles(string directory)
    {
        string listPath = Path.Combine(directory, ListName);
        var listed = File.Exists(listPath) ? File.ReadAllLines(listPath).ToHashSet(StringComparer.Ordinal) : [];
        string[] files = Directory.EnumerateFiles(directory, "segment-*.mkv")
            .OrderBy(path => path, StringComparer.Ordinal).ToArray();
        return (files.Where(path => listed.Contains(Path.GetFileName(path))).ToArray(),
            files.Where(path => !listed.Contains(Path.GetFileName(path))).ToArray());
    }

    public void Publish() => Directory.Move(WorkingDirectory, Destination);
}
