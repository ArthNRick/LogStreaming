using LogStreaming.Protocol;

namespace LogStreaming.Source;

internal sealed class SourceCatalog(
    SourceSettings settings, SourceStateStore store, ILogger<SourceCatalog> logger) : BackgroundService
{
    private readonly Dictionary<string, TrackedSourceFile> _files = settings.Files.ToDictionary(file => file.Id,
        file => new TrackedSourceFile(file, settings, store, logger), StringComparer.Ordinal);
    private int _disposed;

    public FileEntry[] Describe()
    {
        var entries = new List<FileEntry>();
        foreach (var file in _files.Values)
            file.DescribeTo(entries);

        return entries.ToArray();
    }

    public (int StatusCode, FileGeneration? Generation) Find(string id, string generation, long offset) =>
        _files.TryGetValue(id, out var file) ? file.Find(generation, offset) : (StatusCodes.Status404NotFound, null);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(settings.PollIntervalMilliseconds));
        do
        {
            var now = DateTimeOffset.UtcNow;
            foreach (var file in _files.Values)
                file.Refresh(now);
        }
        while (await timer.WaitForNextTickAsync(stoppingToken));
    }

    public override void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
            return;

        base.Dispose();
        foreach (var file in _files.Values)
            file.Dispose();
    }
}
