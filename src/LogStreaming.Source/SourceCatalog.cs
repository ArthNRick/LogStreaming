using System.Collections.Concurrent;
using System.Threading.Channels;
using LogStreaming.Protocol;

namespace LogStreaming.Source;

internal sealed class SourceCatalog(
    SourceSettings settings, SourceStateStore store, ILogger<SourceCatalog> logger) : BackgroundService
{
    private readonly Dictionary<string, TrackedSourceFile> _files = settings.Files.ToDictionary(file => file.Id,
        file => new TrackedSourceFile(file, settings, store, logger), StringComparer.Ordinal);
    private readonly ConcurrentDictionary<TrackedSourceFile, byte> _scheduled = new();
    private readonly Channel<TrackedSourceFile> _changes = Channel.CreateUnbounded<TrackedSourceFile>(
        new UnboundedChannelOptions { SingleReader = true });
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
        var directories = _files.Values.GroupBy(file => Path.GetDirectoryName(file.FullPath) ?? Path.GetPathRoot(file.FullPath)!,
            StringComparer.OrdinalIgnoreCase)
            .Select(group => new SourceDirectoryWatch(group.Key, group.ToArray(), Schedule, logger)).ToArray();
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(settings.PollIntervalMilliseconds));
        try
        {
            ReconcileAll(directories);
            var nextPoll = timer.WaitForNextTickAsync(stoppingToken).AsTask();
            var nextChange = _changes.Reader.WaitToReadAsync(stoppingToken).AsTask();
            while (!stoppingToken.IsCancellationRequested)
            {
                await Task.WhenAny(nextPoll, nextChange);
                stoppingToken.ThrowIfCancellationRequested();

                if (nextPoll.IsCompleted)
                {
                    await nextPoll;
                    ReconcileAll(directories);
                    nextPoll = timer.WaitForNextTickAsync(stoppingToken).AsTask();
                }

                if (nextChange.IsCompleted)
                {
                    await nextChange;
                    // Bound the batch so continuous notifications cannot starve the periodic scan.
                    for (var i = 0; i < _files.Count && _changes.Reader.TryRead(out var file); i++)
                    {
                        _scheduled.TryRemove(file, out _);
                        file.Refresh(DateTimeOffset.UtcNow);
                    }

                    nextChange = _changes.Reader.WaitToReadAsync(stoppingToken).AsTask();
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            foreach (var directory in directories)
                directory.Dispose();
        }
    }

    private void ReconcileAll(SourceDirectoryWatch[] directories)
    {
        foreach (var directory in directories)
            directory.EnsureWatching();

        var now = DateTimeOffset.UtcNow;
        foreach (var file in _files.Values)
            file.Refresh(now);
    }

    private void Schedule(TrackedSourceFile file)
    {
        // Each configured file can have at most one queued notification.
        if (_scheduled.TryAdd(file, 0))
            _changes.Writer.TryWrite(file);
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
