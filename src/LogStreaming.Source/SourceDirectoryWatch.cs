using System.ComponentModel;

namespace LogStreaming.Source;

internal sealed class SourceDirectoryWatch(string path, TrackedSourceFile[] files,
    Action<TrackedSourceFile> schedule, ILogger logger) : IDisposable
{
    private readonly ILookup<string, TrackedSourceFile> _byName = files.ToLookup(
        file => Path.GetFileName(file.FullPath), StringComparer.OrdinalIgnoreCase);
    private FileSystemWatcher? _watcher;
    private int _restartRequested;
    private bool _startErrorReported;

    public void EnsureWatching()
    {
        if (Interlocked.Exchange(ref _restartRequested, 0) != 0)
            Dispose();

        if (_watcher is not null || !Directory.Exists(path))
            return;

        FileSystemWatcher? watcher = null;
        try
        {
            watcher = new FileSystemWatcher(path)
            {
                NotifyFilter = NotifyFilters.FileName | NotifyFilters.Size | NotifyFilters.LastWrite
            };
            watcher.Created += OnChanged;
            watcher.Changed += OnChanged;
            watcher.Deleted += OnChanged;
            watcher.Renamed += OnRenamed;
            watcher.Error += OnError;
            watcher.EnableRaisingEvents = true;
            _watcher = watcher;
            _startErrorReported = false;
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or ArgumentException or Win32Exception)
        {
            watcher?.Dispose();
            if (!_startErrorReported)
            {
                logger.LogWarning(exception, "Could not watch source directory {Directory}. Periodic checks will continue.", path);
                _startErrorReported = true;
            }
        }
    }

    private void OnChanged(object sender, FileSystemEventArgs args) => Schedule(args.Name);

    private void OnRenamed(object sender, RenamedEventArgs args)
    {
        Schedule(args.OldName);
        Schedule(args.Name);
    }

    private void Schedule(string? name)
    {
        if (name is null)
            return;

        foreach (var file in _byName[name])
            schedule(file);
    }

    private void OnError(object sender, ErrorEventArgs args)
    {
        if (Interlocked.Exchange(ref _restartRequested, 1) == 0)
            logger.LogWarning(args.GetException(), "Source directory notifications were interrupted for {Directory}. Rescanning files.", path);

        foreach (var file in files)
            schedule(file);
    }

    public void Dispose()
    {
        _watcher?.Dispose();
        _watcher = null;
    }
}
