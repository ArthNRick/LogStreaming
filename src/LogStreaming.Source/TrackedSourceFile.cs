using LogStreaming.Protocol;
using Microsoft.Win32.SafeHandles;

namespace LogStreaming.Source;

internal sealed class TrackedSourceFile : IDisposable
{
    private readonly SourceFileSettings _file;
    private readonly SourceSettings _settings;
    private readonly SourceStateStore _store;
    private readonly ILogger _logger;
    private readonly string _path;
    private readonly object _gate = new();
    private readonly List<FileGeneration> _rotated = [];
    private readonly Queue<string> _unavailable = new();
    private FileGeneration? _current;
    private SavedGeneration? _saved;
    private bool _inputErrorReported;

    public TrackedSourceFile(SourceFileSettings file, SourceSettings settings, SourceStateStore store, ILogger logger)
    {
        _file = file;
        _settings = settings;
        _store = store;
        _logger = logger;
        _path = Path.GetFullPath(file.Path);
        _saved = store.Read(file.Id);
    }

    public string FullPath => _path;

    public void Refresh(DateTimeOffset now)
    {
        lock (_gate)
        {
            RefreshCurrent(now);
            RefreshRotated(now);
        }
    }

    public void DescribeTo(List<FileEntry> entries)
    {
        lock (_gate)
        {
            if (_current is not null)
                entries.Add(Describe(_current));

            foreach (var generation in _rotated)
                entries.Add(Describe(generation));
        }
    }

    public (int StatusCode, FileGeneration? Generation) Find(string generationId, long offset)
    {
        lock (_gate)
        {
            var generation = _current?.Id == generationId
                ? _current
                : _rotated.Find(candidate => candidate.Id == generationId);
            if (generation is not null)
            {
                return offset > generation.Snapshot.Length
                    ? (StatusCodes.Status409Conflict, null)
                    : (StatusCodes.Status200OK, generation);
            }

            return _unavailable.Contains(generationId) || _saved?.Id == generationId
                ? (StatusCodes.Status410Gone, null)
                : (StatusCodes.Status404NotFound, null);
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _current?.Dispose();
            foreach (var generation in _rotated)
                generation.Dispose();
        }
    }

    private void RefreshCurrent(DateTimeOffset now)
    {
        var input = OpenPath(now);
        if (input is null)
            return;

        var (_, identity, length) = input.Value;
        SafeFileHandle? handle = input.Value.Handle;
        try
        {
            if (_current?.Identity == identity && length >= _current.Snapshot.Length)
            {
                if (_saved?.Length != length)
                    Save(_current.Id, identity, length);
                _current.ObserveLength(length);
                return;
            }

            var previous = _current;
            var draining = previous is null
                ? _rotated.Find(generation => generation.Identity == identity && !generation.Snapshot.IsComplete &&
                    generation.Snapshot.Length <= length)
                : null;
            var saved = _saved;
            var resume = previous is null && saved is not null && saved.Identity == identity &&
                saved.Length <= length && string.Equals(saved.SourcePath, _path, StringComparison.OrdinalIgnoreCase) &&
                !_unavailable.Contains(saved.Id) && !_rotated.Any(generation => generation.Id == saved.Id);
            var id = draining?.Id ?? (resume ? saved!.Id : Guid.NewGuid().ToString("N"));
            Save(id, identity, length);

            if (saved is not null && previous is null && draining is null && !resume &&
                !_rotated.Any(generation => generation.Id == saved.Id))
            {
                RememberUnavailable(saved.Id);
                _logger.LogWarning("Saved generation {Generation} for file {FileId} is no longer readable at its configured path.",
                    saved.Id, _file.Id);
            }

            if (previous is not null && previous.Identity == identity)
            {
                Invalidate(previous);
                _logger.LogWarning("File {FileId} shrank from {PreviousLength} to {Length} bytes. A new generation will start at zero.",
                    _file.Id, previous.Snapshot.Length, length);
            }
            else if (previous is not null)
            {
                StartDraining(previous, now);
            }

            if (draining is not null)
            {
                _rotated.Remove(draining);
                draining.QuietSince = null;
                draining.ObserveLength(length);
                _current = draining;
                return;
            }

            _current = new FileGeneration(id, identity, handle, length);
            handle = null;
            _logger.LogInformation("Opened generation {Generation} for file {FileId} at length {Length}.",
                id, _file.Id, length);
        }
        finally
        {
            handle?.Dispose();
        }
    }

    private (SafeFileHandle Handle, string Identity, long Length)? OpenPath(DateTimeOffset now)
    {
        SafeFileHandle? handle = null;
        try
        {
            handle = File.OpenHandle(_path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete,
                FileOptions.Asynchronous);
            var identity = WindowsFileIdentity.Read(handle);
            var length = RandomAccess.GetLength(handle);
            var result = (handle, identity, length);
            handle = null;
            _inputErrorReported = false;
            return result;
        }
        catch (Exception exception) when (exception is FileNotFoundException or DirectoryNotFoundException)
        {
            if (_current is not null)
            {
                StartDraining(_current, now);
                _current = null;
            }

            return null;
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            if (!_inputErrorReported)
            {
                _logger.LogWarning(exception, "Source file {FileId} could not be opened for shared reading. Polling will retry.",
                    _file.Id);
                _inputErrorReported = true;
            }

            return null;
        }
        finally
        {
            handle?.Dispose();
        }
    }

    private void RefreshRotated(DateTimeOffset now)
    {
        var quietPeriod = TimeSpan.FromMilliseconds(_settings.RotationQuietMilliseconds);
        var retention = TimeSpan.FromSeconds(_settings.RetiredGenerationRetentionSeconds);
        _rotated.RemoveAll(generation =>
        {
            try
            {
                var snapshot = generation.Snapshot;
                var length = RandomAccess.GetLength(generation.Handle);
                if (length < snapshot.Length)
                {
                    _logger.LogWarning("Rotated generation {Generation} for file {FileId} shrank before it expired.",
                        generation.Id, _file.Id);
                    Invalidate(generation);
                    return true;
                }

                if (!snapshot.IsComplete)
                {
                    if (length > snapshot.Length)
                    {
                        generation.ObserveLength(length);
                        generation.QuietSince = now;
                    }

                    if (now - generation.QuietSince >= quietPeriod)
                        generation.Complete(now);
                }
                else if (length > snapshot.Length)
                {
                    _logger.LogWarning("Rotated generation {Generation} for file {FileId} grew after its quiet period. Increase Source:RotationQuietMilliseconds for this writer.",
                        generation.Id, _file.Id);
                    Invalidate(generation);
                    return true;
                }

                if (generation.RetiredAt is null || now - generation.RetiredAt < retention)
                    return false;
            }
            catch (IOException exception)
            {
                _logger.LogWarning(exception, "Rotated generation {Generation} for file {FileId} is unavailable.",
                    generation.Id, _file.Id);
            }

            Invalidate(generation);
            return true;
        });
    }

    private void StartDraining(FileGeneration generation, DateTimeOffset now)
    {
        generation.QuietSince = now;
        if (_rotated.Count == _settings.MaxRetiredGenerationsPerFile)
        {
            Invalidate(_rotated[0]);
            _rotated.RemoveAt(0);
        }

        _rotated.Add(generation);
    }

    private void Invalidate(FileGeneration generation)
    {
        generation.Dispose();
        RememberUnavailable(generation.Id);
    }

    private void RememberUnavailable(string generation)
    {
        _unavailable.Enqueue(generation);
        if (_unavailable.Count > _settings.MaxRetiredGenerationsPerFile)
            _unavailable.Dequeue();
    }

    private FileEntry Describe(FileGeneration generation)
    {
        var snapshot = generation.Snapshot;
        return new FileEntry(_file.Id, _file.RelativePath, generation.Id, !snapshot.IsComplete,
            snapshot.IsComplete ? snapshot.Length : null);
    }

    private void Save(string id, string identity, long length)
    {
        var saved = new SavedGeneration(_path, id, identity, length);
        _store.Write(_file.Id, saved);
        _saved = saved;
    }
}
