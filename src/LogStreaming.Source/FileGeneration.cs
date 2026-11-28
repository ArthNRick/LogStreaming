using Microsoft.Win32.SafeHandles;

namespace LogStreaming.Source;

internal sealed class FileGeneration(string id, string identity, SafeFileHandle handle, long length) : IDisposable
{
    private GenerationSnapshot _snapshot = new(length, isComplete: false, isAvailable: true);

    public string Id { get; } = id;
    public string Identity { get; } = identity;
    public SafeFileHandle Handle { get; } = handle;
    public DateTimeOffset? QuietSince { get; set; }
    public DateTimeOffset? RetiredAt { get; set; }
    public GenerationSnapshot Snapshot => Volatile.Read(ref _snapshot);

    public void ObserveLength(long newLength)
    {
        var snapshot = Snapshot;
        if (snapshot.Length != newLength)
            Publish(new GenerationSnapshot(newLength, snapshot.IsComplete, snapshot.IsAvailable));
    }

    public void Complete(DateTimeOffset now)
    {
        RetiredAt = now;
        Publish(new GenerationSnapshot(Snapshot.Length, isComplete: true, isAvailable: true));
    }

    public void Dispose()
    {
        var snapshot = Snapshot;
        Publish(new GenerationSnapshot(snapshot.Length, snapshot.IsComplete, isAvailable: false));
        Handle.Dispose();
    }

    private void Publish(GenerationSnapshot snapshot)
    {
        var previous = Interlocked.Exchange(ref _snapshot, snapshot);
        previous.SignalChange();
    }
}

internal sealed class GenerationSnapshot(long length, bool isComplete, bool isAvailable)
{
    private readonly TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public long Length { get; } = length;
    public bool IsComplete { get; } = isComplete;
    public bool IsAvailable { get; } = isAvailable;
    public Task Changed => _changed.Task;

    public void SignalChange() => _changed.TrySetResult();
}
