using Microsoft.Win32.SafeHandles;

namespace LogStreaming.Source;

internal sealed class FileGeneration(string id, string identity, SafeFileHandle handle, long length) : IDisposable
{
    private GenerationSnapshot _snapshot = new(length, IsComplete: false, IsAvailable: true);

    public string Id { get; } = id;
    public string Identity { get; } = identity;
    public SafeFileHandle Handle { get; } = handle;
    public DateTimeOffset? QuietSince { get; set; }
    public DateTimeOffset? RetiredAt { get; set; }
    public GenerationSnapshot Snapshot => Volatile.Read(ref _snapshot);

    public void ObserveLength(long newLength)
    {
        if (Snapshot.Length != newLength)
            Volatile.Write(ref _snapshot, Snapshot with { Length = newLength });
    }

    public void Complete(DateTimeOffset now)
    {
        RetiredAt = now;
        Volatile.Write(ref _snapshot, Snapshot with { IsComplete = true });
    }

    public void Dispose()
    {
        Volatile.Write(ref _snapshot, Snapshot with { IsAvailable = false });
        Handle.Dispose();
    }
}

internal sealed record GenerationSnapshot(long Length, bool IsComplete, bool IsAvailable);
