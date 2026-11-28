namespace LogStreaming.Protocol;

public sealed record FileEntry(
    string Id,
    string RelativePath,
    string Generation,
    bool IsActive = true,
    long? Length = null);
