using LogStreaming.Protocol;

namespace LogStreaming.Receiver;

internal sealed class BackupStorage : IDisposable
{
    private const string LockFileName = ".logstreaming.lock";
    private readonly string _root;
    private readonly FileStream _lock;

    public BackupStorage(string root)
    {
        _root = root;
        CreateCheckedAbsoluteDirectory(root);
        var lockPath = Path.Combine(root, LockFileName);
        FileExists(lockPath);
        _lock = new FileStream(lockPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
    }

    public GenerationFile Open(FileEntry entry)
    {
        var directory = _root;
        foreach (var segment in entry.RelativePath.Split('/'))
        {
            directory = Path.Combine(directory, segment);
            CreateCheckedDirectory(directory);
        }

        var prefix = Path.Combine(directory, entry.Generation);
        return GenerationFile.Open(prefix + ".bin", prefix + ".checkpoint.json", entry);
    }

    public void Dispose() => _lock.Dispose();

    public static bool IsValidEntry(FileEntry entry) =>
        ReplicationPath.IsIdentifier(entry.Id) && ReplicationPath.IsIdentifier(entry.Generation) &&
        ReplicationPath.IsValid(entry.RelativePath) &&
        (entry.IsActive || entry.Length.HasValue) && entry.Length is not < 0;

    private static void CreateCheckedAbsoluteDirectory(string path)
    {
        var current = Path.GetPathRoot(path)!;
        foreach (var segment in path[current.Length..].Split(
            [Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar], StringSplitOptions.RemoveEmptyEntries))
        {
            current = Path.Combine(current, segment);
            CreateCheckedDirectory(current);
        }
    }

    private static void CreateCheckedDirectory(string path)
    {
        var attributes = GetAttributesIfExists(path);
        if (attributes is null)
        {
            Directory.CreateDirectory(path);
            attributes = File.GetAttributes(path);
        }

        if ((attributes.Value & (FileAttributes.Directory | FileAttributes.ReparsePoint)) != FileAttributes.Directory)
        {
            throw new IOException($"Backup directory is a file, link, or reparse point: {path}");
        }
    }

    internal static bool FileExists(string path)
    {
        var attributes = GetAttributesIfExists(path);
        if (attributes is null)
        {
            return false;
        }

        if ((attributes.Value & (FileAttributes.Directory | FileAttributes.ReparsePoint)) != 0)
        {
            throw new IOException($"Backup file is a directory, link, or reparse point: {path}");
        }

        return true;
    }

    private static FileAttributes? GetAttributesIfExists(string path)
    {
        try
        {
            return File.GetAttributes(path);
        }
        catch (FileNotFoundException)
        {
            return null;
        }
        catch (DirectoryNotFoundException)
        {
            return null;
        }
    }
}
