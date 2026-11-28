using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace LogStreaming.Source;

internal sealed class SourceStateStore : IDisposable
{
    private readonly string _directory;
    private readonly FileStream _instanceLock;

    public SourceStateStore(SourceSettings settings)
    {
        _directory = Path.GetFullPath(settings.StateDirectory);
        Directory.CreateDirectory(_directory);
        _instanceLock = new FileStream(Path.Combine(_directory, "instance.lock"), FileMode.OpenOrCreate,
            FileAccess.ReadWrite, FileShare.None);
    }

    public SavedGeneration? Read(string fileId)
    {
        try
        {
            using var metadata = File.OpenRead(GetPath(fileId));
            var value = JsonSerializer.Deserialize<SavedGeneration>(metadata);
            if (value is null || value.Length < 0 || !Guid.TryParseExact(value.Id, "N", out _) ||
                string.IsNullOrEmpty(value.Identity) || string.IsNullOrEmpty(value.SourcePath))
            {
                throw new InvalidDataException($"Invalid source generation checkpoint for '{fileId}'.");
            }

            return value;
        }
        catch (FileNotFoundException)
        {
            return null;
        }
    }

    public void Write(string fileId, SavedGeneration generation)
    {
        var destination = GetPath(fileId);
        var temporary = $"{destination}.{Guid.NewGuid():N}.tmp";
        try
        {
            using (var metadata = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                JsonSerializer.Serialize(metadata, generation);
                metadata.Flush(flushToDisk: true);
            }

            File.Move(temporary, destination, overwrite: true);
        }
        finally
        {
            File.Delete(temporary);
        }
    }

    public void Dispose() => _instanceLock.Dispose();

    private string GetPath(string fileId)
    {
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(fileId.ToUpperInvariant()));
        return Path.Combine(_directory, Convert.ToHexString(hash) + ".json");
    }
}

internal sealed record SavedGeneration(string SourcePath, string Id, string Identity, long Length);
