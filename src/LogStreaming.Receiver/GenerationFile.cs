using System.Text.Json;
using System.Text.Json.Serialization;
using LogStreaming.Protocol;

namespace LogStreaming.Receiver;

internal sealed class GenerationFile : IAsyncDisposable
{
    private readonly FileStream _data;
    private readonly string _checkpointPath;
    private Checkpoint _checkpoint;

    private GenerationFile(FileStream data, string checkpointPath, Checkpoint checkpoint)
    {
        _data = data;
        _checkpointPath = checkpointPath;
        _checkpoint = checkpoint;
    }

    public long Offset => _checkpoint.Offset;

    public static GenerationFile Open(string dataPath, string checkpointPath, FileEntry entry)
    {
        var dataExists = BackupStorage.FileExists(dataPath);
        Checkpoint checkpoint;
        if (BackupStorage.FileExists(checkpointPath))
        {
            using var state = File.OpenRead(checkpointPath);
            checkpoint = JsonSerializer.Deserialize<Checkpoint>(state)
                ?? throw new InvalidDataException("The backup checkpoint is empty.");
            if (checkpoint.Id != entry.Id || checkpoint.RelativePath != entry.RelativePath ||
                checkpoint.Generation != entry.Generation || checkpoint.Offset < 0)
            {
                throw new InvalidDataException("The backup checkpoint does not match the requested file generation.");
            }
        }
        else
        {
            if (dataExists)
            {
                throw new InvalidDataException($"Refusing to overwrite data without a checkpoint: {dataPath}");
            }

            checkpoint = new Checkpoint(entry.Id, entry.RelativePath, entry.Generation, 0);
            SaveCheckpoint(checkpointPath, checkpoint, overwrite: false);
        }

        if (!dataExists && checkpoint.Offset > 0)
        {
            throw new InvalidDataException("The checkpoint refers to a missing backup file.");
        }

        var data = new FileStream(dataPath, dataExists ? FileMode.Open : FileMode.CreateNew, FileAccess.Write,
            FileShare.Read, bufferSize: 1, FileOptions.Asynchronous);

        try
        {
            if (data.Length < checkpoint.Offset)
            {
                throw new InvalidDataException("The backup file is shorter than its durable checkpoint.");
            }

            if (data.Length > checkpoint.Offset)
            {
                // A previous receiver stopped after writing data and before committing its checkpoint.
                data.SetLength(checkpoint.Offset);
                data.Flush(flushToDisk: true);
            }

            data.Position = checkpoint.Offset;
            return new GenerationFile(data, checkpointPath, checkpoint);
        }
        catch
        {
            data.Dispose();
            throw;
        }
    }

    public async ValueTask AppendAsync(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken)
    {
        var next = _checkpoint with { Offset = checked(Offset + bytes.Length) };
        await _data.WriteAsync(bytes, cancellationToken);
        _data.Flush(flushToDisk: true);
        SaveCheckpoint(_checkpointPath, next, overwrite: true);
        _checkpoint = next;
    }

    public ValueTask DisposeAsync() => _data.DisposeAsync();

    private static void SaveCheckpoint(string path, Checkpoint checkpoint, bool overwrite)
    {
        var temporaryPath = $"{path}.{Guid.NewGuid():N}.tmp";
        try
        {
            using (var state = new FileStream(temporaryPath, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                JsonSerializer.Serialize(state, checkpoint);
                state.Flush(flushToDisk: true);
            }

            File.Move(temporaryPath, path, overwrite);
        }
        finally
        {
            File.Delete(temporaryPath);
        }
    }

    private sealed record Checkpoint(string Id, string RelativePath, string Generation,
        [property: JsonRequired] long Offset);
}
