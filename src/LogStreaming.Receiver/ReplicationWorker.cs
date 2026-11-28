using System.Globalization;
using System.Net.Http.Json;
using System.Text.Json;
using LogStreaming.Protocol;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace LogStreaming.Receiver;

internal sealed class ReplicationWorker(HttpClient client, BackupStorage storage, ReceiverOptions options,
    ILogger<ReplicationWorker> logger) : BackgroundService
{
    private const int BufferSize = 64 * 1024;
    private const int CatalogSizeLimit = 4 * 1024 * 1024;
    private readonly Dictionary<(string Id, string Generation), Transfer> _running = [];
    private readonly Dictionary<(string Id, string Generation), FileEntry> _completed = [];
    private FileEntry? _lastRetired;
    private int _lastActiveCount;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var catalog = await GetCatalogAsync(stoppingToken);
                if (catalog is not null)
                {
                    await ReconcileAsync(catalog, stoppingToken);
                }

                await Task.Delay(options.PollInterval, stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            foreach (var transfer in _running.Values)
            {
                transfer.Cancellation.Cancel();
            }

            await Task.WhenAll(_running.Values.Select(transfer => transfer.Task));
            foreach (var transfer in _running.Values)
            {
                transfer.Cancellation.Dispose();
            }
        }
    }

    private async Task<FileEntry[]?> GetCatalogAsync(CancellationToken stoppingToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        try
        {
            using var response = await client.GetAsync("files", HttpCompletionOption.ResponseHeadersRead, timeout.Token);
            response.EnsureSuccessStatusCode();
            await response.Content.LoadIntoBufferAsync(CatalogSizeLimit, timeout.Token);
            var entries = await response.Content.ReadFromJsonAsync<FileEntry?[]>(timeout.Token)
                ?? throw new InvalidDataException("The source returned an empty file catalog.");

            var valid = new List<FileEntry>(entries.Length);
            foreach (var entry in entries)
            {
                if (entry is not null && BackupStorage.IsValidEntry(entry))
                {
                    valid.Add(entry);
                }
                else
                {
                    logger.LogWarning("Ignored an invalid entry in the source file catalog.");
                }
            }

            var ambiguous = valid.GroupBy(Key).Where(group => group.Skip(1).Any())
                .SelectMany(group => group).ToHashSet();
            ambiguous.UnionWith(valid.GroupBy(entry => $"{entry.RelativePath}/{entry.Generation}",
                    StringComparer.OrdinalIgnoreCase).Where(group => group.Skip(1).Any())
                .SelectMany(group => group));
            if (ambiguous.Count > 0)
            {
                logger.LogWarning("Ignored {Count} conflicting entries in the source file catalog.", ambiguous.Count);
            }

            return valid.Where(entry => !ambiguous.Contains(entry)).ToArray();
        }
        catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
        {
            logger.LogWarning("Timed out reading the source file catalog.");
            return null;
        }
        catch (Exception exception) when (IsTransferFailure(exception))
        {
            logger.LogWarning(exception, "Could not read the source file catalog.");
            return null;
        }
    }

    private async Task ReconcileAsync(FileEntry[] catalog, CancellationToken stoppingToken)
    {
        foreach (var (key, transfer) in _running.ToArray())
        {
            if (!transfer.Task.IsCompleted)
            {
                continue;
            }

            if (await transfer.Task)
            {
                _completed[key] = transfer.Entry;
            }

            transfer.Cancellation.Dispose();
            _running.Remove(key);
        }

        var advertised = catalog.ToDictionary(Key);
        foreach (var (key, entry) in _completed.ToArray())
        {
            if (!advertised.TryGetValue(key, out var current) || entry != current)
            {
                _completed.Remove(key);
            }
        }

        var active = catalog.Where(entry => entry.IsActive).OrderBy(entry => entry.Id, StringComparer.Ordinal).ToArray();
        if (active.Length > options.MaxConcurrentStreams && active.Length != _lastActiveCount)
        {
            logger.LogError("Source advertises {Count} active files. Increase Receiver:MaxConcurrentStreams from {Limit} to replicate all active files.",
                active.Length, options.MaxConcurrentStreams);
        }

        _lastActiveCount = active.Length;
        var desired = active.Take(options.MaxConcurrentStreams).ToDictionary(Key);
        var retired = SelectRetired(catalog);
        if (retired is not null)
        {
            desired.Add(Key(retired), retired);
        }

        foreach (var (key, transfer) in _running)
        {
            if (!desired.TryGetValue(key, out var entry) || entry.RelativePath != transfer.Entry.RelativePath)
            {
                if (!transfer.Cancellation.IsCancellationRequested && !advertised.ContainsKey(key))
                {
                    logger.LogWarning("File {FileId} generation {Generation} disappeared from the source catalog before the transfer finished. Replication may be unable to resume.",
                        transfer.Entry.Id, transfer.Entry.Generation);
                }

                transfer.Cancellation.Cancel();
            }
        }

        foreach (var (key, entry) in desired)
        {
            // Count canceled transfers until they close their file handles.
            if (!_running.ContainsKey(key) && _running.Count < options.MaxConcurrentStreams + 1)
            {
                var cancellation = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                _running.Add(key, new Transfer(entry, ReceiveAsync(entry, cancellation.Token), cancellation));
                if (!entry.IsActive)
                {
                    _lastRetired = entry;
                }
            }
        }
    }

    private FileEntry? SelectRetired(FileEntry[] catalog)
    {
        var pending = catalog.Where(entry => !entry.IsActive && !_completed.ContainsKey(Key(entry))).ToArray();
        if (pending.Length == 0)
        {
            return null;
        }

        var running = pending.FirstOrDefault(entry => _running.TryGetValue(Key(entry), out var transfer) &&
            !transfer.Cancellation.IsCancellationRequested);
        if (running is not null)
        {
            return running;
        }

        var previous = Array.IndexOf(pending, _lastRetired);
        return pending[(previous + 1) % pending.Length];
    }

    private async Task<bool> ReceiveAsync(FileEntry entry, CancellationToken cancellationToken)
    {
        try
        {
            await using var file = storage.Open(entry);
            var expectedLength = entry.IsActive ? null : entry.Length;
            if (expectedLength is long finalLength)
            {
                if (file.Offset > finalLength)
                {
                    throw new InvalidDataException("The source generation is shorter than the durable checkpoint.");
                }

                if (file.Offset == finalLength)
                {
                    return true;
                }
            }

            var offset = file.Offset.ToString(CultureInfo.InvariantCulture);
            using var response = await client.GetAsync($"files/{entry.Id}/generations/{entry.Generation}/stream?offset={offset}",
                HttpCompletionOption.ResponseHeadersRead, cancellationToken);
            response.EnsureSuccessStatusCode();
            if (!string.Equals(response.Content.Headers.ContentType?.MediaType, "application/octet-stream",
                StringComparison.OrdinalIgnoreCase) || response.Content.Headers.ContentEncoding.Count != 0)
            {
                throw new InvalidDataException("The source stream does not contain raw bytes.");
            }

            await using var content = await response.Content.ReadAsStreamAsync(cancellationToken);
            var buffer = new byte[BufferSize];
            int count;
            while ((count = await content.ReadAsync(buffer.AsMemory(), cancellationToken)) > 0)
            {
                if (expectedLength is long length && count > length - file.Offset)
                {
                    throw new InvalidDataException("The source sent bytes beyond the end of the retired generation.");
                }

                await file.AppendAsync(buffer.AsMemory(0, count), cancellationToken);
            }

            if (expectedLength.HasValue && file.Offset != expectedLength)
            {
                throw new EndOfStreamException("The source stream ended before the retired generation was complete.");
            }

            return expectedLength.HasValue;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return false;
        }
        catch (OperationCanceledException exception)
        {
            logger.LogWarning(exception, "Timed out replicating {FileId} generation {Generation}.", entry.Id, entry.Generation);
            return false;
        }
        catch (Exception exception) when (IsTransferFailure(exception))
        {
            logger.LogWarning(exception, "Could not replicate {FileId} generation {Generation}.", entry.Id, entry.Generation);
            return false;
        }
    }

    private static bool IsTransferFailure(Exception exception) =>
        exception is HttpRequestException or IOException or InvalidDataException or UnauthorizedAccessException or JsonException;

    private static (string, string) Key(FileEntry entry) => (entry.Id, entry.Generation);

    private sealed record Transfer(FileEntry Entry, Task<bool> Task, CancellationTokenSource Cancellation);
}
