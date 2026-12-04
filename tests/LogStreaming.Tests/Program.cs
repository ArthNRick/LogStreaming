using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using LogStreaming.Protocol;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Logging;

var tests = new (string Name, Func<CancellationToken, Task> Run)[]
{
    ("Source streams bytes from a shared open file and validates offsets", StreamOpenFileAsync),
    ("Source file notifications wake every waiting stream before the next poll", StreamFromNotificationAsync),
    ("Source polling discovers a file whose directory could not be watched at startup", DiscoverUnwatchedFileAsync),
    ("Source retries an exclusively locked file after the writer releases it", WaitForExclusiveWriterAsync),
    ("Source rotates generations, drains the renamed file, and detects truncation", RotateAndTruncateAsync),
    ("Receiver replicates multiple files live and recovers durable offsets after both processes restart", ResumeReplicationAsync),
    ("Receiver resumes an interrupted HTTP/2 response at its last durable offset", ResumeInterruptedResponseAsync),
    ("Receiver rejects unsafe paths and continues replicating valid entries", RejectUnsafePathsAsync),
    ("Source serves HTTP/2 over TLS without client credentials", TlsSmokeTest.RunAsync),
    ("Source and receiver require opt-in for h2c on a non-loopback interface", ReplicateOverRemoteHttpAsync)
};

int failures = 0;
foreach (var (name, run) in tests)
{
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
    try
    {
        await run(timeout.Token);
        Console.WriteLine($"PASS {name}");
    }
    catch (Exception error)
    {
        failures++;
        Console.Error.WriteLine($"FAIL {name}{Environment.NewLine}{error}");
    }
}

Console.WriteLine($"{tests.Length - failures}/{tests.Length} integration scenarios passed.");
return failures == 0 ? 0 : 1;

static async Task StreamOpenFileAsync(CancellationToken token)
{
    using var folder = new TestDirectory();
    var file = new SourceFile("live", Path.Combine(folder.Root, "source.log"), "apps/service/source.log");
    await using var writer = OpenSharedWriter(file.Path);
    await using var source = ChildProcess.StartSource(folder.Root, [file]);
    using var client = TestHttp.CreateClient(await source.GetAddressAsync(token));

    var entry = await WaitForEntryAsync(client, entry => entry.Id == file.Id, token);
    Check(entry.IsActive && entry.RelativePath == file.RelativePath, "Catalog lost the active file's relative path.");
    await ExpectStatusAsync(client, StreamUrl(entry, -1), HttpStatusCode.BadRequest, token);
    await ExpectStatusAsync(client, StreamUrl(entry, 1), HttpStatusCode.Conflict, token);
    await ExpectStatusAsync(client, StreamUrl(entry with { Generation = "unknown" }, 0), HttpStatusCode.NotFound, token);

    using var response = await client.GetAsync(StreamUrl(entry, 0), HttpCompletionOption.ResponseHeadersRead, token);
    response.EnsureSuccessStatusCode();
    Check(response.Version == HttpVersion.Version20, $"Expected HTTP/2, got {response.Version}.");
    Check(response.Content.Headers.ContentType?.MediaType == "application/octet-stream", "Expected a raw binary response body.");
    await using var body = await response.Content.ReadAsStreamAsync(token);

    byte[] first = [0, 255, 128, 10, 13];
    byte[] second = [7, 27, 0, 3];
    await AppendAsync(writer, first, token);
    await ExpectBytesAsync(body, first, token);
    await AppendAsync(writer, second, token);
    await ExpectBytesAsync(body, second, token);

    using var resumed = await client.GetAsync(StreamUrl(entry, first.Length), HttpCompletionOption.ResponseHeadersRead, token);
    resumed.EnsureSuccessStatusCode();
    await using var resumedBody = await resumed.Content.ReadAsStreamAsync(token);
    await ExpectBytesAsync(resumedBody, second, token);
}

static async Task ReplicateOverRemoteHttpAsync(CancellationToken token)
{
    var hostAddress = TestHttp.FindNonLoopbackAddress();
    if (hostAddress is null)
    {
        Console.WriteLine("Skipped non-loopback h2c checks because no active IPv4 network adapter was available.");
        return;
    }

    using var folder = new TestDirectory();
    var file = new SourceFile("lan", Path.Combine(folder.Root, "lan.log"), "apps/lan.log");
    var backup = Path.Combine(folder.Root, "backup");
    var sourceSettings = new Dictionary<string, string>
    {
        ["Kestrel__Endpoints__Replication__Url"] = new UriBuilder("http", hostAddress.ToString(), 0).Uri.AbsoluteUri,
        ["Kestrel__Endpoints__Replication__Protocols"] = "Http2"
    };
    byte[] initial = [0, 18, 255];
    byte[] appended = [33, 39, 11, 128];
    await using var writer = OpenSharedWriter(file.Path);
    await AppendAsync(writer, initial, token);

    await using (var defaultSource = ChildProcess.StartSource(folder.Root, [file], sourceSettings))
    {
        var address = await defaultSource.GetAddressAsync(token);
        Check(!address.IsLoopback, "The source did not bind to the requested non-loopback interface.");
        using var client = TestHttp.CreateClient(address);
        await ExpectStatusAsync(client, "/files", HttpStatusCode.Forbidden, token);
        await ExpectStatusAsync(client, "/files/lan/generations/unknown/stream", HttpStatusCode.Forbidden, token);
    }

    sourceSettings["Source__AllowRemoteHttp"] = "true";
    await using var source = ChildProcess.StartSource(folder.Root, [file], sourceSettings);
    var lanAddress = await source.GetAddressAsync(token);
    using var allowedClient = TestHttp.CreateClient(lanAddress);
    var entry = await WaitForEntryAsync(allowedClient, entry => entry.Id == file.Id, token);

    await using (var defaultReceiver = ChildProcess.StartReceiver(folder.Root, lanAddress, backup))
    {
        using var exitTimeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        exitTimeout.CancelAfter(TimeSpan.FromSeconds(10));
        var exitCode = await defaultReceiver.WaitForExitAsync(exitTimeout.Token);
        Check(exitCode != 0 && defaultReceiver.Logs.Contains("Receiver:AllowRemoteHttp", StringComparison.Ordinal),
            $"The receiver did not reject remote HTTP by default. {defaultReceiver.Logs}");
    }

    await using var receiver = ChildProcess.StartReceiver(folder.Root, lanAddress, backup, allowRemoteHttp: true);
    await WaitForBackupAsync(receiver, backup, entry, initial, token);
    await AppendAsync(writer, appended, token);
    await WaitForBackupAsync(receiver, backup, entry, [.. initial, .. appended], token);
}

static async Task StreamFromNotificationAsync(CancellationToken token)
{
    using var folder = new TestDirectory();
    var file = new SourceFile("notify", Path.Combine(folder.Root, "notify.log"), "apps/notify.log");
    await using var writer = OpenSharedWriter(file.Path);
    await using var source = ChildProcess.StartSource(folder.Root, [file], extraSettings: new()
    {
        ["Source__PollIntervalMilliseconds"] = "60000"
    });
    using var client = TestHttp.CreateClient(await source.GetAddressAsync(token));
    var entry = await WaitForEntryAsync(client, entry => entry.Id == file.Id, token);

    using var first = await client.GetAsync(StreamUrl(entry, 0), HttpCompletionOption.ResponseHeadersRead, token);
    using var second = await client.GetAsync(StreamUrl(entry, 0), HttpCompletionOption.ResponseHeadersRead, token);
    first.EnsureSuccessStatusCode();
    second.EnsureSuccessStatusCode();
    await using var firstBody = await first.Content.ReadAsStreamAsync(token);
    await using var secondBody = await second.Content.ReadAsStreamAsync(token);

    using var beforePoll = CancellationTokenSource.CreateLinkedTokenSource(token);
    beforePoll.CancelAfter(TimeSpan.FromSeconds(8));
    byte[][] appends = [[10, 0, 255], [21, 11, 90, 42]];
    foreach (var payload in appends)
    {
        var firstRead = ExpectBytesAsync(firstBody, payload, beforePoll.Token);
        var secondRead = ExpectBytesAsync(secondBody, payload, beforePoll.Token);
        await writer.WriteAsync(payload, beforePoll.Token);
        writer.Flush(flushToDisk: true);
        await Task.WhenAll(firstRead, secondRead);
    }
}

static async Task DiscoverUnwatchedFileAsync(CancellationToken token)
{
    using var folder = new TestDirectory();
    var existing = new SourceFile("existing", Path.Combine(folder.Root, "existing.log"), "existing.log");
    var lateDirectory = Path.Combine(folder.Root, "late");
    var late = new SourceFile("late", Path.Combine(lateDirectory, "source.log"), "late/source.log");
    await File.WriteAllBytesAsync(existing.Path, [], token);

    await using var source = ChildProcess.StartSource(folder.Root, [existing, late], extraSettings: new()
    {
        ["Source__PollIntervalMilliseconds"] = "500"
    });
    using var client = TestHttp.CreateClient(await source.GetAddressAsync(token));
    await WaitForEntryAsync(client, entry => entry.Id == existing.Id, token);

    byte[] payload = [0, 91, 255, 20];
    Directory.CreateDirectory(lateDirectory);
    await File.WriteAllBytesAsync(late.Path, payload, token);
    var entry = await WaitForEntryAsync(client, entry => entry.Id == late.Id, token);
    using var response = await client.GetAsync(StreamUrl(entry, 0), HttpCompletionOption.ResponseHeadersRead, token);
    response.EnsureSuccessStatusCode();
    await using var body = await response.Content.ReadAsStreamAsync(token);
    await ExpectBytesAsync(body, payload, token);
}

static async Task RotateAndTruncateAsync(CancellationToken token)
{
    using var folder = new TestDirectory();
    var file = new SourceFile("rotate", Path.Combine(folder.Root, "current.log"), "apps/current.log");
    byte[] first = [0, 80, 255];
    byte[] late = [41, 42];
    byte[] replacement = [90, 91, 92, 93];
    byte[] afterTruncate = [5, 6];
    await using var oldWriter = OpenSharedWriter(file.Path);
    await AppendAsync(oldWriter, first, token);
    await using var source = ChildProcess.StartSource(folder.Root, [file]);
    using var client = TestHttp.CreateClient(await source.GetAddressAsync(token));
    var original = await WaitForEntryAsync(client, entry => entry.Id == file.Id, token);

    using var response = await client.GetAsync(StreamUrl(original, 0), HttpCompletionOption.ResponseHeadersRead, token);
    response.EnsureSuccessStatusCode();
    await using var originalBody = await response.Content.ReadAsStreamAsync(token);
    await ExpectBytesAsync(originalBody, first, token);

    File.Move(file.Path, file.Path + ".rotated");
    await AppendAsync(oldWriter, late, token);
    await using var newWriter = OpenSharedWriter(file.Path);
    await AppendAsync(newWriter, replacement, token);
    var rotated = await WaitForEntryAsync(client, entry => entry.IsActive && entry.Generation != original.Generation, token);
    await ExpectBytesAsync(originalBody, late, token);
    Check(await originalBody.ReadAsync(new byte[1], token) == 0, "Renamed generation did not end after draining.");

    var retired = await WaitForEntryAsync(client, entry => !entry.IsActive && entry.Generation == original.Generation, token);
    Check(retired.Length == first.Length + late.Length, "Retired generation did not publish its final length.");
    using var replay = await client.GetAsync(StreamUrl(retired, first.Length), token);
    replay.EnsureSuccessStatusCode();
    Check((await replay.Content.ReadAsByteArrayAsync(token)).SequenceEqual(late), "Retired stream lost bytes on resume.");

    using var replacementResponse = await client.GetAsync(StreamUrl(rotated, 0), HttpCompletionOption.ResponseHeadersRead, token);
    replacementResponse.EnsureSuccessStatusCode();
    await using var replacementBody = await replacementResponse.Content.ReadAsStreamAsync(token);
    await ExpectBytesAsync(replacementBody, replacement, token);

    newWriter.SetLength(0);
    newWriter.Position = 0;
    await newWriter.FlushAsync(token);
    var truncated = await WaitForEntryAsync(client, entry => entry.IsActive && entry.Generation != rotated.Generation, token);
    await ExpectStatusAsync(client, StreamUrl(rotated, 0), HttpStatusCode.Gone, token);
    await AppendAsync(newWriter, afterTruncate, token);
    using var truncatedResponse = await client.GetAsync(StreamUrl(truncated, 0), HttpCompletionOption.ResponseHeadersRead, token);
    truncatedResponse.EnsureSuccessStatusCode();
    await using var truncatedBody = await truncatedResponse.Content.ReadAsStreamAsync(token);
    await ExpectBytesAsync(truncatedBody, afterTruncate, token);
}

static async Task WaitForExclusiveWriterAsync(CancellationToken token)
{
    using var folder = new TestDirectory();
    var file = new SourceFile("locked", Path.Combine(folder.Root, "locked.log"), "apps/locked.log");
    byte[] payload = [240, 50, 0, 99, 100];

    await using var writer = new FileStream(file.Path, FileMode.OpenOrCreate, FileAccess.Write, FileShare.None);
    await AppendAsync(writer, payload, token);
    await using var source = ChildProcess.StartSource(folder.Root, [file]);
    using var client = TestHttp.CreateClient(await source.GetAddressAsync(token));

    // Keep the writer exclusive over several opportunities for the source to poll.
    for (int attempt = 0; attempt < 3; attempt++)
    {
        var lockedCatalog = await client.GetFromJsonAsync<FileEntry[]>("/files", token) ?? [];
        Check(lockedCatalog.Length == 0, "Source advertised the file while the producer still held an exclusive handle.");
        await Task.Delay(40, token);
    }

    await writer.DisposeAsync();
    var entry = await WaitForEntryAsync(client, entry => entry.Id == file.Id, token);
    using var response = await client.GetAsync(StreamUrl(entry, 0), HttpCompletionOption.ResponseHeadersRead, token);
    response.EnsureSuccessStatusCode();
    await using var body = await response.Content.ReadAsStreamAsync(token);
    await ExpectBytesAsync(body, payload, token);
}

static async Task ResumeReplicationAsync(CancellationToken token)
{
    using var folder = new TestDirectory();
    string backup = Path.Combine(folder.Root, "backup");
    SourceFile[] files =
    [
        new("first", Path.Combine(folder.Root, "first.log"), "host-a/service1/application.log"),
        new("second", Path.Combine(folder.Root, "second.log"), "host-a/service2/application.log")
    ];

    // These sizes cross ordinary network and file buffer boundaries.
    byte[] initial = MakeBytes(160_003, seed: 101);
    byte[] addedLive = MakeBytes(70_009, seed: 202);
    byte[] addedWhileOffline = MakeBytes(95_021, seed: 303);
    byte[] firstLiveBytes = [.. initial, .. addedLive];
    byte[] secondLiveBytes = [255, 0, 2, 13, 0, 254];
    FileEntry first;
    FileEntry second;

    await using var firstWriter = OpenSharedWriter(files[0].Path);
    await using var secondWriter = OpenSharedWriter(files[1].Path);
    await AppendAsync(firstWriter, initial, token);
    await using (var source = ChildProcess.StartSource(folder.Root, files))
    {
        Uri address = await source.GetAddressAsync(token);
        using var client = TestHttp.CreateClient(address);
        first = await WaitForEntryAsync(client, entry => entry.Id == files[0].Id, token);
        second = await WaitForEntryAsync(client, entry => entry.Id == files[1].Id, token);
        await using var receiver = ChildProcess.StartReceiver(folder.Root, address, backup);
        await WaitForBackupAsync(receiver, backup, first, initial, token);

        await AppendAsync(firstWriter, addedLive, token);
        await AppendAsync(secondWriter, secondLiveBytes, token);
        await WaitForBackupAsync(receiver, backup, first, firstLiveBytes, token);
        await WaitForBackupAsync(receiver, backup, second, secondLiveBytes, token);
    }

    // Reproduce persisted file data left beyond its last committed checkpoint.
    await using (var replica = new FileStream(BackupFile(backup, first), FileMode.Append, FileAccess.Write, FileShare.None))
    {
        await AppendAsync(replica, [222, 173, 190, 239, 0], token);
    }

    await AppendAsync(firstWriter, addedWhileOffline, token);
    await using var restartedSource = ChildProcess.StartSource(folder.Root, files);
    Uri restartedAddress = await restartedSource.GetAddressAsync(token);
    using var restartedClient = TestHttp.CreateClient(restartedAddress);
    var restartedFirst = await WaitForEntryAsync(restartedClient, entry => entry.Id == first.Id && entry.IsActive, token);
    Check(first.Generation == restartedFirst.Generation, "Restart changed the generation of the same file.");

    await using var restartedReceiver = ChildProcess.StartReceiver(folder.Root, restartedAddress, backup);
    await WaitForBackupAsync(restartedReceiver, backup, first, [.. firstLiveBytes, .. addedWhileOffline], token);
    await WaitForBackupAsync(restartedReceiver, backup, second, secondLiveBytes, token);
    Check(Directory.GetFiles(backup, "*.bin", SearchOption.AllDirectories).Length == 2, "Restart created duplicate backup files.");
}

static async Task RejectUnsafePathsAsync(CancellationToken token)
{
    using var folder = new TestDirectory();
    string backup = Path.Combine(folder.Root, "backup");
    byte[] payload = [127, 255, 0, 11];
    var valid = new FileEntry("valid", "logs/good.log", "g1", IsActive: false, Length: payload.Length);
    FileEntry[] catalog =
    [
        new("traversal", "../outside.log", "g1", IsActive: false, Length: payload.Length),
        new("absolute", Path.Combine(folder.Root, "absolute.log"), "g1", IsActive: false, Length: payload.Length),
        new("device", "logs/NUL.log", "g1", IsActive: false, Length: payload.Length),
        new("ads", "logs/app.log:stream", "g1", IsActive: false, Length: payload.Length),
        valid
    ];
    var requestedFiles = new ConcurrentDictionary<string, int>();
    int catalogRequests = 0;

    await using var fakeSource = BuildFakeSource();
    fakeSource.MapGet("/files", () =>
    {
        Interlocked.Increment(ref catalogRequests);
        return catalog;
    });
    fakeSource.MapGet("/files/{id}/generations/{generation}/stream", (string id, int offset) =>
    {
        requestedFiles.AddOrUpdate(id, 1, (_, previous) => previous + 1);
        return Results.Bytes(payload.AsSpan(offset).ToArray(), "application/octet-stream");
    });
    await fakeSource.StartAsync(token);

    await using var receiver = ChildProcess.StartReceiver(folder.Root, new Uri(fakeSource.Urls.Single()), backup);
    await WaitForBackupAsync(receiver, backup, valid, payload, token);
    await WaitUntilAsync(_ => Task.FromResult(Volatile.Read(ref catalogRequests) >= 2), "receiver to refresh the fake catalog", token);
    Check(requestedFiles.Keys.SequenceEqual(["valid"]), "Receiver requested a stream for an unsafe entry.");
    Check(!Directory.Exists(Path.Combine(folder.Root, "outside.log")), "Receiver wrote beyond the backup directory.");
    Check(!Directory.Exists(Path.Combine(folder.Root, "absolute.log")), "Receiver accepted an absolute backup path.");
}

static async Task ResumeInterruptedResponseAsync(CancellationToken token)
{
    using var folder = new TestDirectory();
    string backup = Path.Combine(folder.Root, "backup");
    byte[] prefix = [180, 31, 255, 0, 10];
    byte[] suffix = [85, 4, 0, 40];
    byte[] allBytes = [.. prefix, .. suffix];
    var entry = new FileEntry("interrupted", "logs/interrupted.log", "g1", IsActive: false, Length: allBytes.Length);
    var offsets = new ConcurrentQueue<long>();
    var interrupt = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

    await using var fakeSource = BuildFakeSource();
    fakeSource.MapGet("/files", () => new[] { entry });
    fakeSource.MapGet("/files/{id}/generations/{generation}/stream", async (long offset, HttpContext context) =>
    {
        offsets.Enqueue(offset);
        context.Response.ContentType = "application/octet-stream";
        if (offset == 0)
        {
            await context.Response.Body.WriteAsync(prefix, context.RequestAborted);
            await context.Response.Body.FlushAsync(context.RequestAborted);
            await interrupt.Task.WaitAsync(context.RequestAborted);
            context.Abort();
        }
        else
        {
            await context.Response.Body.WriteAsync(allBytes.AsMemory(checked((int)offset)), context.RequestAborted);
        }
    });
    await fakeSource.StartAsync(token);

    await using var receiver = ChildProcess.StartReceiver(folder.Root, new Uri(fakeSource.Urls.Single()), backup);
    await WaitForBackupAsync(receiver, backup, entry, prefix, token);
    interrupt.SetResult();
    await WaitForBackupAsync(receiver, backup, entry, allBytes, token);
    Check(offsets.SequenceEqual([0, prefix.LongLength]), "Receiver did not resume its interrupted stream at the checkpoint.");
}

static WebApplication BuildFakeSource()
{
    var builder = WebApplication.CreateSlimBuilder();
    builder.Logging.ClearProviders();
    builder.WebHost.ConfigureKestrel(options =>
        options.Listen(IPAddress.Loopback, 0, endpoint => endpoint.Protocols = HttpProtocols.Http2));
    return builder.Build();
}

static FileStream OpenSharedWriter(string path) =>
    new(path, FileMode.OpenOrCreate, FileAccess.Write, FileShare.ReadWrite | FileShare.Delete);

static async Task AppendAsync(FileStream writer, byte[] bytes, CancellationToken token)
{
    await writer.WriteAsync(bytes, token);
    await writer.FlushAsync(token);
}

static byte[] MakeBytes(int length, int seed)
{
    var bytes = new byte[length];
    new Random(seed).NextBytes(bytes);
    return bytes;
}

static string StreamUrl(FileEntry entry, long offset) =>
    $"/files/{Uri.EscapeDataString(entry.Id)}/generations/{Uri.EscapeDataString(entry.Generation)}/stream?offset={offset}";

static async Task ExpectStatusAsync(HttpClient http, string url, HttpStatusCode expected, CancellationToken token)
{
    using var response = await http.GetAsync(url, HttpCompletionOption.ResponseHeadersRead, token);
    Check(response.StatusCode == expected, $"{url} returned {response.StatusCode}, expected {expected}.");
}

static async Task ExpectBytesAsync(Stream stream, byte[] expected, CancellationToken token)
{
    var actual = new byte[expected.Length];
    await stream.ReadExactlyAsync(actual, token);
    Check(actual.SequenceEqual(expected), $"Received a different payload than the expected {expected.Length} bytes.");
}

static async Task<FileEntry> WaitForEntryAsync(HttpClient http, Func<FileEntry, bool> matches, CancellationToken token)
{
    FileEntry? result = null;
    await WaitUntilAsync(async cancellation =>
    {
        var entries = await http.GetFromJsonAsync<FileEntry[]>("/files", cancellation) ?? [];
        result = entries.FirstOrDefault(matches);
        return result is not null;
    }, "matching file in the source catalog", token);
    return result!;
}

static string BackupFile(string backup, FileEntry entry) =>
    Path.Combine(backup, entry.RelativePath.Replace('/', Path.DirectorySeparatorChar), $"{entry.Generation}.bin");

static async Task WaitForBackupAsync(ChildProcess receiver, string backup, FileEntry entry, byte[] expected, CancellationToken token)
{
    string destination = BackupFile(backup, entry);
    string checkpoint = Path.ChangeExtension(destination, ".checkpoint.json");
    try
    {
        await WaitUntilAsync(async cancellation =>
        {
            if (!File.Exists(destination) || !File.Exists(checkpoint))
            {
                return false;
            }

            // An atomic checkpoint replacement and backup reads must coexist with open writers.
            const FileShare readWhileWriting = FileShare.ReadWrite | FileShare.Delete;
            try
            {
                await using var metadata = new FileStream(checkpoint, FileMode.Open, FileAccess.Read, readWhileWriting);
                using var document = await JsonDocument.ParseAsync(metadata, cancellationToken: cancellation);
                if (document.RootElement.GetProperty("Offset").GetInt64() != expected.LongLength)
                {
                    return false;
                }

                await using var stream = new FileStream(destination, FileMode.Open, FileAccess.Read, readWhileWriting);
                Check(stream.Length == expected.LongLength, $"{destination} has unexpected length after reaching its checkpoint.");
                await ExpectBytesAsync(stream, expected, cancellation);
                return true;
            }
            catch (IOException) when (!cancellation.IsCancellationRequested)
            {
                return false;
            }
        }, $"durable backup of {entry.RelativePath} with {expected.Length} bytes", token);
    }
    catch (Exception error) when (error is TimeoutException or OperationCanceledException)
    {
        throw new InvalidOperationException($"Waiting for receiver output failed.{Environment.NewLine}{receiver.Logs}", error);
    }
}

static async Task WaitUntilAsync(Func<CancellationToken, Task<bool>> predicate, string state, CancellationToken token)
{
    using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
    timeout.CancelAfter(TimeSpan.FromSeconds(12));
    try
    {
        while (!await predicate(timeout.Token))
        {
            await Task.Delay(35, timeout.Token);
        }
    }
    catch (OperationCanceledException error) when (timeout.IsCancellationRequested)
    {
        throw new TimeoutException($"Timed out waiting for {state}.", error);
    }
}

static void Check(bool condition, string reason)
{
    if (!condition)
    {
        throw new InvalidOperationException(reason);
    }
}
