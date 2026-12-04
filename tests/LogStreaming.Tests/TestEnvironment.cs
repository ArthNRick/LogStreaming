using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;

internal sealed class TestDirectory : IDisposable
{
    private readonly DirectoryInfo directory = Directory.CreateTempSubdirectory("logstreaming-tests-");

    public string Root => directory.FullName;

    public void Dispose() => directory.Delete(recursive: true);
}

internal readonly record struct SourceFile(string Id, string Path, string RelativePath);

internal sealed class ChildProcess : IAsyncDisposable
{
    private const string ListeningPrefix = "Now listening on: ";
    private readonly ConcurrentQueue<string> output = new();
    private readonly TaskCompletionSource<Uri> address = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Process process;

    private ChildProcess(string project, string workingDirectory, Dictionary<string, string> settings)
    {
        string dll = FindApplication(project);
        if (!File.Exists(dll))
        {
            throw new FileNotFoundException($"Build the solution before running integration tests: {dll}");
        }

        var start = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
        {
            WorkingDirectory = workingDirectory,
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true
        };
        start.ArgumentList.Add(dll);
        start.Environment["ASPNETCORE_ENVIRONMENT"] = "Production";
        start.Environment["DOTNET_ENVIRONMENT"] = "Production";
        start.Environment.Remove("Source__AllowRemoteHttp");
        start.Environment.Remove("Receiver__AllowRemoteHttp");
        foreach (var (key, value) in settings)
        {
            start.Environment[key] = value;
        }

        process = new Process { StartInfo = start };
        process.OutputDataReceived += (_, args) => RecordOutput(args.Data);
        process.ErrorDataReceived += (_, args) => RecordOutput(args.Data);
        process.Start();
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
    }

    public static ChildProcess StartSource(
        string workingDirectory,
        IReadOnlyList<SourceFile> files,
        Dictionary<string, string>? extraSettings = null)
    {
        var settings = new Dictionary<string, string>
        {
            ["ASPNETCORE_URLS"] = "http://127.0.0.1:0",
            ["Kestrel__EndpointDefaults__Protocols"] = "Http2",
            ["Logging__LogLevel__Microsoft.Hosting.Lifetime"] = "Information",
            ["Source__StateDirectory"] = Path.Combine(workingDirectory, "source-state"),
            ["Source__PollIntervalMilliseconds"] = "30",
            ["Source__RotationQuietMilliseconds"] = "350"
        };
        for (int i = 0; i < files.Count; i++)
        {
            settings[$"Source__Files__{i}__Id"] = files[i].Id;
            settings[$"Source__Files__{i}__Path"] = files[i].Path;
            settings[$"Source__Files__{i}__RelativePath"] = files[i].RelativePath;
        }

        if (extraSettings is not null)
        {
            foreach (var (key, value) in extraSettings)
            {
                settings[key] = value;
            }
        }

        return new ChildProcess("Source", workingDirectory, settings);
    }

    public static ChildProcess StartReceiver(string workingDirectory, Uri baseAddress, string backupRoot,
        bool allowRemoteHttp = false)
    {
        var settings = new Dictionary<string, string>
        {
            ["Receiver__BaseUrl"] = baseAddress.AbsoluteUri,
            ["Receiver__BackupRoot"] = backupRoot,
            ["Receiver__PollIntervalMilliseconds"] = "30",
            ["NO_PROXY"] = baseAddress.Host
        };
        if (allowRemoteHttp)
            settings["Receiver__AllowRemoteHttp"] = "true";

        return new ChildProcess("Receiver", workingDirectory, settings);
    }

    public async Task<Uri> GetAddressAsync(CancellationToken cancellationToken)
    {
        var winner = await Task.WhenAny(address.Task, process.WaitForExitAsync(cancellationToken));
        if (winner == address.Task)
        {
            return await address.Task;
        }

        cancellationToken.ThrowIfCancellationRequested();
        throw new InvalidOperationException($"Source exited before listening (code {process.ExitCode}).{Environment.NewLine}{Logs}");
    }

    public async Task<int> WaitForExitAsync(CancellationToken cancellationToken)
    {
        await process.WaitForExitAsync(cancellationToken);
        return process.ExitCode;
    }

    public string Logs => string.Join(Environment.NewLine, output);

    public async ValueTask DisposeAsync()
    {
        using (process)
        {
            if (!process.HasExited)
            {
                try
                {
                    process.Kill(entireProcessTree: true);
                }
                catch (InvalidOperationException) when (process.HasExited)
                {
                    // The process exited between the check and the kill.
                }
            }

            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await process.WaitForExitAsync(timeout.Token);
        }
    }

    private void RecordOutput(string? line)
    {
        if (line is null)
        {
            return;
        }

        output.Enqueue(line);
        int start = line.IndexOf(ListeningPrefix, StringComparison.Ordinal);
        if (start >= 0 && Uri.TryCreate(line[(start + ListeningPrefix.Length)..].Trim(), UriKind.Absolute, out var url))
        {
            address.TrySetResult(url);
        }
    }

    private static string FindApplication(string name)
    {
        var frameworkDirectory = new DirectoryInfo(AppContext.BaseDirectory);
        string configuration = frameworkDirectory.Parent?.Name ?? "Debug";
        DirectoryInfo? root = frameworkDirectory;
        while (root is not null && !File.Exists(Path.Combine(root.FullName, "LogStreaming.slnx")))
        {
            root = root.Parent;
        }

        if (root is null)
        {
            throw new InvalidOperationException("The integration executable must run from a build inside LogStreaming.");
        }

        string project = $"LogStreaming.{name}";
        return Path.Combine(root.FullName, "src", project, "bin", configuration, "net10.0", $"{project}.dll");
    }
}

internal static class TestHttp
{
    public static IPAddress? FindNonLoopbackAddress() => NetworkInterface.GetAllNetworkInterfaces()
        .Where(adapter => adapter.OperationalStatus == OperationalStatus.Up)
        .SelectMany(adapter => adapter.GetIPProperties().UnicastAddresses)
        .Select(unicast => unicast.Address)
        .FirstOrDefault(address => address.AddressFamily == AddressFamily.InterNetwork && !IPAddress.IsLoopback(address));

    public static HttpClient CreateClient(Uri address) => new(new SocketsHttpHandler { UseProxy = false })
    {
        BaseAddress = address,
        DefaultRequestVersion = HttpVersion.Version20,
        DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact
    };
}
