using Microsoft.Extensions.Configuration;

namespace LogStreaming.Receiver;

internal sealed record ReceiverOptions(Uri BaseUrl, string BackupRoot, string? BearerToken,
    TimeSpan PollInterval, int MaxConcurrentStreams)
{
    public static ReceiverOptions Load(IConfiguration configuration)
    {
        var section = configuration.GetSection("Receiver");
        if (!Uri.TryCreate(section["BaseUrl"], UriKind.Absolute, out var baseUrl) ||
            (baseUrl.Scheme != Uri.UriSchemeHttps && !(baseUrl.Scheme == Uri.UriSchemeHttp && baseUrl.IsLoopback)) ||
            baseUrl.AbsolutePath != "/" || !string.IsNullOrEmpty(baseUrl.UserInfo) ||
            !string.IsNullOrEmpty(baseUrl.Query) || !string.IsNullOrEmpty(baseUrl.Fragment))
        {
            throw new InvalidOperationException("Receiver:BaseUrl must be an HTTPS origin URL, or an HTTP loopback origin URL for local use.");
        }

        var backupRoot = section["BackupRoot"];
        if (string.IsNullOrWhiteSpace(backupRoot) || !Path.IsPathFullyQualified(backupRoot))
        {
            throw new InvalidOperationException("Receiver:BackupRoot must be an absolute directory path.");
        }

        var pollInterval = section.GetValue("PollIntervalMilliseconds", 500);
        if (pollInterval is < 10 or > 60_000)
        {
            throw new InvalidOperationException("Receiver:PollIntervalMilliseconds must be between 10 and 60000.");
        }

        var maxConcurrentStreams = section.GetValue("MaxConcurrentStreams", 64);
        if (maxConcurrentStreams is < 1 or > 1024)
        {
            throw new InvalidOperationException("Receiver:MaxConcurrentStreams must be between 1 and 1024.");
        }

        var bearerToken = section["BearerToken"];
        if (bearerToken is not null && string.IsNullOrWhiteSpace(bearerToken))
        {
            throw new InvalidOperationException("Receiver:BearerToken must be nonempty when configured.");
        }

        return new ReceiverOptions(baseUrl, Path.GetFullPath(backupRoot), bearerToken,
            TimeSpan.FromMilliseconds(pollInterval), maxConcurrentStreams);
    }
}
