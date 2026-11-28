using LogStreaming.Protocol;

namespace LogStreaming.Source;

internal sealed class SourceSettings
{
    public SourceFileSettings[] Files { get; init; } = [];
    public int PollIntervalMilliseconds { get; init; } = 500;
    public int RotationQuietMilliseconds { get; init; } = 500;
    public int RetiredGenerationRetentionSeconds { get; init; } = 600;
    public int MaxRetiredGenerationsPerFile { get; init; } = 8;
    public string StateDirectory { get; init; } = ".logstreaming-source";
    public string? BearerToken { get; init; }

    public static SourceSettings Load(IConfiguration configuration)
    {
        var settings = configuration.GetSection("Source").Get<SourceSettings>() ?? new SourceSettings();
        if (settings.Files is not { Length: > 0 })
            throw new InvalidOperationException("Configure at least one file under Source:Files.");

        if (settings.PollIntervalMilliseconds is < 10 or > 60_000 ||
            settings.RotationQuietMilliseconds is < 0 or > 60_000 ||
            settings.RetiredGenerationRetentionSeconds is < 1 or > 86_400 ||
            settings.MaxRetiredGenerationsPerFile is < 1 or > 1_000)
        {
            throw new InvalidOperationException("Invalid polling interval or retired generation limits in Source configuration.");
        }

        if (string.IsNullOrWhiteSpace(settings.StateDirectory) ||
            (settings.BearerToken is not null && string.IsNullOrWhiteSpace(settings.BearerToken)))
        {
            throw new InvalidOperationException("Source state directory and configured bearer token must be nonempty.");
        }

        var ids = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var relativePaths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var file in settings.Files)
        {
            if (file is null || !ReplicationPath.IsIdentifier(file.Id) || !ids.Add(file.Id))
            {
                throw new InvalidOperationException("Every Source file needs a unique ID containing only ASCII letters, digits, hyphens, or underscores and starting with a letter or digit.");
            }

            if (string.IsNullOrWhiteSpace(file.Path) || !Path.IsPathFullyQualified(file.Path))
                throw new InvalidOperationException($"Source file '{file.Id}' requires an absolute Path.");

            if (!ReplicationPath.IsValid(file.RelativePath) || !relativePaths.Add(file.RelativePath))
            {
                throw new InvalidOperationException($"Source file '{file.Id}' requires a unique RelativePath separated by '/'.");
            }
        }

        return settings;
    }
}

internal sealed class SourceFileSettings
{
    public string Id { get; init; } = "";
    public string Path { get; init; } = "";
    public string RelativePath { get; init; } = "";
}
