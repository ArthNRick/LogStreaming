namespace LogStreaming.Protocol;

public static class ReplicationPath
{
    public static bool IsIdentifier(string? value) =>
        value is { Length: > 0 and <= 128 } && char.IsAsciiLetterOrDigit(value[0]) &&
        value.All(character => char.IsAsciiLetterOrDigit(character) || character is '_' or '-');

    public static bool IsValid(string? relativePath) =>
        relativePath is { Length: > 0 and <= 4096 } && relativePath.Split('/').All(IsSegment);

    private static bool IsSegment(string segment)
    {
        if (segment.Length is 0 or > 255 || segment.EndsWith('.') || segment.EndsWith(' ') ||
            segment.Equals(".logstreaming.lock", StringComparison.OrdinalIgnoreCase) ||
            segment.Any(character => char.IsControl(character) || "\\:<>\"|?*".Contains(character)))
        {
            return false;
        }

        // Device names are reserved in the protocol so the same paths work on Windows receivers.
        var extensionIndex = segment.IndexOf('.');
        var stem = (extensionIndex < 0 ? segment : segment[..extensionIndex]).TrimEnd(' ').ToUpperInvariant();
        if (stem is "CON" or "PRN" or "AUX" or "NUL" or "CONIN$" or "CONOUT$" or "CLOCK$")
        {
            return false;
        }

        return !(stem.Length == 4 && (stem.StartsWith("COM", StringComparison.Ordinal) ||
            stem.StartsWith("LPT", StringComparison.Ordinal)) && "123456789¹²³".Contains(stem[3]));
    }
}
