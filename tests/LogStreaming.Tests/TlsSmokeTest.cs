using System.Net;
using System.Net.NetworkInformation;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

internal static class TlsSmokeTest
{
    public static async Task RunAsync(CancellationToken cancellationToken)
    {
        using var directory = new TestDirectory();
        var sourcePath = Path.Combine(directory.Root, "tls.log");
        await File.WriteAllBytesAsync(sourcePath, [0, 42, 255], cancellationToken);

        // A non-loopback address exercises the same HTTPS access policy as another machine.
        var hostAddress = NetworkInterface.GetAllNetworkInterfaces()
            .Where(adapter => adapter.OperationalStatus == OperationalStatus.Up)
            .SelectMany(adapter => adapter.GetIPProperties().UnicastAddresses)
            .Select(unicast => unicast.Address)
            .FirstOrDefault(address => address.AddressFamily == AddressFamily.InterNetwork && !IPAddress.IsLoopback(address))
            ?? IPAddress.Loopback;

        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=LogStreaming Test", key, HashAlgorithmName.SHA256,
            RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddIpAddress(hostAddress);
        request.CertificateExtensions.Add(names.Build());
        using var certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-1), DateTimeOffset.UtcNow.AddHours(1));
        var certificatePath = Path.Combine(directory.Root, "loopback.pfx");
        var password = Guid.NewGuid().ToString("N");
        await File.WriteAllBytesAsync(certificatePath, certificate.Export(X509ContentType.Pkcs12, password), cancellationToken);

        await using var source = ChildProcess.StartSource(directory.Root, [new("tls", sourcePath, "tls.log")],
            new Dictionary<string, string>
            {
                ["Kestrel__Endpoints__Replication__Url"] = new UriBuilder("https", hostAddress.ToString(), 0).Uri.AbsoluteUri,
                ["Kestrel__Endpoints__Replication__Protocols"] = "Http2",
                ["Kestrel__Endpoints__Replication__Certificate__Path"] = certificatePath,
                ["Kestrel__Endpoints__Replication__Certificate__Password"] = password
            });
        var address = await source.GetAddressAsync(cancellationToken);
        if (address.Scheme != Uri.UriSchemeHttps)
        {
            throw new InvalidOperationException($"Expected a TLS endpoint but source announced {address}.");
        }

        var expectedCertificate = certificate.RawData;
        using var http = new HttpClient(new HttpClientHandler
        {
            UseProxy = false,
            ServerCertificateCustomValidationCallback = (_, presented, _, errors) =>
                presented is not null && (errors & ~SslPolicyErrors.RemoteCertificateChainErrors) == SslPolicyErrors.None &&
                presented.RawData.AsSpan().SequenceEqual(expectedCertificate)
        })
        {
            BaseAddress = address,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact
        };
        using var catalog = await http.GetAsync("/files", cancellationToken);
        catalog.EnsureSuccessStatusCode();
        if (catalog.Version != HttpVersion.Version20)
        {
            throw new InvalidOperationException($"Expected HTTP/2 but negotiated {catalog.Version}.");
        }

        Console.WriteLine(address.IsLoopback ? "TLS test used loopback because no active IPv4 network adapter was available."
            : "TLS test used a non-loopback interface.");
    }
}
