using System.Net;
using System.Net.Http.Headers;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

internal static class TlsSmokeTest
{
    public static async Task RunAsync(CancellationToken cancellationToken)
    {
        using var directory = new TestDirectory();
        var sourcePath = Path.Combine(directory.Root, "tls.log");
        await File.WriteAllBytesAsync(sourcePath, [0, 42, 255], cancellationToken);

        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=LogStreaming Test", key, HashAlgorithmName.SHA256,
            RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        using var certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-1), DateTimeOffset.UtcNow.AddHours(1));
        var certificatePath = Path.Combine(directory.Root, "loopback.pfx");
        var password = Guid.NewGuid().ToString("N");
        await File.WriteAllBytesAsync(certificatePath, certificate.Export(X509ContentType.Pkcs12, password), cancellationToken);

        var token = Guid.NewGuid().ToString("N");
        await using var source = ChildProcess.StartSource(directory.Root, [new("tls", sourcePath, "tls.log")], token,
            new Dictionary<string, string>
            {
                ["Kestrel__Endpoints__Replication__Url"] = "https://127.0.0.1:0",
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
            ServerCertificateCustomValidationCallback = (_, presented, _, errors) =>
                presented is not null && (errors & ~SslPolicyErrors.RemoteCertificateChainErrors) == SslPolicyErrors.None &&
                presented.RawData.AsSpan().SequenceEqual(expectedCertificate)
        })
        {
            BaseAddress = address,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact
        };
        using var unauthenticated = await http.GetAsync("/files", cancellationToken);
        if (unauthenticated.StatusCode != HttpStatusCode.Unauthorized)
        {
            throw new InvalidOperationException($"Expected HTTP 401 without credentials but got {unauthenticated.StatusCode}.");
        }

        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        using var authenticated = await http.GetAsync("/files", cancellationToken);
        authenticated.EnsureSuccessStatusCode();
        if (authenticated.Version != HttpVersion.Version20)
        {
            throw new InvalidOperationException($"Expected HTTP/2 but negotiated {authenticated.Version}.");
        }
    }
}
