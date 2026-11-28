using System.Buffers;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using LogStreaming.Source;
using Microsoft.AspNetCore.Server.Kestrel.Core;

if (!OperatingSystem.IsWindows())
    throw new PlatformNotSupportedException("LogStreaming.Source requires Windows for file generation tracking.");

var builder = WebApplication.CreateBuilder(args);
var settings = SourceSettings.Load(builder.Configuration);
builder.Services.AddSingleton(settings);
builder.Services.AddSingleton<SourceStateStore>();
builder.Services.AddSingleton<SourceCatalog>();
builder.Services.AddHostedService(services => services.GetRequiredService<SourceCatalog>());
builder.WebHost.ConfigureKestrel(options => options.ConfigureEndpointDefaults(endpoint =>
    endpoint.Protocols = HttpProtocols.Http2));

if (string.IsNullOrWhiteSpace(builder.Configuration["urls"]))
    builder.WebHost.UseUrls("http://127.0.0.1:5080");

var app = builder.Build();
var expectedAuthorization = settings.BearerToken is null ? null : Encoding.UTF8.GetBytes($"Bearer {settings.BearerToken}");

app.Use(async (context, next) =>
{
    var isLoopback = IsLoopback(context.Connection.LocalIpAddress) && IsLoopback(context.Connection.RemoteIpAddress);
    if (!isLoopback && (!context.Request.IsHttps || expectedAuthorization is null))
    {
        context.Response.StatusCode = StatusCodes.Status403Forbidden;
        return;
    }

    if (expectedAuthorization is not null &&
        (!context.Request.Headers.TryGetValue("Authorization", out var auth) || auth.Count != 1 ||
         !CryptographicOperations.FixedTimeEquals(expectedAuthorization, Encoding.UTF8.GetBytes(auth.ToString()))))
    {
        context.Response.StatusCode = StatusCodes.Status401Unauthorized;
        context.Response.Headers.WWWAuthenticate = "Bearer";
        return;
    }

    await next(context);
});

app.MapGet("/files", (SourceCatalog source, HttpResponse response) =>
{
    response.Headers.CacheControl = "no-store";
    return source.Describe();
});
app.MapGet("/files/{id}/generations/{generation}/stream", StreamFileAsync);
await app.RunAsync();

static bool IsLoopback(IPAddress? address) => address is not null &&
    IPAddress.IsLoopback(address.IsIPv4MappedToIPv6 ? address.MapToIPv4() : address);

static async Task StreamFileAsync(HttpContext context, string id, string generation, SourceCatalog source,
    SourceSettings settings, IHostApplicationLifetime lifetime, ILogger<SourceCatalog> logger, long offset = 0)
{
    if (offset < 0)
    {
        context.Response.StatusCode = StatusCodes.Status400BadRequest;
        return;
    }

    var (statusCode, file) = source.Find(id, generation, offset);
    context.Response.StatusCode = statusCode;
    if (file is null)
        return;

    using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted,
        lifetime.ApplicationStopping);
    var token = cancellation.Token;
    var delay = TimeSpan.FromMilliseconds(settings.PollIntervalMilliseconds);
    const int chunkSize = 64 * 1024;
    var buffer = ArrayPool<byte>.Shared.Rent(chunkSize);
    try
    {
        context.Response.ContentType = "application/octet-stream";
        context.Response.Headers.CacheControl = "no-store, no-transform";
        await context.Response.StartAsync(token);
        await context.Response.Body.FlushAsync(token);

        while (!token.IsCancellationRequested)
        {
            var snapshot = file.Snapshot;
            if (!snapshot.IsAvailable)
            {
                context.Abort();
                return;
            }

            var remaining = snapshot.Length - offset;
            if (remaining == 0 && snapshot.IsComplete)
                return;

            if (remaining > 0)
            {
                var count = await RandomAccess.ReadAsync(file.Handle, buffer.AsMemory(0, (int)Math.Min(remaining, chunkSize)),
                    offset, token);
                if (!file.Snapshot.IsAvailable || RandomAccess.GetLength(file.Handle) < snapshot.Length)
                {
                    context.Abort();
                    return;
                }

                if (count > 0)
                {
                    await context.Response.Body.WriteAsync(buffer.AsMemory(0, count), token);
                    await context.Response.Body.FlushAsync(token);
                    offset += count;
                    continue;
                }
            }

            await Task.Delay(delay, token);
        }
    }
    catch (OperationCanceledException) when (token.IsCancellationRequested)
    {
    }
    catch (Exception exception) when (exception is IOException or ObjectDisposedException || !file.Snapshot.IsAvailable)
    {
        if (!token.IsCancellationRequested)
            logger.LogDebug(exception, "Stream for file {FileId}, generation {Generation}, ended at offset {Offset}.",
                id, generation, offset);
        context.Abort();
    }
    finally
    {
        ArrayPool<byte>.Shared.Return(buffer);
    }
}
