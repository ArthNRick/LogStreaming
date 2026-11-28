using System.Net;
using System.Net.Http.Headers;
using LogStreaming.Receiver;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);
var options = ReceiverOptions.Load(builder.Configuration);
builder.Services.AddSingleton(options);
builder.Services.AddSingleton(_ => new BackupStorage(options.BackupRoot));
builder.Services.AddSingleton(_ =>
{
    var client = new HttpClient(new SocketsHttpHandler
    {
        AllowAutoRedirect = false,
        ConnectTimeout = TimeSpan.FromSeconds(10),
        EnableMultipleHttp2Connections = true,
        KeepAlivePingDelay = TimeSpan.FromSeconds(30),
        KeepAlivePingTimeout = TimeSpan.FromSeconds(10)
    })
    {
        BaseAddress = options.BaseUrl,
        DefaultRequestVersion = HttpVersion.Version20,
        DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        Timeout = Timeout.InfiniteTimeSpan
    };

    if (options.BearerToken is not null)
    {
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", options.BearerToken);
    }

    return client;
});
builder.Services.AddHostedService<ReplicationWorker>();

using var host = builder.Build();
await host.RunAsync();
