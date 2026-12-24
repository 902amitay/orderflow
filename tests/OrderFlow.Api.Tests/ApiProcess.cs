using System.Diagnostics;
using System.Net;
using System.Net.Sockets;

namespace OrderFlow.Api.Tests;

/// <summary>
/// Runs OrderFlow.Api as a separate OS process, so a test can kill it (SIGKILL) like a real crash.
/// Output is captured for diagnostics.
/// </summary>
public sealed class ApiProcess : IAsyncDisposable
{
    private readonly Process _process;
    private readonly List<string> _output = [];

    private ApiProcess(Process process) => _process = process;

    public string BaseUrl { get; private init; } = string.Empty;

    public bool HasExited => _process.HasExited;

    public string Output
    {
        get
        {
            lock (_output)
            {
                return string.Join(Environment.NewLine, _output);
            }
        }
    }

    public static async Task<ApiProcess> StartAsync(string connectionString, string rabbitMqUri, IDictionary<string, string>? extra = null)
    {
        var port = FreePort();
        var dll = Path.Combine(AppContext.BaseDirectory, "OrderFlow.Api.dll");
        var psi = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        psi.ArgumentList.Add(dll);
        psi.Environment["ASPNETCORE_ENVIRONMENT"] = "Development";
        psi.Environment["ASPNETCORE_URLS"] = $"http://127.0.0.1:{port}";
        psi.Environment["ConnectionStrings__OrderFlow"] = connectionString;
        psi.Environment["RabbitMQ__Uri"] = rabbitMqUri;
        psi.Environment["DOTNET_NOLOGO"] = "1";
        if (extra is not null)
        {
            foreach (var (k, v) in extra)
            {
                psi.Environment[k] = v;
            }
        }

        var process = Process.Start(psi) ?? throw new InvalidOperationException("Could not start the API process.");
        var api = new ApiProcess(process) { BaseUrl = $"http://127.0.0.1:{port}" };
        process.OutputDataReceived += (_, e) => api.Add(e.Data);
        process.ErrorDataReceived += (_, e) => api.Add(e.Data);
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        using var http = new HttpClient { BaseAddress = new Uri(api.BaseUrl) };
        var deadline = DateTime.UtcNow.AddSeconds(60);
        while (true)
        {
            if (process.HasExited)
            {
                throw new InvalidOperationException("API process exited during startup:" + Environment.NewLine + api.Output);
            }

            try
            {
                var r = await http.GetAsync("/health/ready");
                if (r.StatusCode == HttpStatusCode.OK)
                {
                    return api;
                }
            }
            catch (HttpRequestException)
            {
                // Not listening yet.
            }

            if (DateTime.UtcNow > deadline)
            {
                api.Kill();
                throw new TimeoutException("API process did not become ready:" + Environment.NewLine + api.Output);
            }

            await Task.Delay(200);
        }
    }

    public HttpClient CreateClient() => new() { BaseAddress = new Uri(BaseUrl), Timeout = TimeSpan.FromSeconds(30) };

    /// <summary>Kills the process immediately, without a graceful shutdown.</summary>
    public void Kill()
    {
        if (!_process.HasExited)
        {
            _process.Kill(entireProcessTree: true);
            _process.WaitForExit(10_000);
        }
    }

    private void Add(string? line)
    {
        if (line is null)
        {
            return;
        }

        lock (_output)
        {
            _output.Add(line);
        }
    }

    internal static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    public ValueTask DisposeAsync()
    {
        Kill();
        _process.Dispose();
        return ValueTask.CompletedTask;
    }
}
