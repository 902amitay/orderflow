using System.Diagnostics;
using System.Net;

namespace OrderFlow.Api.Tests;

/// <summary>Runs OrderFlow.Consumer as a separate OS process.</summary>
public sealed class ConsumerProcess : IAsyncDisposable
{
    private Process? _process;
    private readonly List<string> _output = [];

    public string BaseUrl { get; private set; } = string.Empty;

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

    public async Task StartAsync(string connectionString, string rabbitMqUri, IDictionary<string, string> extra)
    {
        var port = ApiProcess.FreePort();
        BaseUrl = $"http://127.0.0.1:{port}";
        var dll = Path.Combine(AppContext.BaseDirectory, "OrderFlow.Consumer.dll");
        var psi = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        psi.ArgumentList.Add(dll);
        psi.Environment["ASPNETCORE_ENVIRONMENT"] = "Development";
        psi.Environment["ASPNETCORE_URLS"] = BaseUrl;
        psi.Environment["ConnectionStrings__OrderFlow"] = connectionString;
        psi.Environment["RabbitMQ__Uri"] = rabbitMqUri;
        psi.Environment["DOTNET_NOLOGO"] = "1";
        foreach (var (k, v) in extra)
        {
            psi.Environment[k] = v;
        }

        _process = Process.Start(psi) ?? throw new InvalidOperationException("Could not start the consumer process.");
        _process.OutputDataReceived += (_, e) => Add(e.Data);
        _process.ErrorDataReceived += (_, e) => Add(e.Data);
        _process.BeginOutputReadLine();
        _process.BeginErrorReadLine();

        using var http = new HttpClient { BaseAddress = new Uri(BaseUrl) };
        var deadline = DateTime.UtcNow.AddSeconds(60);
        while (true)
        {
            if (_process.HasExited)
            {
                throw new InvalidOperationException("Consumer process exited during startup:" + Environment.NewLine + Output);
            }

            try
            {
                if ((await http.GetAsync("/health/ready")).StatusCode == HttpStatusCode.OK)
                {
                    // Give the broker connection a moment; the consumer retries on its own if it is not ready.
                    return;
                }
            }
            catch (HttpRequestException)
            {
                // Not listening yet.
            }

            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException("Consumer process did not become ready:" + Environment.NewLine + Output);
            }

            await Task.Delay(200);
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

    public ValueTask DisposeAsync()
    {
        if (_process is not null)
        {
            if (!_process.HasExited)
            {
                _process.Kill(entireProcessTree: true);
                _process.WaitForExit(10_000);
            }

            _process.Dispose();
        }

        return ValueTask.CompletedTask;
    }
}
