using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Options;

namespace OrderFlow.Api.Auth;

/// <summary>
/// Requires <c>X-Api-Key</c> on every <c>/orders</c> request when a key is configured.
/// Health endpoints are not under <c>/api</c> and stay open.
/// </summary>
public sealed class ApiKeyMiddleware(RequestDelegate next, IOptions<ApiKeyOptions> options)
{
    private readonly byte[]? _expectedHash = string.IsNullOrEmpty(options.Value.ApiKey)
        ? null
        : SHA256.HashData(Encoding.UTF8.GetBytes(options.Value.ApiKey));

    public async Task InvokeAsync(HttpContext context)
    {
        if (_expectedHash is not null && context.Request.Path.StartsWithSegments("/orders"))
        {
            var provided = context.Request.Headers[ApiKeyOptions.HeaderName].ToString();
            var providedHash = SHA256.HashData(Encoding.UTF8.GetBytes(provided));
            if (provided.Length == 0 || !CryptographicOperations.FixedTimeEquals(providedHash, _expectedHash))
            {
                context.Response.StatusCode = StatusCodes.Status401Unauthorized;
                context.Response.Headers.WWWAuthenticate = "ApiKey";
                await context.Response.WriteAsJsonAsync(new { title = "Unauthorized", status = 401 });
                return;
            }
        }

        await next(context);
    }
}
