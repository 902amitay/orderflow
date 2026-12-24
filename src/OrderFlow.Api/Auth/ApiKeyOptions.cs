using Microsoft.Extensions.Options;

namespace OrderFlow.Api.Auth;

public sealed class ApiKeyOptions
{
    public const string SectionName = "Auth";
    public const string HeaderName = "X-Api-Key";
    public const int MinKeyLength = 16;

    /// <summary>
    /// Optional shared API key. When empty, the API is open (v0.1 defers authentication; run it locally only).
    /// Supply via the Auth__ApiKey environment variable; never commit it.
    /// </summary>
    public string? ApiKey { get; set; }
}

/// <summary>When a key is configured, it must be long enough. An empty key leaves the API open.</summary>
public sealed class ApiKeyOptionsValidator : IValidateOptions<ApiKeyOptions>
{
    public ValidateOptionsResult Validate(string? name, ApiKeyOptions options)
    {
        if (string.IsNullOrEmpty(options.ApiKey))
        {
            return ValidateOptionsResult.Success;
        }

        return options.ApiKey.Length < ApiKeyOptions.MinKeyLength
            ? ValidateOptionsResult.Fail($"Auth:ApiKey must be at least {ApiKeyOptions.MinKeyLength} characters.")
            : ValidateOptionsResult.Success;
    }
}
