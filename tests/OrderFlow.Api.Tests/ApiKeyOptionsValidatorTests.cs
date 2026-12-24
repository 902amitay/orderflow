using OrderFlow.Api.Auth;

namespace OrderFlow.Api.Tests;

public class ApiKeyOptionsValidatorTests
{
    [Theory]
    [InlineData(null, true)]
    [InlineData("", true)]
    [InlineData("short", false)]
    [InlineData("0123456789abcdef", true)]
    public void Configured_key_must_be_long_enough(string? key, bool ok)
    {
        var result = new ApiKeyOptionsValidator().Validate(null, new ApiKeyOptions { ApiKey = key });
        Assert.Equal(ok, result.Succeeded);
    }
}
