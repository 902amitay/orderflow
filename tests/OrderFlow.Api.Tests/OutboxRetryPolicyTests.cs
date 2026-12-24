using OrderFlow.Api.Domain;

namespace OrderFlow.Api.Tests;

public class OutboxRetryPolicyTests
{
    [Theory]
    [InlineData(1, 1)]
    [InlineData(2, 2)]
    [InlineData(3, 4)]
    [InlineData(4, 8)]
    [InlineData(9, 256)]
    [InlineData(10, 300)]
    [InlineData(50, 300)]
    public void Delay_doubles_and_is_capped(int attempts, int expectedSeconds)
    {
        var delay = OutboxRetryPolicy.NextDelay(attempts, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(300));
        Assert.Equal(TimeSpan.FromSeconds(expectedSeconds), delay);
    }

    [Fact]
    public void Invalid_arguments_are_rejected()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => OutboxRetryPolicy.NextDelay(0, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(9)));
        Assert.Throws<ArgumentOutOfRangeException>(() => OutboxRetryPolicy.NextDelay(1, TimeSpan.Zero, TimeSpan.FromSeconds(9)));
    }
}
