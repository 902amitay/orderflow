using OrderFlow.Api.Domain;

namespace OrderFlow.Api.Tests;

public class OrderValidatorTests
{
    private static PlaceOrderRequest Valid() => new("ACC-1", "abc", "buy", 10m, 12.5m);

    [Fact]
    public void Valid_request_is_normalized()
    {
        var errors = OrderValidator.Validate(Valid(), out var order);

        Assert.Empty(errors);
        Assert.NotNull(order);
        Assert.Equal("ABC", order.Instrument);
        Assert.Equal(OrderSide.Buy, order.Side);
        Assert.Equal(10m, order.Quantity);
    }

    [Fact]
    public void Null_request_is_rejected()
    {
        var errors = OrderValidator.Validate(null, out var order);
        Assert.Null(order);
        Assert.Contains("request", errors.Keys);
    }

    public static TheoryData<PlaceOrderRequest, string> InvalidCases() => new()
    {
        { Valid() with { AccountId = null }, "accountId" },
        { Valid() with { AccountId = "  " }, "accountId" },
        { Valid() with { AccountId = "bad account" }, "accountId" },
        { Valid() with { AccountId = new string('a', 65) }, "accountId" },
        { Valid() with { Instrument = null }, "instrument" },
        { Valid() with { Instrument = "a b" }, "instrument" },
        { Valid() with { Side = null }, "side" },
        { Valid() with { Side = "Hold" }, "side" },
        { Valid() with { Quantity = null }, "quantity" },
        { Valid() with { Quantity = 0m }, "quantity" },
        { Valid() with { Quantity = -1m }, "quantity" },
        { Valid() with { Quantity = 0.00001m }, "quantity" },
        { Valid() with { Quantity = 1_000_000_001m }, "quantity" },
        { Valid() with { Price = null }, "price" },
        { Valid() with { Price = 0m }, "price" },
        { Valid() with { Price = -5m }, "price" },
        { Valid() with { Price = 1.00001m }, "price" },
    };

    [Theory]
    [MemberData(nameof(InvalidCases))]
    public void Invalid_request_reports_the_field(PlaceOrderRequest request, string field)
    {
        var errors = OrderValidator.Validate(request, out var order);

        Assert.Null(order);
        Assert.Contains(field, errors.Keys);
    }

    [Theory]
    [InlineData("abc-123", true)]
    [InlineData("0f8fad5b-d9cb-469f-a165-70867728950e", true)]
    [InlineData("", false)]
    [InlineData("has space", false)]
    public void Idempotency_key_rules(string key, bool expected) =>
        Assert.Equal(expected, OrderValidator.IsValidIdempotencyKey(key));

    [Fact]
    public void Idempotency_key_length_is_limited()
    {
        Assert.True(OrderValidator.IsValidIdempotencyKey(new string('k', 255)));
        Assert.False(OrderValidator.IsValidIdempotencyKey(new string('k', 256)));
        Assert.False(OrderValidator.IsValidIdempotencyKey("tab\there".Replace("\\t", "\t", StringComparison.Ordinal)));
    }

    [Fact]
    public void Fingerprint_ignores_case_of_instrument_and_side_but_changes_with_content()
    {
        OrderValidator.Validate(Valid(), out var a);
        OrderValidator.Validate(Valid() with { Instrument = "ABC", Side = "Buy" }, out var same);
        OrderValidator.Validate(Valid() with { Quantity = 11m }, out var qty);
        OrderValidator.Validate(Valid() with { Side = "Sell" }, out var side);
        OrderValidator.Validate(Valid() with { AccountId = "ACC-2" }, out var account);

        var fa = OrderValidator.FingerprintPlace(a!);
        Assert.Equal(fa, OrderValidator.FingerprintPlace(same!));
        Assert.NotEqual(fa, OrderValidator.FingerprintPlace(qty!));
        Assert.NotEqual(fa, OrderValidator.FingerprintPlace(side!));
        Assert.NotEqual(fa, OrderValidator.FingerprintPlace(account!));
        Assert.Equal(64, fa.Length);
    }

    [Fact]
    public void Cancel_fingerprint_and_scope_depend_on_the_order()
    {
        var a = Guid.NewGuid();
        var b = Guid.NewGuid();
        Assert.NotEqual(OrderValidator.FingerprintCancel(a), OrderValidator.FingerprintCancel(b));
        Assert.NotEqual(OrderValidator.CancelScope(a), OrderValidator.CancelScope(b));
        Assert.NotEqual(OrderValidator.PlaceScope, OrderValidator.CancelScope(a));
    }
}
