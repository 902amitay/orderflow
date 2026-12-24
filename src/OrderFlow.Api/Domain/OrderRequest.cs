using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;

namespace OrderFlow.Api.Domain;

public sealed record PlaceOrderRequest(string? AccountId, string? Instrument, string? Side, decimal? Quantity, decimal? Price);

public sealed record ValidatedOrder(string AccountId, string Instrument, OrderSide Side, decimal Quantity, decimal Price);

/// <summary>Pure validation and normalization of order-entry requests.</summary>
public static partial class OrderValidator
{
    public const decimal MaxQuantity = 1_000_000_000m;
    public const decimal MaxPrice = 1_000_000_000m;
    public const int MaxIdempotencyKeyLength = 255;

    [GeneratedRegex("^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")]
    private static partial Regex IdentifierPattern();

    // Visible ASCII, no spaces. The draft does not fix a syntax; this keeps keys header-safe and bounded.
    [GeneratedRegex("^[!-~]{1,255}$")]
    private static partial Regex IdempotencyKeyPattern();

    public static Dictionary<string, string[]> Validate(PlaceOrderRequest? request, out ValidatedOrder? order)
    {
        var errors = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        order = null;

        void Add(string key, string message)
        {
            if (!errors.TryGetValue(key, out var list))
            {
                errors[key] = list = [];
            }

            list.Add(message);
        }

        if (request is null)
        {
            Add("request", "A JSON request body is required.");
            return ToResult(errors);
        }

        var account = request.AccountId?.Trim() ?? string.Empty;
        if (!IdentifierPattern().IsMatch(account))
        {
            Add("accountId", "Required; 1-64 characters: letters, digits, '.', '_' or '-'.");
        }

        var instrument = request.Instrument?.Trim().ToUpperInvariant() ?? string.Empty;
        if (!IdentifierPattern().IsMatch(instrument))
        {
            Add("instrument", "Required; 1-64 characters: letters, digits, '.', '_' or '-'.");
        }

        OrderSide? side = request.Side?.Trim().ToUpperInvariant() switch
        {
            "BUY" => OrderSide.Buy,
            "SELL" => OrderSide.Sell,
            _ => null,
        };
        if (side is null)
        {
            Add("side", "Required; 'Buy' or 'Sell'.");
        }

        if (!IsPositiveAmount(request.Quantity, MaxQuantity))
        {
            Add("quantity", "Required; greater than 0, at most 1000000000, with at most 4 decimal places.");
        }

        if (!IsPositiveAmount(request.Price, MaxPrice))
        {
            Add("price", "Required; greater than 0, at most 1000000000, with at most 4 decimal places.");
        }

        if (errors.Count == 0)
        {
            order = new ValidatedOrder(account, instrument, side!.Value, request.Quantity!.Value, request.Price!.Value);
        }

        return ToResult(errors);
    }

    private static bool IsPositiveAmount(decimal? value, decimal max) =>
        value is { } v && v > 0 && v <= max && decimal.Round(v, 4) == v;

    public static bool IsValidIdempotencyKey(string key) => IdempotencyKeyPattern().IsMatch(key);

    /// <summary>Fingerprint of a place-order request, independent of JSON formatting and identifier case.</summary>
    public static string FingerprintPlace(ValidatedOrder o) =>
        Hash(string.Join('|',
            "POST /orders",
            o.AccountId,
            o.Instrument,
            o.Side.ToString(),
            o.Quantity.ToString("0.####", CultureInfo.InvariantCulture),
            o.Price.ToString("0.####", CultureInfo.InvariantCulture)));

    /// <summary>Fingerprint of a cancel request: the operation and the target order.</summary>
    public static string FingerprintCancel(Guid orderId) => Hash($"POST /orders/{{id}}/cancel|{orderId:D}");

    /// <summary>Scope of a cancel key: per target order, so one key can cancel different orders.</summary>
    public static string CancelScope(Guid orderId) => $"POST /orders/{orderId:D}/cancel";

    public const string PlaceScope = "POST /orders";

    private static string Hash(string s) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(s)));

    private static Dictionary<string, string[]> ToResult(Dictionary<string, List<string>> errors) =>
        errors.ToDictionary(e => e.Key, e => e.Value.ToArray(), StringComparer.Ordinal);
}
