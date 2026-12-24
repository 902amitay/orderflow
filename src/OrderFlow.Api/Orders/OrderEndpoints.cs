using System.Text;
using Microsoft.AspNetCore.Http.HttpResults;
using OrderFlow.Api.Domain;

namespace OrderFlow.Api.Orders;

public static class OrderEndpoints
{
    public const string ReplayedHeader = "Idempotent-Replayed";

    public static IEndpointRouteBuilder MapOrderEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/orders").WithTags("Orders");
        group.MapPost("/", PlaceAsync).WithName("PlaceOrder")
            .WithSummary("Place an order. Requires an Idempotency-Key header.")
            .Produces<OrderResponse>(StatusCodes.Status201Created)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status409Conflict)
            .ProducesProblem(StatusCodes.Status422UnprocessableEntity);
        group.MapGet("/{id:guid}", GetAsync).WithName("GetOrder")
            .Produces<OrderResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status404NotFound);
        group.MapPost("/{id:guid}/cancel", CancelAsync).WithName("CancelOrder")
            .WithSummary("Cancel an accepted order. Requires an Idempotency-Key header.")
            .Produces<OrderResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status409Conflict)
            .ProducesProblem(StatusCodes.Status422UnprocessableEntity);
        return app;
    }

    private static async Task<IResult> PlaceAsync(HttpContext http, OrderService orders, CancellationToken ct)
    {
        if (!TryReadKey(http, out var key, out var problem))
        {
            return problem;
        }

        PlaceOrderRequest? request;
        try
        {
            request = await http.Request.ReadFromJsonAsync<PlaceOrderRequest>(ct);
        }
        catch (Exception ex) when (ex is System.Text.Json.JsonException or BadHttpRequestException or InvalidOperationException)
        {
            return Problem(StatusCodes.Status400BadRequest, "Invalid request body", "The request body must be a JSON object with known properties only.");
        }

        var errors = OrderValidator.Validate(request, out var validated);
        if (validated is null)
        {
            return TypedResults.ValidationProblem(errors);
        }

        var result = await orders.PlaceAsync(validated, key, ct);
        return ToHttpResult(http, result);
    }

    private static async Task<IResult> CancelAsync(Guid id, HttpContext http, OrderService orders, CancellationToken ct)
    {
        if (!TryReadKey(http, out var key, out var problem))
        {
            return problem;
        }

        var result = await orders.CancelAsync(id, key, ct);
        return result.Outcome switch
        {
            WriteOutcome.NotFound => Problem(StatusCodes.Status404NotFound, "Order not found", $"No order with id {id} exists."),
            WriteOutcome.InvalidState => Problem(StatusCodes.Status409Conflict, "Order already cancelled", "The order was already cancelled by an earlier request."),
            _ => ToHttpResult(http, result),
        };
    }

    private static async Task<Results<ContentHttpResult, ProblemHttpResult>> GetAsync(Guid id, OrderService orders, CancellationToken ct)
    {
        var order = await orders.GetAsync(id, ct);
        if (order is null)
        {
            return TypedResults.Problem(title: "Order not found", statusCode: StatusCodes.Status404NotFound);
        }

        return TypedResults.Content(System.Text.Json.JsonSerializer.Serialize(OrderResponse.From(order), OrderService.JsonOptions), "application/json", Encoding.UTF8);
    }

    private static IResult ToHttpResult(HttpContext http, WriteResult result)
    {
        switch (result.Outcome)
        {
            case WriteOutcome.Completed:
            case WriteOutcome.Replayed:
                if (result.Outcome == WriteOutcome.Replayed)
                {
                    http.Response.Headers[ReplayedHeader] = "true";
                }

                if (result.Location is not null)
                {
                    http.Response.Headers.Location = result.Location;
                }

                return TypedResults.Content(result.Body!, "application/json", Encoding.UTF8, result.Status);
            case WriteOutcome.FingerprintMismatch:
                return Problem(StatusCodes.Status422UnprocessableEntity, "Idempotency key reused with a different request",
                    "This Idempotency-Key was already used with a different request.");
            case WriteOutcome.InFlight:
                http.Response.Headers.RetryAfter = "1";
                return Problem(StatusCodes.Status409Conflict, "Request with this Idempotency-Key is in progress",
                    "A request with this Idempotency-Key is still being processed. Retry later.");
            default:
                return Problem(StatusCodes.Status500InternalServerError, "Unexpected outcome", null);
        }
    }

    private static bool TryReadKey(HttpContext http, out string key, out IResult problem)
    {
        key = string.Empty;
        problem = Results.Empty;
        if (!http.Request.Headers.TryGetValue("Idempotency-Key", out var values) || string.IsNullOrEmpty(values.ToString()))
        {
            problem = Problem(StatusCodes.Status400BadRequest, "Missing Idempotency-Key header", "Write requests must include an Idempotency-Key header.");
            return false;
        }

        key = values.ToString();
        if (values.Count != 1 || !OrderValidator.IsValidIdempotencyKey(key))
        {
            problem = Problem(StatusCodes.Status400BadRequest, "Invalid Idempotency-Key header",
                $"The Idempotency-Key must be a single value of 1-{OrderValidator.MaxIdempotencyKeyLength} visible ASCII characters without spaces.");
            return false;
        }

        return true;
    }

    private static ProblemHttpResult Problem(int status, string title, string? detail) =>
        TypedResults.Problem(title: title, detail: detail, statusCode: status);
}
