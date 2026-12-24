using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using OrderFlow.Api.Auth;
using OrderFlow.Api.Messaging;
using OrderFlow.Api.Orders;
using OrderFlow.Api.Persistence;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddProblemDetails();
// Malformed JSON and unknown properties are client errors (400), also outside Development.
builder.Services.Configure<RouteHandlerOptions>(o => o.ThrowOnBadRequest = false);
builder.Services.ConfigureHttpJsonOptions(o =>
{
    o.SerializerOptions.UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow;
});
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddOpenApi();

var connectionString = builder.Configuration.GetConnectionString("OrderFlow");
if (string.IsNullOrWhiteSpace(connectionString))
{
    throw new InvalidOperationException("ConnectionStrings:OrderFlow is not configured. Set the ConnectionStrings__OrderFlow environment variable.");
}

builder.Services.AddDbContext<OrderFlowDbContext>(o => o.UseNpgsql(connectionString));
builder.Services.AddScoped<OrderService>();

builder.Services.AddOptions<RabbitMqOptions>().BindConfiguration(RabbitMqOptions.SectionName).ValidateDataAnnotations().ValidateOnStart();
builder.Services.AddOptions<OutboxOptions>().BindConfiguration(OutboxOptions.SectionName).ValidateDataAnnotations().ValidateOnStart();
builder.Services.AddOptions<IdempotencyOptions>().BindConfiguration(IdempotencyOptions.SectionName).ValidateDataAnnotations().ValidateOnStart();
builder.Services.AddSingleton<IValidateOptions<ApiKeyOptions>, ApiKeyOptionsValidator>();
builder.Services.AddOptions<ApiKeyOptions>().BindConfiguration(ApiKeyOptions.SectionName).ValidateOnStart();

builder.Services.AddSingleton<RabbitMqEventPublisher>();
builder.Services.AddSingleton<IEventPublisher>(sp => sp.GetRequiredService<RabbitMqEventPublisher>());
builder.Services.AddSingleton<IOutboxCrashPoint, NoOutboxCrashPoint>();
builder.Services.AddSingleton<OutboxDispatcher>();
builder.Services.AddSingleton<IdempotencyCleanupService>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<IdempotencyCleanupService>());

if (builder.Configuration.GetValue($"{OutboxOptions.SectionName}:Enabled", true))
{
    builder.Services.AddHostedService(sp => sp.GetRequiredService<OutboxDispatcher>());
}

builder.Services.AddHealthChecks()
    .AddCheck<DatabaseHealthCheck>("database", tags: ["ready"])
    .AddCheck<OutboxHealthCheck>("outbox", tags: ["outbox"]);

var app = builder.Build();

app.UseExceptionHandler();
app.UseStatusCodePages();
app.UseMiddleware<ApiKeyMiddleware>();

app.MapOpenApi();
app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = c => c.Tags.Contains("ready") });
app.MapHealthChecks("/health/outbox", new HealthCheckOptions { Predicate = c => c.Tags.Contains("outbox") });
app.MapOrderEndpoints();

if (app.Configuration.GetValue("Database:MigrateOnStartup", false))
{
    await using var scope = app.Services.CreateAsyncScope();
    await scope.ServiceProvider.GetRequiredService<OrderFlowDbContext>().Database.MigrateAsync();
}

await app.RunAsync();

/// <summary>Entry point marker for WebApplicationFactory.</summary>
public partial class Program;
