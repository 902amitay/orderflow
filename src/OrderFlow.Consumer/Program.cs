using Microsoft.EntityFrameworkCore;
using OrderFlow.Consumer;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSingleton(TimeProvider.System);

var connectionString = builder.Configuration.GetConnectionString("OrderFlow");
if (string.IsNullOrWhiteSpace(connectionString))
{
    throw new InvalidOperationException("ConnectionStrings:OrderFlow is not configured. Set the ConnectionStrings__OrderFlow environment variable.");
}

builder.Services.AddDbContext<ConsumerDbContext>(o =>
    o.UseNpgsql(connectionString, n => n.MigrationsHistoryTable("__EFMigrationsHistory_Consumer")));
builder.Services.AddScoped<PositionProjection>();

builder.Services.AddOptions<RabbitMqOptions>().BindConfiguration(RabbitMqOptions.SectionName).ValidateDataAnnotations().ValidateOnStart();
builder.Services.AddOptions<ConsumerOptions>().BindConfiguration(ConsumerOptions.SectionName).ValidateDataAnnotations().ValidateOnStart();
builder.Services.AddHostedService<RabbitMqConsumerService>();

builder.Services.AddHealthChecks().AddDbContextCheck<ConsumerDbContext>("database", tags: ["ready"]);

var app = builder.Build();

app.MapHealthChecks("/health/live", new Microsoft.AspNetCore.Diagnostics.HealthChecks.HealthCheckOptions { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new Microsoft.AspNetCore.Diagnostics.HealthChecks.HealthCheckOptions { Predicate = c => c.Tags.Contains("ready") });

// Read-only view of the projection, for inspecting the result of the event flow.
app.MapGet("/positions/{accountId}", async (string accountId, ConsumerDbContext db, CancellationToken ct) =>
    await db.Positions.AsNoTracking().Where(p => p.AccountId == accountId).OrderBy(p => p.Instrument)
        .Select(p => new { p.AccountId, p.Instrument, p.NetQuantity, p.UpdatedAt }).ToListAsync(ct));

if (app.Configuration.GetValue("Database:MigrateOnStartup", false))
{
    await using var scope = app.Services.CreateAsyncScope();
    await scope.ServiceProvider.GetRequiredService<ConsumerDbContext>().Database.MigrateAsync();
}

await app.RunAsync();

/// <summary>Entry point marker for WebApplicationFactory.</summary>
public partial class Program;
