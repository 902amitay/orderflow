using Microsoft.EntityFrameworkCore;
using OrderFlow.Api.Domain;

namespace OrderFlow.Api.Persistence;

public sealed class OrderFlowDbContext(DbContextOptions<OrderFlowDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<IdempotencyRecord> IdempotencyRecords => Set<IdempotencyRecord>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>(e =>
        {
            e.ToTable("orders");
            e.HasKey(o => o.Id);
            e.Property(o => o.AccountId).HasMaxLength(64).IsRequired();
            e.Property(o => o.Instrument).HasMaxLength(64).IsRequired();
            e.Property(o => o.Side).HasConversion<string>().HasMaxLength(8);
            e.Property(o => o.Status).HasConversion<string>().HasMaxLength(16);
            e.Property(o => o.Quantity).HasPrecision(18, 4);
            e.Property(o => o.Price).HasPrecision(18, 4);
            e.HasIndex(o => new { o.AccountId, o.Instrument });
        });

        modelBuilder.Entity<IdempotencyRecord>(e =>
        {
            e.ToTable("idempotency_keys");
            e.HasKey(k => new { k.Scope, k.Key });
            e.Property(k => k.Scope).HasMaxLength(120);
            e.Property(k => k.Key).HasMaxLength(OrderValidator.MaxIdempotencyKeyLength);
            e.Property(k => k.Fingerprint).HasMaxLength(64).IsRequired();
            // text, not jsonb: jsonb normalizes whitespace and key order, and a replay must return the stored bytes.
            e.Property(k => k.ResponseBody).IsRequired();
            e.Property(k => k.ResponseLocation).HasMaxLength(200);
            e.HasIndex(k => k.ExpiresAt);
        });

        modelBuilder.Entity<OutboxMessage>(e =>
        {
            e.ToTable("outbox_messages");
            e.HasKey(m => m.Id);
            e.Property(m => m.Type).HasMaxLength(100).IsRequired();
            e.Property(m => m.RoutingKey).HasMaxLength(100).IsRequired();
            e.Property(m => m.Payload).HasColumnType("jsonb").IsRequired();
            e.Property(m => m.Status).HasConversion<string>().HasMaxLength(16);
            e.Property(m => m.LastError).HasMaxLength(500);
            e.HasIndex(m => new { m.Status, m.NextAttemptAt });
            e.HasIndex(m => m.AggregateId);
        });
    }
}
