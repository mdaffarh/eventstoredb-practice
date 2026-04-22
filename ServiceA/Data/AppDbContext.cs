using Microsoft.EntityFrameworkCore;
using SharedModels;

namespace ServiceA.Data;

public class AppDbContext : DbContext
{
    public AppDbContext(DbContextOptions<AppDbContext> options) : base(options)
    {
    }

    // using shared models
    public DbSet<CustomerCreated> Customers => Set<CustomerCreated>();
    public DbSet<ProcessedMessage> ProcessedMessages => Set<ProcessedMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);

        modelBuilder.Entity<CustomerCreated>(entity =>
        {
            // Unique stable id for cross-service update matching.
            entity.HasIndex(x => x.CustomerId).IsUnique();
        });

        modelBuilder.Entity<ProcessedMessage>(entity =>
        {
            entity.ToTable("ProcessedMessages");
            entity.HasKey(x => x.Id);
            // Unique EventId enforces idempotency at database level.
            entity.HasIndex(x => x.EventId).IsUnique();
            entity.Property(x => x.EventId).IsRequired();
            entity.Property(x => x.ProcessedAtUtc).IsRequired();
        });
    }
}