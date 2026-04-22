using ServiceB.Data;
using ServiceB.Workers;
using Microsoft.EntityFrameworkCore;

// add services
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseSqlServer(
        builder.Configuration.GetConnectionString("DefaultConnection"),
        sqlOptions =>
        {
            // Retry transient SQL failures (network hiccup, temporary unavailable, etc.)
            sqlOptions.EnableRetryOnFailure(
                maxRetryCount: 5,
                maxRetryDelay: TimeSpan.FromSeconds(10),
                errorNumbersToAdd: null);
        }));

// Best-practice projection path: build read model from EventStore persistent subscription.
if (builder.Configuration.GetValue<bool?>("EventStoreReadModel:Enabled") ?? true)
{
    builder.Services.AddHostedService<EventStoreReadModelProjectionWorker>();
}

// Command worker listens for rebuild requests emitted by ServiceA endpoint.
if (builder.Configuration.GetValue<bool?>("ReadModelRebuildCommands:Enabled") ?? true)
{
    builder.Services.AddHostedService<ReadModelRebuildCommandWorker>();
}

var host = builder.Build();

// Ensure database schema is ready before worker consumes messages.
using (var scope = host.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    // Apply EF Core migrations instead of using raw SQL schema patches.
    db.Database.Migrate();
}

host.Run();