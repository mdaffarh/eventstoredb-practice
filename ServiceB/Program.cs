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
builder.Services.AddHostedService<CustomerConsumerB>();

var host = builder.Build();

// Ensure database schema is ready before worker consumes messages.
using (var scope = host.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    db.Database.EnsureCreated();

    db.Database.ExecuteSqlRaw(@"
IF COL_LENGTH('Customers', 'CustomerId') IS NULL
BEGIN
    ALTER TABLE [Customers]
    ADD [CustomerId] UNIQUEIDENTIFIER NOT NULL CONSTRAINT [DF_Customers_CustomerId] DEFAULT NEWID();
END");
}

host.Run();