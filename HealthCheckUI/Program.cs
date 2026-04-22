using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using HealthChecks.UI.Client;

var builder = WebApplication.CreateBuilder(args);

// Add HealthCheck UI
builder.Services.AddHealthChecksUI(setupSettings: setup =>
{
    setup.AddHealthCheckEndpoint("Service A", "http://service-a:8080/health");
    setup.AddHealthCheckEndpoint("Service B", "http://service-b:8080/health");
})
.AddInMemoryStorage();

var app = builder.Build();

app.UseRouting();

app.UseEndpoints(endpoints =>
{
    endpoints.MapHealthChecksUI(setup =>
    {
        setup.UIPath = "/health-ui";
    });
});

app.MapGet("/", () => Results.Redirect("/health-ui"));

app.Run();