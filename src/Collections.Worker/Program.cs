using Collections.Worker.Infrastructure;
using Collections.Worker.Messaging;
using Microsoft.EntityFrameworkCore;
using OpenTelemetry.Logs;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

// A Kafka worker with a small HTTP surface for health checks and nothing else.
var builder = WebApplication.CreateBuilder(args);

var cs = builder.Configuration.GetConnectionString("Collections") ?? "Host=localhost;Database=collections;Username=collections;Password=collections";
builder.Services.AddDbContext<CollectionsDbContext>(o =>
{
    if (builder.Configuration["Database:Provider"] == "Sqlite") o.UseSqlite(cs); else o.UseNpgsql(cs);
});
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<CollectionsMetrics>();
builder.Services.AddSingleton<AccountLock>();
builder.Services.AddScoped<CollectionsHandler>();

builder.Services.AddKafkaMessaging(builder.Configuration);
builder.Services.AddKafkaConsumer<KafkaCollectionsHandler>(builder.Configuration,
    builder.Configuration["Kafka:Topics:LoanStatus"] ?? "loan.status-changed",
    builder.Configuration["Kafka:Topics:Promises"] ?? "collections.promises");
builder.Services.AddSingleton<IActionGateway, KafkaActionGateway>();
builder.Services.AddSingleton<ActionDispatcher>();
if (builder.Configuration["Actions:Enabled"] != "false")
    builder.Services.AddHostedService(sp => sp.GetRequiredService<ActionDispatcher>());

builder.Services.AddHealthChecks().AddDbContextCheck<CollectionsDbContext>("database", tags: ["ready"]);

builder.Logging.AddJsonConsole(o => o.IncludeScopes = true);
builder.Logging.AddOpenTelemetry(o => { o.IncludeFormattedMessage = true; o.IncludeScopes = true; });
builder.Services.AddOpenTelemetry()
    .ConfigureResource(r => r.AddService("collections-worker", serviceVersion: "1.0.0"))
    .WithTracing(t => t.AddAspNetCoreInstrumentation().AddSource(KafkaTelemetry.SourceName).AddOtlpExporter())
    .WithMetrics(m => m.AddAspNetCoreInstrumentation().AddRuntimeInstrumentation().AddMeter(CollectionsMetrics.MeterName).AddOtlpExporter())
    .WithLogging(l => l.AddOtlpExporter());

var app = builder.Build();
using (var scope = app.Services.CreateScope())
    scope.ServiceProvider.GetRequiredService<CollectionsDbContext>().Database.EnsureCreated();

app.MapHealthChecks("/health/live", new() { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new() { Predicate = c => c.Tags.Contains("ready") });
app.Run();

public partial class Program;
