using System.Text.Json;
using System.Text.Json.Serialization;
using Ledgerline;
using Ledgerline.Api;
using Ledgerline.Hosting;
using Ledgerline.Postgres;
using Ledgerline.Samples;
using Ledgerline.Storage;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.Extensions.Options;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

var builder = WebApplication.CreateBuilder(args);
var connectionString = builder.Configuration.GetConnectionString("Ledgerline");

builder.Services.AddLedgerline(ledgerline =>
{
    ledgerline.Configure(builder.Configuration.GetSection("Ledgerline").Bind).AddSamples();
    if (!string.IsNullOrWhiteSpace(connectionString))
    {
        ledgerline.UsePostgres(connectionString);
    }
});
builder.Services.AddLedgerlineWorker();
builder.Services.ConfigureHttpJsonOptions(o => o.SerializerOptions.Converters.Add(new JsonStringEnumConverter()));
builder.Services.AddOpenApi();
builder.Services.AddProblemDetails();
builder.Services.AddHealthChecks();
builder.Services.AddOpenTelemetry()
    .WithTracing(t => t.AddSource(LedgerlineTelemetry.Name).AddAspNetCoreInstrumentation())
    .WithMetrics(m => m.AddMeter(LedgerlineTelemetry.Name).AddAspNetCoreInstrumentation())
    .UseOtlpExporterWhenConfigured(builder.Configuration);

var app = builder.Build();

if (app.Services.GetService<PostgresWorkflowStore>() is { } postgres)
{
    await postgres.MigrateAsync();
}

app.UseExceptionHandler();
app.MapOpenApi();
app.MapHealthChecks("/health");

var api = app.MapGroup("/").WithTags("Ledgerline");

api.MapGet("/workflows", (WorkflowRegistry registry) =>
        registry.All.OrderBy(w => w.Name, StringComparer.Ordinal).Select(w => new WorkflowInfo(w.Name, w.InputType.Name, w.OutputType.Name, w.MinutesSavedPerRun)))
    .WithSummary("Lists the registered workflows.");

api.MapPost("/workflows/{name}/runs", async Task<Results<Accepted<StartResponse>, Ok<StartResponse>, NotFound, ValidationProblem>> (
        string name, JsonElement input, HttpRequest request, IWorkflowClient client, WorkflowRegistry registry, CancellationToken ct) =>
    {
        if (!registry.TryGet(name, out _))
        {
            return TypedResults.NotFound();
        }

        var key = request.Headers["Idempotency-Key"].FirstOrDefault();
        try
        {
            var result = await client.StartAsync(name, input, key, ct);
            var body = new StartResponse(result.RunId, result.Created);
            return result.Created ? TypedResults.Accepted($"/runs/{result.RunId}", body) : TypedResults.Ok(body);
        }
        catch (ArgumentException ex)
        {
            return TypedResults.ValidationProblem(new Dictionary<string, string[]> { ["input"] = [ex.Message] });
        }
    })
    .WithSummary("Starts a run. Send an Idempotency-Key header to make retries safe.");

api.MapGet("/runs/{id:guid}", async Task<Results<Ok<RunView>, NotFound>> (Guid id, IWorkflowClient client, CancellationToken ct) =>
        await client.GetAsync(id, ct) is { } run ? TypedResults.Ok(RunView.From(run)) : TypedResults.NotFound())
    .WithSummary("Reads a run with its full journal.");

api.MapPost("/runs/{id:guid}/signals/{signal}", async Task<Results<Accepted, NotFound>> (
        Guid id, string signal, JsonElement payload, IWorkflowClient client, CancellationToken ct) =>
        await client.SignalAsync(id, signal, payload, ct) ? TypedResults.Accepted((string?)null) : TypedResults.NotFound())
    .WithSummary("Sends a signal (a reply, an approval) to a waiting run.");

api.MapGet("/impact", async (IWorkflowStore store, IOptions<LedgerlineOptions> options, DateTimeOffset? since, CancellationToken ct) =>
        ImpactReport.From(await store.GetImpactAsync(since, ct), options.Value))
    .WithSummary("Hours of manual work the completed runs replaced, and their value.");

api.MapGet("/stats", async (IWorkflowStore store, CancellationToken ct) =>
        new StatsView(await store.GetRunCountsAsync(ct), await store.GetOutboxStatsAsync(ct)))
    .WithSummary("Run counts by status and the state of the outbox.");

await app.RunAsync();

/// <summary>Exposed for the API integration tests.</summary>
public partial class Program;
