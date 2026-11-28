using System.Text.Json;
using Ledgerline.Hosting;
using Ledgerline.Storage;
using OpenTelemetry;

namespace Ledgerline.Api;

public sealed record WorkflowInfo(string Name, string Input, string Output, double MinutesSavedPerRun);

public sealed record StartResponse(Guid RunId, bool Created);

public sealed record RunView(
    Guid RunId,
    string Workflow,
    RunStatus Status,
    JsonElement Input,
    JsonElement? Output,
    string? Error,
    DateTimeOffset CreatedAt,
    DateTimeOffset? CompletedAt,
    DateTimeOffset? WakeAt,
    string? AwaitingSignal,
    IReadOnlyList<JournalEvent> Journal)
{
    public static RunView From(RunSnapshot run) => new(
        run.RunId, run.Workflow, run.Status, run.Input, run.Output, run.Error, run.CreatedAt, run.CompletedAt, run.WakeAt, run.AwaitingSignal, run.Journal);
}

public sealed record ImpactLine(string Workflow, int Runs, double HoursSaved, decimal Value);

public sealed record ImpactReport(IReadOnlyList<ImpactLine> Workflows, double TotalHoursSaved, decimal TotalValue, decimal HourlyRate, string Currency)
{
    public static ImpactReport From(IReadOnlyList<ImpactSummary> rows, LedgerlineOptions options)
    {
        var lines = rows.Select(r =>
        {
            var hours = Math.Round(r.MinutesSaved / 60, 2);
            return new ImpactLine(r.Workflow, r.Runs, hours, Math.Round((decimal)(r.MinutesSaved / 60) * options.HourlyRate, 2));
        }).ToList();
        return new ImpactReport(lines, lines.Sum(l => l.HoursSaved), lines.Sum(l => l.Value), options.HourlyRate, options.Currency);
    }
}

public sealed record StatsView(IReadOnlyList<RunCount> Runs, OutboxStats Outbox);

internal static class TelemetryExtensions
{
    /// <summary>Exports over OTLP only when an endpoint is configured, so local runs stay quiet.</summary>
    public static IOpenTelemetryBuilder UseOtlpExporterWhenConfigured(this IOpenTelemetryBuilder builder, IConfiguration configuration)
    {
        if (!string.IsNullOrWhiteSpace(configuration["OTEL_EXPORTER_OTLP_ENDPOINT"]))
        {
            builder.UseOtlpExporter();
        }

        return builder;
    }
}
