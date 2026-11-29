using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Ledgerline;

/// <summary>OpenTelemetry-compatible traces and metrics. Subscribe to the "Ledgerline" source and meter.</summary>
public static class LedgerlineTelemetry
{
    public const string Name = "Ledgerline";

    public static readonly ActivitySource Source = new(Name);

    private static readonly Meter Meter = new(Name);

    internal static readonly Counter<long> RunsStarted = Meter.CreateCounter<long>("ledgerline.runs.started");

    internal static readonly Counter<long> Turns = Meter.CreateCounter<long>("ledgerline.turns", description: "Workflow turns, tagged by outcome");

    internal static readonly Counter<long> StepsExecuted = Meter.CreateCounter<long>("ledgerline.steps.executed");

    internal static readonly Counter<long> StepsReplayed = Meter.CreateCounter<long>("ledgerline.steps.replayed");

    internal static readonly Counter<long> OutboxDispatched = Meter.CreateCounter<long>("ledgerline.outbox.dispatched");

    internal static readonly Counter<long> OutboxFailed = Meter.CreateCounter<long>("ledgerline.outbox.failed");

    internal static readonly Histogram<double> StepDuration = Meter.CreateHistogram<double>("ledgerline.step.duration", unit: "ms");
}
