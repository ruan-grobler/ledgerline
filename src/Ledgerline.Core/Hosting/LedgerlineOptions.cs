using System.Text.Json;
using System.Text.Json.Serialization;

namespace Ledgerline.Hosting;

public sealed class LedgerlineOptions
{
    /// <summary>How inputs, step results, signals and outbox payloads are serialized.</summary>
    public JsonSerializerOptions Json { get; set; } = new(JsonSerializerDefaults.Web) { Converters = { new JsonStringEnumConverter() } };

    /// <summary>Identifies this process in leases. Must be unique per worker.</summary>
    public string WorkerId { get; set; } = $"{Environment.MachineName}-{Environment.ProcessId}-{Guid.NewGuid().ToString("N")[..6]}";

    /// <summary>How long a worker owns a run without renewing. A crashed worker's runs come back after this.</summary>
    public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Runs leased per poll.</summary>
    public int BatchSize { get; set; } = 16;

    /// <summary>Runs executed at the same time by one worker.</summary>
    public int MaxConcurrency { get; set; } = 8;

    public TimeSpan PollInterval { get; set; } = TimeSpan.FromMilliseconds(500);

    public int OutboxBatchSize { get; set; } = 32;

    /// <summary>Deliveries tried before a message is dead-lettered.</summary>
    public int OutboxMaxAttempts { get; set; } = 8;

    public TimeSpan OutboxInitialBackoff { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Value of one hour of the manual work the workflows replace, for the impact report.</summary>
    public decimal HourlyRate { get; set; }

    public string Currency { get; set; } = "ZAR";
}
