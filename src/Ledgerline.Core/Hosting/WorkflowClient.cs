using System.Text.Json;
using Ledgerline.Storage;
using Microsoft.Extensions.Options;

namespace Ledgerline.Hosting;

/// <summary>Starts runs, sends signals and reads state. Generated extension methods add a typed start method per workflow.</summary>
public interface IWorkflowClient
{
    Task<StartResult> StartAsync<TInput>(string workflow, TInput input, string? idempotencyKey = null, CancellationToken cancellationToken = default);

    /// <summary>Starts a run from raw JSON, for HTTP callers. The input is checked against the workflow's input type first.</summary>
    Task<StartResult> StartAsync(string workflow, JsonElement input, string? idempotencyKey = null, CancellationToken cancellationToken = default);

    Task<bool> SignalAsync<TPayload>(Guid runId, string signal, TPayload payload, CancellationToken cancellationToken = default);

    Task<RunSnapshot?> GetAsync(Guid runId, CancellationToken cancellationToken = default);
}

internal sealed class WorkflowClient(IWorkflowStore store, WorkflowRegistry registry, TimeProvider time, IOptions<LedgerlineOptions> options) : IWorkflowClient
{
    private readonly JsonSerializerOptions json = options.Value.Json;

    public async Task<StartResult> StartAsync<TInput>(string workflow, TInput input, string? idempotencyKey = null, CancellationToken cancellationToken = default)
    {
        if (!registry.TryGet(workflow, out var descriptor))
        {
            throw new ArgumentException($"No workflow is registered as '{workflow}'.", nameof(workflow));
        }

        if (descriptor.InputType != typeof(TInput))
        {
            throw new ArgumentException($"Workflow '{workflow}' takes {descriptor.InputType.Name}, not {typeof(TInput).Name}.", nameof(input));
        }

        return await CreateAsync(workflow, JsonSerializer.SerializeToElement(input, json), idempotencyKey, cancellationToken).ConfigureAwait(false);
    }

    public async Task<StartResult> StartAsync(string workflow, JsonElement input, string? idempotencyKey = null, CancellationToken cancellationToken = default)
    {
        if (!registry.TryGet(workflow, out var descriptor))
        {
            throw new ArgumentException($"No workflow is registered as '{workflow}'.", nameof(workflow));
        }

        object? typed;
        try
        {
            typed = input.Deserialize(descriptor.InputType, json);
        }
        catch (JsonException ex)
        {
            throw new ArgumentException($"The input is not a valid {descriptor.InputType.Name}: {ex.Message}", nameof(input), ex);
        }

        if (typed is null)
        {
            throw new ArgumentException($"The input is not a valid {descriptor.InputType.Name}.", nameof(input));
        }

        // Store the normalised form, so a run always replays from input its workflow can read.
        return await CreateAsync(workflow, JsonSerializer.SerializeToElement(typed, descriptor.InputType, json), idempotencyKey, cancellationToken).ConfigureAwait(false);
    }

    private async Task<StartResult> CreateAsync(string workflow, JsonElement input, string? idempotencyKey, CancellationToken cancellationToken)
    {
        var now = time.GetUtcNow();
        var result = await store.CreateRunAsync(new NewRun(Guid.CreateVersion7(now), workflow, idempotencyKey, input, now), cancellationToken).ConfigureAwait(false);

        if (result.Created)
        {
            LedgerlineTelemetry.RunsStarted.Add(1, new KeyValuePair<string, object?>("workflow", workflow));
        }

        return result;
    }

    public Task<bool> SignalAsync<TPayload>(Guid runId, string signal, TPayload payload, CancellationToken cancellationToken = default) =>
        store.SendSignalAsync(runId, signal, JsonSerializer.SerializeToElement(payload, json), time.GetUtcNow(), cancellationToken);

    public Task<RunSnapshot?> GetAsync(Guid runId, CancellationToken cancellationToken = default) => store.GetRunAsync(runId, cancellationToken);
}
