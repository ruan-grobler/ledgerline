using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using Ledgerline.Storage;
using Microsoft.Extensions.DependencyInjection;

namespace Ledgerline.Hosting;

/// <summary>Everything the engine needs to run one workflow type, with no reflection.</summary>
public sealed class WorkflowDescriptor
{
    public required string Name { get; init; }

    public required Type InputType { get; init; }

    public required Type OutputType { get; init; }

    public required double MinutesSavedPerRun { get; init; }

    internal Func<IServiceProvider, WorkflowContext, JsonElement, JsonSerializerOptions, Task<JsonElement>> Invoke { get; init; } = null!;
}

public sealed class WorkflowRegistry
{
    private readonly Dictionary<string, WorkflowDescriptor> _byName;

    public WorkflowRegistry(IEnumerable<WorkflowDescriptor> descriptors)
    {
        _byName = new Dictionary<string, WorkflowDescriptor>(StringComparer.Ordinal);
        foreach (var d in descriptors)
        {
            if (!_byName.TryAdd(d.Name, d))
            {
                throw new InvalidOperationException($"Two workflows are registered as '{d.Name}'.");
            }
        }
    }

    public IReadOnlyCollection<WorkflowDescriptor> All => _byName.Values;

    public bool TryGet(string name, [NotNullWhen(true)] out WorkflowDescriptor? descriptor) => _byName.TryGetValue(name, out descriptor);
}

/// <summary>Delivers outbox messages of one type to their handler.</summary>
public interface IOutboxHandler<TMessage>
{
    Task HandleAsync(OutboxEnvelope<TMessage> envelope, CancellationToken cancellationToken);
}

/// <summary>A message being delivered. <c>MessageId</c> is stable across redeliveries: use it to drop duplicates.</summary>
public sealed record OutboxEnvelope<TMessage>(string MessageId, Guid RunId, TMessage Message, int Attempt);

internal sealed record OutboxRoute(string Type, Func<IServiceProvider, OutboxMessage, JsonSerializerOptions, CancellationToken, Task> Dispatch);

public sealed class LedgerlineBuilder
{
    internal LedgerlineBuilder(IServiceCollection services) => Services = services;

    public IServiceCollection Services { get; }

    /// <summary>Registers a workflow. The source generator emits these calls; you rarely write them by hand.</summary>
    public LedgerlineBuilder AddWorkflow<TWorkflow, TInput, TOutput>(string name, double minutesSavedPerRun, Func<IServiceProvider, TWorkflow> factory)
        where TWorkflow : IWorkflow<TInput, TOutput>
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(factory);
        Services.AddSingleton(new WorkflowDescriptor
        {
            Name = name,
            InputType = typeof(TInput),
            OutputType = typeof(TOutput),
            MinutesSavedPerRun = minutesSavedPerRun,
            Invoke = async (services, context, input, json) =>
            {
                var workflow = factory(services);
                var output = await workflow.RunAsync(context, input.Deserialize<TInput>(json)!).ConfigureAwait(false);
                return JsonSerializer.SerializeToElement(output, json);
            },
        });
        return this;
    }

    public LedgerlineBuilder AddOutboxHandler<TMessage, THandler>()
        where THandler : class, IOutboxHandler<TMessage>
    {
        Services.AddTransient<THandler>();
        Services.AddSingleton(new OutboxRoute(
            typeof(TMessage).Name,
            (services, message, json, ct) => services.GetRequiredService<THandler>().HandleAsync(
                new OutboxEnvelope<TMessage>(message.Id, message.RunId, message.Payload.Deserialize<TMessage>(json)!, message.Attempts),
                ct)));
        return this;
    }

    public LedgerlineBuilder UseStore<TStore>()
        where TStore : class, IWorkflowStore
    {
        Services.AddSingleton<IWorkflowStore, TStore>();
        return this;
    }

    public LedgerlineBuilder UseStore(Func<IServiceProvider, IWorkflowStore> factory)
    {
        Services.AddSingleton(factory);
        return this;
    }

    public LedgerlineBuilder Configure(Action<LedgerlineOptions> configure)
    {
        Services.Configure(configure);
        return this;
    }
}
