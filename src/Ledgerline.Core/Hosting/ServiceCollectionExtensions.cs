using Ledgerline.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Ledgerline.Hosting;

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Adds the engine: registry, client, worker and outbox dispatcher. Uses the in-memory store unless another is chosen.
    /// </summary>
    public static IServiceCollection AddLedgerline(this IServiceCollection services, Action<LedgerlineBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        services.AddOptions<LedgerlineOptions>();
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton(sp => new WorkflowRegistry(sp.GetServices<WorkflowDescriptor>()));
        services.TryAddSingleton<IWorkflowClient, WorkflowClient>();
        services.TryAddSingleton<LedgerlineWorker>();
        services.TryAddSingleton<OutboxDispatcher>();

        configure(new LedgerlineBuilder(services));

        services.TryAddSingleton<IWorkflowStore, InMemoryWorkflowStore>();
        return services;
    }

    /// <summary>Runs the worker and outbox dispatcher as hosted background services.</summary>
    public static IServiceCollection AddLedgerlineWorker(this IServiceCollection services)
    {
        services.AddHostedService<LedgerlineHostedService>();
        return services;
    }
}

internal sealed class LedgerlineHostedService(LedgerlineWorker worker, OutboxDispatcher dispatcher) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.WhenAll(worker.RunAsync(stoppingToken), dispatcher.RunAsync(stoppingToken));
}
