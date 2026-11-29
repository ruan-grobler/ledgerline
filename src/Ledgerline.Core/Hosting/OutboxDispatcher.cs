using Ledgerline.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Ledgerline.Hosting;

/// <summary>
/// Delivers outbox messages at least once, with exponential back-off, and dead-letters a message
/// after <see cref="LedgerlineOptions.OutboxMaxAttempts"/> failures.
/// </summary>
public sealed class OutboxDispatcher
{
    private readonly IWorkflowStore _store;
    private readonly IServiceProvider _services;
    private readonly TimeProvider _time;
    private readonly LedgerlineOptions _options;
    private readonly ILogger _logger;
    private readonly Dictionary<string, OutboxRoute> _routes;

    public OutboxDispatcher(
        IWorkflowStore store,
        IServiceProvider services,
        TimeProvider time,
        IOptions<LedgerlineOptions> options,
        ILogger<OutboxDispatcher>? logger = null)
    {
        _store = store;
        _services = services;
        _time = time;
        _options = options.Value;
        _logger = logger ?? NullLogger<OutboxDispatcher>.Instance;
        _routes = services.GetServices<OutboxRoute>().ToDictionary(r => r.Type, StringComparer.Ordinal);
        DispatcherId = $"{_options.WorkerId}/outbox";
    }

    public string DispatcherId { get; }

    public async Task RunAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            int delivered;
            try
            {
                delivered = await RunOnceAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Outbox poll failed");
                delivered = 0;
            }

            if (delivered == 0)
            {
                try
                {
                    await Task.Delay(_options.PollInterval, _time, stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    /// <summary>Leases one batch and tries to deliver each message. Returns how many were leased.</summary>
    public async Task<int> RunOnceAsync(CancellationToken cancellationToken = default)
    {
        var now = _time.GetUtcNow();
        var batch = await _store.LeaseOutboxAsync(DispatcherId, _options.OutboxBatchSize, now, now + _options.LeaseDuration, cancellationToken).ConfigureAwait(false);
        foreach (var message in batch)
        {
            await DeliverAsync(message, cancellationToken).ConfigureAwait(false);
        }

        return batch.Count;
    }

    private async Task DeliverAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        using var span = LedgerlineTelemetry.Source.StartActivity($"outbox {message.Type}");
        span?.SetTag("ledgerline.message_id", message.Id);

        if (!_routes.TryGetValue(message.Type, out var route))
        {
            await _store.FailOutboxAsync(message.Id, DispatcherId, $"no handler for {message.Type}", retryAt: null, cancellationToken).ConfigureAwait(false);
            return;
        }

        try
        {
            await using var scope = _services.CreateAsyncScope();
            await route.Dispatch(scope.ServiceProvider, message, _options.Json, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            LedgerlineTelemetry.OutboxFailed.Add(1);
            var retryAt = message.Attempts >= _options.OutboxMaxAttempts
                ? (DateTimeOffset?)null
                : _time.GetUtcNow() + (_options.OutboxInitialBackoff * Math.Pow(2, message.Attempts - 1));
            _logger.LogWarning(ex, "Delivery of {MessageId} failed on attempt {Attempt}", message.Id, message.Attempts);
            await _store.FailOutboxAsync(message.Id, DispatcherId, ex.Message, retryAt, cancellationToken).ConfigureAwait(false);
            return;
        }

        LedgerlineTelemetry.OutboxDispatched.Add(1);
        await _store.CompleteOutboxAsync(message.Id, DispatcherId, _time.GetUtcNow(), cancellationToken).ConfigureAwait(false);
    }
}
