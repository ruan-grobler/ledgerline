using System.Collections.Concurrent;
using Ledgerline.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Ledgerline.Samples;

/// <summary>
/// Stands in for an SMS provider. It accepts each message id once, like a provider called with an idempotency key,
/// and counts the redeliveries it dropped so tests can prove nobody got the same text twice.
/// </summary>
public sealed class FakeSmsGateway
{
    private readonly ConcurrentDictionary<string, SendSms> _accepted = new();
    private int _duplicatesDropped;
    private int _calls;

    public IReadOnlyDictionary<string, SendSms> Accepted => _accepted;

    public int DuplicatesDropped => Volatile.Read(ref _duplicatesDropped);

    public int Calls => Volatile.Read(ref _calls);

    /// <summary>Set to make the next N calls fail, to exercise outbox retries.</summary>
    public int FailNext { get; set; }

    public void Send(string messageId, SendSms sms)
    {
        Interlocked.Increment(ref _calls);
        if (FailNext > 0)
        {
            FailNext--;
            throw new HttpRequestException("SMS provider returned 503");
        }

        if (!_accepted.TryAdd(messageId, sms))
        {
            Interlocked.Increment(ref _duplicatesDropped);
        }
    }
}

public sealed class SmsHandler(FakeSmsGateway gateway) : IOutboxHandler<SendSms>
{
    public Task HandleAsync(OutboxEnvelope<SendSms> envelope, CancellationToken cancellationToken)
    {
        gateway.Send(envelope.MessageId, envelope.Message);
        return Task.CompletedTask;
    }
}

/// <summary>Collects every non-SMS notice (approval requests, escalations, supplier notices) by message id.</summary>
public sealed class FakeNotifier
{
    private readonly ConcurrentDictionary<string, object> _sent = new();

    public IReadOnlyDictionary<string, object> Sent => _sent;

    public void Record(string messageId, object message) => _sent.TryAdd(messageId, message);
}

public sealed class InMemoryOptOutRegistry : IOptOutRegistry
{
    private readonly ConcurrentDictionary<string, bool> _optedOut = new();

    public void OptOut(string number) => _optedOut[number] = true;

    public Task<bool> HasOptedOutAsync(string number, CancellationToken cancellationToken) => Task.FromResult(_optedOut.ContainsKey(number));
}

/// <summary>A finance system with purchase orders in memory. Idempotency keys make reserve, pay and release safe to retry.</summary>
public sealed class FakeFinanceSystem : IFinanceSystem
{
    private readonly ConcurrentDictionary<string, decimal> _purchaseOrders = new();
    private readonly ConcurrentDictionary<string, string> _byIdempotencyKey = new();
    private readonly ConcurrentDictionary<string, decimal> _reserved = new();
    private int _sequence;

    public IReadOnlyDictionary<string, decimal> Reserved => _reserved;

    /// <summary>Invoices whose payment the bank rejects permanently.</summary>
    public HashSet<string> RejectPaymentFor { get; } = [];

    /// <summary>Transient failures to throw before the next PO lookup succeeds.</summary>
    public int TransientLookupFailures { get; set; }

    public void AddPurchaseOrder(string number, decimal openAmount) => _purchaseOrders[number] = openAmount;

    public Task<decimal?> GetOpenAmountAsync(string purchaseOrder, CancellationToken cancellationToken)
    {
        if (TransientLookupFailures > 0)
        {
            TransientLookupFailures--;
            throw new TimeoutException("ERP did not answer in time");
        }

        return Task.FromResult(_purchaseOrders.TryGetValue(purchaseOrder, out var amount) ? amount : (decimal?)null);
    }

    public Task<string> ReserveFundsAsync(string invoice, decimal amount, string idempotencyKey, CancellationToken cancellationToken)
    {
        var reservation = _byIdempotencyKey.GetOrAdd(idempotencyKey, _ => $"RES-{Interlocked.Increment(ref _sequence):D5}");
        _reserved[reservation] = amount;
        return Task.FromResult(reservation);
    }

    public Task<string> SchedulePaymentAsync(string invoice, string reservation, string idempotencyKey, CancellationToken cancellationToken)
    {
        if (RejectPaymentFor.Contains(invoice))
        {
            throw new PermanentFailureException("bank rejected the beneficiary account");
        }

        return Task.FromResult(_byIdempotencyKey.GetOrAdd(idempotencyKey, _ => $"PAY-{Interlocked.Increment(ref _sequence):D5}"));
    }

    public Task ReleaseFundsAsync(string reservation, string idempotencyKey, CancellationToken cancellationToken)
    {
        _reserved.TryRemove(reservation, out _);
        return Task.CompletedTask;
    }
}

public static class SampleRegistration
{
    /// <summary>Registers both sample workflows, their outbox handlers and the fake back-ends.</summary>
    public static LedgerlineBuilder AddSamples(this LedgerlineBuilder builder)
    {
        builder.Services.AddSingleton<FakeSmsGateway>();
        builder.Services.AddSingleton<FakeNotifier>();
        builder.Services.AddSingleton<InMemoryOptOutRegistry>();
        builder.Services.AddSingleton<IOptOutRegistry>(sp => sp.GetRequiredService<InMemoryOptOutRegistry>());
        builder.Services.AddSingleton<FakeFinanceSystem>();
        builder.Services.AddSingleton<IFinanceSystem>(sp => sp.GetRequiredService<FakeFinanceSystem>());
        builder.Services.AddSingleton(BusinessHours.SouthAfrica);

        return builder
            .AddGeneratedWorkflows()
            .AddOutboxHandler<SendSms, SmsHandler>()
            .AddOutboxHandler<ApprovalRequest, NotifierHandler<ApprovalRequest>>()
            .AddOutboxHandler<Escalation, NotifierHandler<Escalation>>()
            .AddOutboxHandler<SupplierNotice, NotifierHandler<SupplierNotice>>();
    }
}

/// <summary>Routes a notice type to the shared <see cref="FakeNotifier"/>.</summary>
public sealed class NotifierHandler<T>(FakeNotifier notifier) : IOutboxHandler<T>
{
    public Task HandleAsync(OutboxEnvelope<T> envelope, CancellationToken cancellationToken)
    {
        notifier.Record(envelope.MessageId, envelope.Message!);
        return Task.CompletedTask;
    }
}
