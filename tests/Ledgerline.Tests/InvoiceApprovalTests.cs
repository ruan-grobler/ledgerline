using Ledgerline.Samples;
using Ledgerline.Storage;

namespace Ledgerline.Tests;

public sealed class InvoiceApprovalTests
{
    private static Invoice Small => new("INV-1001", "Coastal Linen", "PO-77", 3_200m, "finance@example.test");

    private static Invoice Large => new("INV-1002", "Coastal Linen", "PO-78", 48_000m, "finance@example.test");

    [Fact]
    public async Task Auto_approves_small_invoices_and_schedules_payment()
    {
        await using var h = new Harness();
        h.Finance.AddPurchaseOrder("PO-77", 10_000m);
        var run = await h.Client.StartInvoiceApprovalAsync(Small);
        await h.DrainAsync();

        var outcome = await h.OutputAsync<InvoiceOutcome>(run.RunId);
        Assert.Equal(InvoiceResult.AutoApprovedAndScheduled, outcome.Result);
        Assert.StartsWith("PAY-", outcome.PaymentReference, StringComparison.Ordinal);
        Assert.Empty(h.Notifier.Sent);
    }

    [Fact]
    public async Task Asks_a_person_for_large_invoices_and_waits_for_their_decision()
    {
        await using var h = new Harness();
        h.Finance.AddPurchaseOrder("PO-78", 50_000m);
        var run = await h.Client.StartInvoiceApprovalAsync(Large);
        await h.DrainAsync();

        Assert.IsType<ApprovalRequest>(Assert.Single(h.Notifier.Sent).Value);
        Assert.Equal(RunStatus.Suspended, (await h.RunAsync(run.RunId)).Status);

        await h.AdvanceAsync(TimeSpan.FromHours(5));
        await h.Client.SignalAsync(run.RunId, "decision", new ApprovalDecision(true, "Thandi"));
        await h.DrainAsync();

        Assert.Equal(InvoiceResult.ApprovedAndScheduled, (await h.OutputAsync<InvoiceOutcome>(run.RunId)).Result);
    }

    [Fact]
    public async Task Escalates_when_nobody_decides_in_two_days_and_gives_up_after_three()
    {
        await using var h = new Harness();
        h.Finance.AddPurchaseOrder("PO-78", 50_000m);
        var run = await h.Client.StartInvoiceApprovalAsync(Large);
        await h.DrainAsync();

        await h.AdvanceAsync(TimeSpan.FromHours(48));
        Assert.Contains(h.Notifier.Sent.Values, m => m is Escalation);

        await h.AdvanceAsync(TimeSpan.FromHours(24));
        Assert.Equal(InvoiceResult.RejectedNoDecision, (await h.OutputAsync<InvoiceOutcome>(run.RunId)).Result);
        Assert.Empty(h.Finance.Reserved);
    }

    [Fact]
    public async Task A_decision_after_the_escalation_still_counts()
    {
        await using var h = new Harness();
        h.Finance.AddPurchaseOrder("PO-78", 50_000m);
        var run = await h.Client.StartInvoiceApprovalAsync(Large);
        await h.DrainAsync();
        await h.AdvanceAsync(TimeSpan.FromHours(50));

        await h.Client.SignalAsync(run.RunId, "decision", new ApprovalDecision(false, "Thandi", "Duplicate of INV-0998"));
        await h.DrainAsync();

        var outcome = await h.OutputAsync<InvoiceOutcome>(run.RunId);
        Assert.Equal(InvoiceResult.Rejected, outcome.Result);
        Assert.Equal("Duplicate of INV-0998", outcome.Note);
        Assert.Contains(h.Notifier.Sent.Values, m => m is SupplierNotice);
    }

    [Fact]
    public async Task Rejects_an_invoice_that_does_not_match_an_open_purchase_order()
    {
        await using var h = new Harness();
        h.Finance.AddPurchaseOrder("PO-77", 1_000m);
        var run = await h.Client.StartInvoiceApprovalAsync(Small);
        await h.DrainAsync();

        Assert.Equal(InvoiceResult.InvalidPurchaseOrder, (await h.OutputAsync<InvoiceOutcome>(run.RunId)).Result);
    }

    [Fact]
    public async Task Releases_reserved_funds_when_payment_fails_for_good()
    {
        await using var h = new Harness();
        h.Finance.AddPurchaseOrder("PO-77", 10_000m);
        h.Finance.RejectPaymentFor.Add("INV-1001");
        var run = await h.Client.StartInvoiceApprovalAsync(Small);
        await h.DrainAsync();

        var outcome = await h.OutputAsync<InvoiceOutcome>(run.RunId);
        Assert.Equal(InvoiceResult.PaymentFailedFundsReleased, outcome.Result);
        Assert.Empty(h.Finance.Reserved);
        Assert.Contains(h.Notifier.Sent.Values, m => m is Escalation e && e.Reason.Contains("Funds released", StringComparison.Ordinal));

        var journal = (await h.RunAsync(run.RunId)).Journal;
        Assert.Contains(journal, e => e is StepFailed { Name: "schedule-payment", Attempts: 1 });
        Assert.Contains(journal, e => e is StepCompleted { Name: "release-funds" });
    }

    [Fact]
    public async Task Retries_a_flaky_erp_with_durable_back_off()
    {
        await using var h = new Harness();
        h.Finance.AddPurchaseOrder("PO-77", 10_000m);
        h.Finance.TransientLookupFailures = 2;
        var run = await h.Client.StartInvoiceApprovalAsync(Small);

        await h.DrainAsync();
        await h.AdvanceAsync(TimeSpan.FromSeconds(10)); // first back-off: 10 s
        Assert.Equal(RunStatus.Suspended, (await h.RunAsync(run.RunId)).Status);
        await h.AdvanceAsync(TimeSpan.FromSeconds(20)); // second back-off: 20 s

        Assert.Equal(InvoiceResult.AutoApprovedAndScheduled, (await h.OutputAsync<InvoiceOutcome>(run.RunId)).Result);
        var failures = (await h.RunAsync(run.RunId)).Journal.OfType<StepAttemptFailed>().ToList();
        Assert.Equal([1, 2], failures.Select(f => f.Attempt));
        Assert.Equal(TimeSpan.FromSeconds(10), failures[0].RetryAt - failures[0].At);
        Assert.Equal(TimeSpan.FromSeconds(20), failures[1].RetryAt - failures[1].At);
        Assert.Contains((await h.RunAsync(run.RunId)).Journal, e => e is StepCompleted { Name: "lookup-purchase-order", Attempts: 3 });
    }
}
