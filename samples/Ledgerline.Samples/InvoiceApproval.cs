using Ledgerline.Hosting;

namespace Ledgerline.Samples;

public sealed record Invoice(string Number, string Supplier, string PurchaseOrder, decimal Amount, string Approver);

public enum InvoiceResult
{
    AutoApprovedAndScheduled,
    ApprovedAndScheduled,
    Rejected,
    RejectedNoDecision,
    PaymentFailedFundsReleased,
    InvalidPurchaseOrder,
}

public sealed record InvoiceOutcome(InvoiceResult Result, string? PaymentReference = null, string? Note = null);

public sealed record ApprovalRequest(string To, string Invoice, decimal Amount, string Supplier);

public sealed record Escalation(string Invoice, string Reason);

public sealed record SupplierNotice(string Supplier, string Invoice, string Message);

public sealed record ApprovalDecision(bool Approved, string By, string? Comment = null);

public interface IFinanceSystem
{
    /// <summary>Returns the open amount on a purchase order, or null if the PO does not exist.</summary>
    Task<decimal?> GetOpenAmountAsync(string purchaseOrder, CancellationToken cancellationToken);

    Task<string> ReserveFundsAsync(string invoice, decimal amount, string idempotencyKey, CancellationToken cancellationToken);

    Task<string> SchedulePaymentAsync(string invoice, string reservation, string idempotencyKey, CancellationToken cancellationToken);

    Task ReleaseFundsAsync(string reservation, string idempotencyKey, CancellationToken cancellationToken);
}

/// <summary>
/// Three-way checks an invoice against its purchase order, auto-approves small amounts, asks a person for the rest
/// with an escalation if they go quiet, then reserves funds and schedules payment. If payment fails for good,
/// the reservation is released: a saga with compensation.
/// </summary>
[Workflow("invoice-approval", MinutesSavedPerRun = 12)]
public sealed class InvoiceApproval(IFinanceSystem finance) : IWorkflow<Invoice, InvoiceOutcome>
{
    public const decimal AutoApproveLimit = 5_000m;
    public static readonly TimeSpan DecisionWindow = TimeSpan.FromHours(48);
    public static readonly TimeSpan EscalationWindow = TimeSpan.FromHours(24);

    private static readonly StepOptions FinanceCall = new() { MaxAttempts = 5, InitialBackoff = TimeSpan.FromSeconds(10), Timeout = TimeSpan.FromSeconds(30) };

    public async Task<InvoiceOutcome> RunAsync(WorkflowContext ctx, Invoice invoice)
    {
        var openAmount = await ctx.StepAsync("lookup-purchase-order", ct => finance.GetOpenAmountAsync(invoice.PurchaseOrder, ct), FinanceCall);
        if (openAmount is null || openAmount < invoice.Amount)
        {
            await ctx.SendAsync(new SupplierNotice(invoice.Supplier, invoice.Number, $"Invoice {invoice.Number} does not match an open purchase order."));
            return new InvoiceOutcome(InvoiceResult.InvalidPurchaseOrder, Note: openAmount is null ? "unknown PO" : $"PO has {openAmount:0.00} open");
        }

        var autoApproved = invoice.Amount <= AutoApproveLimit;
        if (!autoApproved)
        {
            await ctx.SendAsync(new ApprovalRequest(invoice.Approver, invoice.Number, invoice.Amount, invoice.Supplier));
            var decision = await ctx.WaitForSignalAsync<ApprovalDecision>("decision", DecisionWindow);
            if (!decision.Received)
            {
                await ctx.SendAsync(new Escalation(invoice.Number, $"No decision from {invoice.Approver} in {DecisionWindow.TotalHours:0} hours"));
                decision = await ctx.WaitForSignalAsync<ApprovalDecision>("decision", EscalationWindow);
            }

            if (!decision.Received)
            {
                return new InvoiceOutcome(InvoiceResult.RejectedNoDecision);
            }

            if (!decision.Value!.Approved)
            {
                await ctx.SendAsync(new SupplierNotice(invoice.Supplier, invoice.Number, $"Invoice {invoice.Number} was not approved."));
                return new InvoiceOutcome(InvoiceResult.Rejected, Note: decision.Value.Comment);
            }
        }

        var reservation = await ctx.StepAsync("reserve-funds", (step, ct) => finance.ReserveFundsAsync(invoice.Number, invoice.Amount, step.IdempotencyKey, ct), FinanceCall);
        try
        {
            var payment = await ctx.StepAsync("schedule-payment", (step, ct) => finance.SchedulePaymentAsync(invoice.Number, reservation, step.IdempotencyKey, ct), FinanceCall);
            return new InvoiceOutcome(autoApproved ? InvoiceResult.AutoApprovedAndScheduled : InvoiceResult.ApprovedAndScheduled, payment);
        }
        catch (StepFailedException failure)
        {
            // Compensate: give the reserved money back and tell finance why.
            await ctx.StepAsync("release-funds", async (step, ct) =>
            {
                await finance.ReleaseFundsAsync(reservation, step.IdempotencyKey, ct);
                return true;
            }, FinanceCall);
            await ctx.SendAsync(new Escalation(invoice.Number, $"Payment could not be scheduled: {failure.Reason}. Funds released."));
            return new InvoiceOutcome(InvoiceResult.PaymentFailedFundsReleased, Note: failure.Reason);
        }
    }
}
