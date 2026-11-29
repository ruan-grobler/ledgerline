using Ledgerline.Hosting;

namespace Ledgerline.Samples;

public sealed record MissedCall(string CallerNumber, string Business, string BookingLink);

public enum RecoveryResult
{
    OptedOut,
    Replied,
    RepliedAfterFollowUp,
    NoResponse,
}

public sealed record RecoveryOutcome(RecoveryResult Result, int TextsQueued, DateTimeOffset FirstTextAt);

/// <summary>An SMS waiting in the outbox.</summary>
public sealed record SendSms(string To, string Body);

/// <summary>A caller's reply, delivered to the run as the "caller-replied" signal.</summary>
public sealed record CallerReply(string Body);

public interface IOptOutRegistry
{
    Task<bool> HasOptedOutAsync(string number, CancellationToken cancellationToken);
}

/// <summary>
/// Texts every missed caller a booking link, never during quiet hours and never after an opt-out,
/// follows up once if they stay silent, and closes the loop after a day.
/// </summary>
[Workflow("missed-call-recovery", MinutesSavedPerRun = 6)]
public sealed class MissedCallRecovery(IOptOutRegistry optOuts, BusinessHours hours) : IWorkflow<MissedCall, RecoveryOutcome>
{
    public static readonly TimeSpan ReplyWindow = TimeSpan.FromHours(2);
    public static readonly TimeSpan FollowUpWindow = TimeSpan.FromHours(22);

    public async Task<RecoveryOutcome> RunAsync(WorkflowContext ctx, MissedCall call)
    {
        var optedOut = await ctx.StepAsync("check-opt-out", ct => optOuts.HasOptedOutAsync(call.CallerNumber, ct));
        if (optedOut)
        {
            return new RecoveryOutcome(RecoveryResult.OptedOut, 0, ctx.UtcNow);
        }

        // Quiet hours: hold the text until the business opens.
        var now = ctx.UtcNow;
        if (hours.NextOpening(now) is { } opening && opening > now)
        {
            await ctx.DelayUntilAsync(opening);
        }

        var firstTextAt = ctx.UtcNow;
        await ctx.SendAsync(new SendSms(call.CallerNumber, $"Sorry we missed your call at {call.Business}. Book a time here: {call.BookingLink} Reply STOP to opt out."));

        var reply = await ctx.WaitForSignalAsync<CallerReply>("caller-replied", ReplyWindow);
        if (reply.Received)
        {
            return new RecoveryOutcome(RecoveryResult.Replied, 1, firstTextAt);
        }

        // One follow-up only, and only if they still have not opted out in the meantime.
        if (await ctx.StepAsync("recheck-opt-out", ct => optOuts.HasOptedOutAsync(call.CallerNumber, ct)))
        {
            return new RecoveryOutcome(RecoveryResult.OptedOut, 1, firstTextAt);
        }

        await ctx.SendAsync(new SendSms(call.CallerNumber, $"Still keen to book at {call.Business}? Here is the link again: {call.BookingLink}"));
        var late = await ctx.WaitForSignalAsync<CallerReply>("caller-replied", FollowUpWindow);
        return new RecoveryOutcome(late.Received ? RecoveryResult.RepliedAfterFollowUp : RecoveryResult.NoResponse, 2, firstTextAt);
    }
}

/// <summary>Opening hours in the business's own time zone.</summary>
public sealed class BusinessHours(TimeZoneInfo zone, TimeOnly opens, TimeOnly closes)
{
    public static BusinessHours SouthAfrica { get; } = new(TimeZoneInfo.FindSystemTimeZoneById("Africa/Johannesburg"), new TimeOnly(8, 0), new TimeOnly(20, 0));

    /// <summary>Null while open; otherwise the next opening time.</summary>
    public DateTimeOffset? NextOpening(DateTimeOffset utcNow)
    {
        var local = TimeZoneInfo.ConvertTime(utcNow, zone);
        var time = TimeOnly.FromTimeSpan(local.TimeOfDay);
        if (time >= opens && time < closes)
        {
            return null;
        }

        var day = time >= closes ? local.Date.AddDays(1) : local.Date;
        var openingLocal = day + opens.ToTimeSpan();
        return new DateTimeOffset(openingLocal, zone.GetUtcOffset(openingLocal));
    }
}
