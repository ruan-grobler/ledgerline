using Ledgerline.Samples;
using Ledgerline.Storage;

namespace Ledgerline.Tests;

public sealed class MissedCallRecoveryTests
{
    private static readonly MissedCall Call = new("+27820000001", "Harbour Dental", "https://book.example/harbour");

    [Fact]
    public async Task Texts_the_caller_and_finishes_when_they_reply()
    {
        await using var h = new Harness();
        var run = await h.Client.StartMissedCallRecoveryAsync(Call);

        await h.DrainAsync();
        Assert.Single(h.Sms.Accepted);
        Assert.Equal(RunStatus.Suspended, (await h.RunAsync(run.RunId)).Status);

        await h.Client.SignalAsync(run.RunId, "caller-replied", new CallerReply("Tomorrow at 10 please"));
        await h.DrainAsync();

        var outcome = await h.OutputAsync<RecoveryOutcome>(run.RunId);
        Assert.Equal(RecoveryResult.Replied, outcome.Result);
        Assert.Single(h.Sms.Accepted);
    }

    [Fact]
    public async Task Follows_up_once_after_two_silent_hours_then_closes_after_a_day()
    {
        await using var h = new Harness();
        var run = await h.Client.StartMissedCallRecoveryAsync(Call);
        await h.DrainAsync();

        await h.AdvanceAsync(TimeSpan.FromHours(2));
        Assert.Equal(2, h.Sms.Accepted.Count);

        await h.AdvanceAsync(TimeSpan.FromHours(22));
        var outcome = await h.OutputAsync<RecoveryOutcome>(run.RunId);
        Assert.Equal(RecoveryResult.NoResponse, outcome.Result);
        Assert.Equal(2, h.Sms.Accepted.Count);
    }

    [Fact]
    public async Task Never_texts_someone_who_opted_out()
    {
        await using var h = new Harness();
        h.OptOuts.OptOut(Call.CallerNumber);
        var run = await h.Client.StartMissedCallRecoveryAsync(Call);
        await h.DrainAsync();

        Assert.Equal(RecoveryResult.OptedOut, (await h.OutputAsync<RecoveryOutcome>(run.RunId)).Result);
        Assert.Empty(h.Sms.Accepted);
    }

    [Fact]
    public async Task Skips_the_follow_up_if_they_opt_out_after_the_first_text()
    {
        await using var h = new Harness();
        var run = await h.Client.StartMissedCallRecoveryAsync(Call);
        await h.DrainAsync();

        h.OptOuts.OptOut(Call.CallerNumber);
        await h.AdvanceAsync(TimeSpan.FromHours(2));

        Assert.Equal(RecoveryResult.OptedOut, (await h.OutputAsync<RecoveryOutcome>(run.RunId)).Result);
        Assert.Single(h.Sms.Accepted);
    }

    [Fact]
    public async Task Holds_texts_during_quiet_hours_until_eight_the_next_morning()
    {
        // 20:30 UTC is 22:30 in Johannesburg.
        await using var h = new Harness(start: new DateTimeOffset(2026, 3, 2, 20, 30, 0, TimeSpan.Zero));
        var run = await h.Client.StartMissedCallRecoveryAsync(Call);
        await h.DrainAsync();
        Assert.Empty(h.Sms.Accepted);

        await h.AdvanceAsync(TimeSpan.FromHours(9)); // 05:30 UTC, 07:30 local: still quiet
        Assert.Empty(h.Sms.Accepted);

        await h.AdvanceAsync(TimeSpan.FromMinutes(30)); // 08:00 local
        Assert.Single(h.Sms.Accepted);

        await h.Client.SignalAsync(run.RunId, "caller-replied", new CallerReply("yes"));
        await h.DrainAsync();
        var outcome = await h.OutputAsync<RecoveryOutcome>(run.RunId);
        Assert.Equal(new DateTimeOffset(2026, 3, 3, 6, 0, 0, TimeSpan.Zero), outcome.FirstTextAt);
    }

    [Fact]
    public async Task Reusing_an_idempotency_key_returns_the_same_run()
    {
        await using var h = new Harness();
        var first = await h.Client.StartMissedCallRecoveryAsync(Call, idempotencyKey: "call-8841");
        var second = await h.Client.StartMissedCallRecoveryAsync(Call, idempotencyKey: "call-8841");

        Assert.True(first.Created);
        Assert.False(second.Created);
        Assert.Equal(first.RunId, second.RunId);

        await h.DrainAsync();
        Assert.Single(h.Sms.Accepted);
    }

    [Fact]
    public async Task Records_the_minutes_each_completed_run_saved()
    {
        await using var h = new Harness();
        for (var i = 0; i < 3; i++)
        {
            await h.Client.StartMissedCallRecoveryAsync(Call with { CallerNumber = $"+2782000000{i}" });
        }

        await h.DrainAsync();
        await h.AdvanceAsync(MissedCallRecovery.ReplyWindow);
        await h.AdvanceAsync(MissedCallRecovery.FollowUpWindow);

        var impact = Assert.Single(await h.Store.GetImpactAsync());
        Assert.Equal("missed-call-recovery", impact.Workflow);
        Assert.Equal(3, impact.Runs);
        Assert.Equal(18, impact.MinutesSaved);
    }
}
