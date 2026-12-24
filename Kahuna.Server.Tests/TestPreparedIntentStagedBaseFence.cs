using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Store-level coverage of the prepare-apply staged-base fence: the advisory verdict the intent store attaches
/// to a freshly installed prepare when the key's last transactionally committed head no longer matches the base
/// the write was validated against, or already holds the revision the write staged. The fence never changes the
/// replicated transition — the intent installs either way — so the tests assert both the flag and the installed
/// intent.
/// </summary>
public sealed class TestPreparedIntentStagedBaseFence
{
    private static PreparedIntent MakeIntent(
        string key,
        long txPhysical,
        long revision,
        long baseRevision,
        KeyValueState baseState,
        KeyValueState state = KeyValueState.Set) => new(
        TransactionId: new HLCTimestamp(0, txPhysical, 0), Epoch: 1, Key: key,
        ManifestHash: 0, RecordAnchorKey: key,
        CommitTimestamp: new HLCTimestamp(0, txPhysical + 1, 0),
        State: state, Value: state == KeyValueState.Set ? [1, 2, 3] : null, Bucket: null,
        Revision: revision, Expires: HLCTimestamp.Zero, NoRevision: false,
        BaseRevision: baseRevision, BaseState: baseState,
        RecoveryDeadline: HLCTimestamp.Zero, Resolution: PreparedIntentResolution.Pending);

    /// <summary>Runs one competitor's commit lifecycle through the store so its head is remembered.</summary>
    private static void CommitThroughStore(PreparedIntentStore store, PreparedIntent intent)
    {
        Assert.Equal(TransactionApplyOutcome.Applied, store.Apply(new PrepareIntentCommand(intent)).Outcome);
        Assert.Equal(TransactionApplyOutcome.Applied,
            store.Apply(new ResolveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key, Commit: true)).Outcome);
        Assert.Equal(TransactionApplyOutcome.Applied,
            store.Apply(new RemoveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key)).Outcome);
    }

    [Fact]
    public void FreshValidatedPrepare_NoHeadRemembered_IsAcknowledged()
    {
        PreparedIntentStore store = new();

        PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/fresh", txPhysical: 1_000, revision: 6, baseRevision: 5, KeyValueState.Set)));

        Assert.Equal(TransactionApplyOutcome.Applied, result.Outcome);
        Assert.False(result.StaleBase);
        Assert.NotNull(store.Get("k/fresh"));
    }

    [Fact]
    public void PrepareAgainstOvertakenBase_IsFlaggedStale_ButStillInstalls()
    {
        PreparedIntentStore store = new();

        // A competitor read base 5, committed revision 6, and fully settled — the exact state the lost-update
        // window leaves behind: no live intent, only the committed head.
        CommitThroughStore(store, MakeIntent("k/hot", txPhysical: 1_000, revision: 6, baseRevision: 5, KeyValueState.Set));

        PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/hot", txPhysical: 1_100, revision: 6, baseRevision: 5, KeyValueState.Set)));

        Assert.Equal(TransactionApplyOutcome.Applied, result.Outcome);
        Assert.True(result.StaleBase, "a base the head moved past must refuse the acknowledgement");
        Assert.NotNull(store.Get("k/hot"));
    }

    [Fact]
    public void PrepareAtTheRememberedHead_IsAcknowledged()
    {
        PreparedIntentStore store = new();

        CommitThroughStore(store, MakeIntent("k/at-head", txPhysical: 1_000, revision: 6, baseRevision: 5, KeyValueState.Set));

        // This transaction read the committed value the head describes — revision 6 — so its base is current.
        PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/at-head", txPhysical: 1_100, revision: 7, baseRevision: 6, KeyValueState.Set)));

        Assert.Equal(TransactionApplyOutcome.Applied, result.Outcome);
        Assert.False(result.StaleBase);
    }

    [Fact]
    public void ValidatedAbsentBase_FlaggedOnlyWhileTheHeadIsAValue()
    {
        PreparedIntentStore store = new();

        // A committed transactional insert makes the key exist; a later validated-absent insert is stale.
        CommitThroughStore(store, MakeIntent("k/appeared", txPhysical: 1_000, revision: 0,
            baseRevision: PreparedIntent.UnknownBaseRevision, KeyValueState.Undefined));

        PreparedIntentApplyResult conflicting = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/appeared", txPhysical: 1_100, revision: 0, baseRevision: -1, KeyValueState.Undefined)));

        Assert.True(conflicting.StaleBase, "a validated-absent base must conflict once the key exists");

        // A committed transactional DELETE keeps the key absent, so a validated-absent insert stays clean. The
        // tombstone is a revision of its own, so the insert over it stages the next one. (A fresh transaction
        // identity: the one above already settled on this partition, and a settled identity's prepare is a
        // rejected replay rather than a new transaction.)
        CommitThroughStore(store, MakeIntent("k/deleted", txPhysical: 2_000, revision: 4,
            baseRevision: 3, KeyValueState.Set, state: KeyValueState.Deleted));

        PreparedIntentApplyResult clean = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/deleted", txPhysical: 2_100, revision: 5, baseRevision: -1, KeyValueState.Undefined)));

        Assert.Equal(TransactionApplyOutcome.Applied, clean.Outcome);
        Assert.False(clean.StaleBase);
    }

    [Fact]
    public void BlindWrite_NeverFlagged_EvenWhenTheHeadMoved()
    {
        PreparedIntentStore store = new();

        CommitThroughStore(store, MakeIntent("k/blind", txPhysical: 1_000, revision: 6, baseRevision: 5, KeyValueState.Set));

        // No validated base (a write with no prior read): last-writer-wins by design, the fence must not judge it.
        PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/blind", txPhysical: 1_100, revision: 7,
                baseRevision: PreparedIntent.UnknownBaseRevision, KeyValueState.Undefined)));

        Assert.Equal(TransactionApplyOutcome.Applied, result.Outcome);
        Assert.False(result.StaleBase);
    }

    [Fact]
    public void TransactionOlderThanTheRetentionHorizon_IsRefused()
    {
        PreparedIntentStore store = new();
        store.ConfigureStagedBaseFence(retentionMs: 1_000);

        // Advance the head watermark far past the horizon via an unrelated key's commit.
        CommitThroughStore(store, MakeIntent("k/other", txPhysical: 100_000, revision: 1, baseRevision: 0, KeyValueState.Set));

        // This transaction began long before the horizon: any head its base depended on may already be pruned,
        // so absence of evidence must refuse the acknowledgement rather than admit a possibly-stale base.
        PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/ancient", txPhysical: 10, revision: 3, baseRevision: 2, KeyValueState.Set)));

        Assert.Equal(TransactionApplyOutcome.Applied, result.Outcome);
        Assert.True(result.StaleBase, "a transaction older than the retention horizon cannot have its base verified");
    }

    [Fact]
    public void HeadBehindTheValidatedBase_IsAcknowledged()
    {
        PreparedIntentStore store = new();

        CommitThroughStore(store, MakeIntent("k/lagging", txPhysical: 1_000, revision: 6, baseRevision: 5, KeyValueState.Set));

        // Non-transactional writes advanced the key past the remembered head; the transaction read revision 9.
        // The memory can attest nothing newer than 6, so a base ahead of the head must stay acknowledged.
        PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/lagging", txPhysical: 1_100, revision: 10, baseRevision: 9, KeyValueState.Set)));

        Assert.Equal(TransactionApplyOutcome.Applied, result.Outcome);
        Assert.False(result.StaleBase);
    }

    [Fact]
    public void SameIdentityReprepare_StaysIdempotent_EvenAfterTheHeadMoved()
    {
        PreparedIntentStore store = new();

        PreparedIntent original = MakeIntent("k/replay", txPhysical: 1_000, revision: 6, baseRevision: 5, KeyValueState.Set);
        Assert.Equal(TransactionApplyOutcome.Applied, store.Apply(new PrepareIntentCommand(original)).Outcome);

        // A replay of the exact same prepare while the intent is live must remain a clean no-op: the
        // transaction already owns the key, so the fence has nothing to judge.
        PreparedIntentApplyResult replay = store.Apply(new PrepareIntentCommand(original));

        Assert.Equal(TransactionApplyOutcome.IdempotentNoop, replay.Outcome);
        Assert.False(replay.StaleBase);
    }

    [Fact]
    public void BlindWrite_AtAnAlreadyCommittedRevision_IsFlaggedStale_ButStillInstalls()
    {
        PreparedIntentStore store = new();

        // The winner committed revision 6 on the new leader after the loser's exclusion was lost with the old one.
        CommitThroughStore(store, MakeIntent("k/collide", txPhysical: 1_000, revision: 6, baseRevision: 5, KeyValueState.Set));

        // The loser staged the same revision 6 blind on the deposed leader. It has no base to judge, but its
        // revision is already committed: acknowledging it would put a second record at revision 6.
        PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/collide", txPhysical: 900, revision: 6,
                baseRevision: PreparedIntent.UnknownBaseRevision, KeyValueState.Undefined)));

        Assert.Equal(TransactionApplyOutcome.Applied, result.Outcome);
        Assert.True(result.StaleBase, "a staged revision the key already committed must refuse the acknowledgement");
        Assert.NotNull(store.Get("k/collide"));
    }

    [Fact]
    public void BlindWrite_BelowTheCommittedHead_IsFlaggedStale()
    {
        PreparedIntentStore store = new();

        CommitThroughStore(store, MakeIntent("k/behind", txPhysical: 1_000, revision: 8, baseRevision: 7, KeyValueState.Set));

        PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/behind", txPhysical: 1_100, revision: 6,
                baseRevision: PreparedIntent.UnknownBaseRevision, KeyValueState.Undefined)));

        Assert.True(result.StaleBase);
    }

    [Fact]
    public void ValidatedWrite_WithACurrentBase_ButACommittedRevision_IsFlaggedStale()
    {
        PreparedIntentStore store = new();

        CommitThroughStore(store, MakeIntent("k/both", txPhysical: 1_000, revision: 6, baseRevision: 5, KeyValueState.Set));

        // The base rule admits a base at the head; the staged revision must still be new.
        PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/both", txPhysical: 1_100, revision: 6, baseRevision: 6, KeyValueState.Set)));

        Assert.True(result.StaleBase);
    }

    [Fact]
    public void Write_AtTheRevisionOfACommittedDelete_IsFlaggedStale()
    {
        PreparedIntentStore store = new();

        CommitThroughStore(store, MakeIntent("k/tombstone", txPhysical: 1_000, revision: 4,
            baseRevision: 3, KeyValueState.Set, state: KeyValueState.Deleted));

        PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/tombstone", txPhysical: 1_100, revision: 4,
                baseRevision: PreparedIntent.UnknownBaseRevision, KeyValueState.Undefined)));

        Assert.True(result.StaleBase, "a set at the tombstone's revision would resurrect the key over a committed delete");
    }

    [Fact]
    public void BlindRevisionFreeWrite_IsNeverJudged()
    {
        PreparedIntentStore store = new();

        CommitThroughStore(store, MakeIntent("k/norev", txPhysical: 1_000, revision: 6, baseRevision: 5, KeyValueState.Set));

        // A revision-free write allocates no revision, so there is nothing for the revision rule to judge.
        PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(
            MakeIntent("k/norev", txPhysical: 1_100, revision: 6,
                baseRevision: PreparedIntent.UnknownBaseRevision, KeyValueState.Undefined) with { NoRevision = true }));

        Assert.Equal(TransactionApplyOutcome.Applied, result.Outcome);
        Assert.False(result.StaleBase);
    }

    private static PreparedIntent MakeExtend(string key, long txPhysical, long revision) =>
        MakeIntent(key, txPhysical, revision, PreparedIntent.UnknownBaseRevision, KeyValueState.Undefined) with
        {
            Expires = new HLCTimestamp(0, txPhysical + 60_000, 0),
            KeepsRevision = true
        };

    [Fact]
    public void Extend_OfTheCommittedValue_IsAcknowledged_AndSoIsTheNextOne()
    {
        PreparedIntentStore store = new();
        CommitThroughStore(store, MakeIntent("k/extend", txPhysical: 1_000, revision: 6, baseRevision: 5, KeyValueState.Set));

        PreparedIntent first = MakeExtend("k/extend", txPhysical: 1_100, revision: 6);
        Assert.False(store.CollidesWithCommittedHead(first, out _));
        PreparedIntentApplyResult result = store.Apply(new PrepareIntentCommand(first));
        Assert.Equal(TransactionApplyOutcome.Applied, result.Outcome);
        Assert.False(result.StaleBase);

        store.Apply(new ResolveIntentCommand(first.TransactionId, first.Epoch, first.Key, Commit: true));
        store.Apply(new RemoveIntentCommand(first.TransactionId, first.Epoch, first.Key));

        // The commit of an extend leaves the head at its revision, so the next extend and the next set are judged
        // against the same head.
        Assert.False(store.Apply(new PrepareIntentCommand(MakeExtend("k/extend", txPhysical: 1_200, revision: 6))).StaleBase);
        Assert.True(store.CollidesWithCommittedHead(
            MakeIntent("k/extend", txPhysical: 1_300, revision: 6, PreparedIntent.UnknownBaseRevision, KeyValueState.Undefined), out _));
        Assert.False(store.CollidesWithCommittedHead(
            MakeIntent("k/extend", txPhysical: 1_300, revision: 7, PreparedIntent.UnknownBaseRevision, KeyValueState.Undefined), out _));
    }

    [Theory]
    [InlineData(7, KeyValueState.Set)]
    [InlineData(7, KeyValueState.Deleted)]
    [InlineData(6, KeyValueState.Deleted)]
    public void Extend_OfAReplacedValue_IsFlaggedStale(long headRevision, KeyValueState headState)
    {
        PreparedIntentStore store = new();
        CommitThroughStore(store, MakeIntent("k/replaced", txPhysical: 1_000, headRevision, headRevision - 1, KeyValueState.Set, headState));

        // The extend carries the value of revision 6: its commit would bring that value back.
        PreparedIntent extend = MakeExtend("k/replaced", txPhysical: 1_100, revision: 6);
        Assert.True(store.CollidesWithCommittedHead(extend, out string? reason));
        Assert.Contains("k/replaced", reason);
        Assert.True(store.Apply(new PrepareIntentCommand(extend)).StaleBase);
    }
}
