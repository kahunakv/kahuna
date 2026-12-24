using System.Text;

using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;

using Kommander.Time;

using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A script statement that the store refuses did not run. The script must stop on it, commit nothing, and answer
/// the refusal. These tests cover the refusals that are not a conflict: a write that meets a commit of another
/// transaction with no decision yet, a snapshot read below the history the store keeps, and an invalid key. A
/// script that continued after one of them lost a write, or read an existing key as absent, and answered success.
/// </summary>
public sealed class TestScriptRefusedStatements
{
    // The scripts have one statement on each line: a line with two keys in backticks is not two keys for the lexer.
    private const string Waited = "waited/a";

    private const string Batched = "other/c";

    private const string Later = "other/b";

    private static readonly HLCTimestamp HolderTransaction = new(0, 1_000, 0);

    private readonly ILoggerFactory loggerFactory;

    public TestScriptRefusedStatements(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
    }

    private async Task<EmbeddedKahunaNode> StartNode(CancellationToken ct, string storage = "memory", string storagePath = "")
    {
        EmbeddedKahunaNode node = new(new EmbeddedKahunaOptions
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            Storage = storage,
            StoragePath = storagePath,
            StorageRevision = storage == "memory" ? "" : "v1",
            WalStorage = "memory",
            InitialPartitions = 4
        }, loggerFactory);

        await node.StartAsync(ct);

        foreach (string key in new[] { Waited, Batched, "doc/a" })
            await node.WaitForLeaderForKeyAsync(key, ct);

        return node;
    }

    private static async Task Seed(EmbeddedKahunaNode node, CancellationToken ct)
    {
        foreach (string key in new[] { Waited, Batched, Later })
        {
            (KeyValueResponseType type, _, _) = await BaseCluster.RetryOnMustRetryAsync(
                () => node.Kahuna.LocateAndTrySetKeyValue(HLCTimestamp.Zero, key, "seed"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
                static r => r.Type);

            Assert.Equal(KeyValueResponseType.Set, type);
        }
    }

    private static async Task<string?> Read(EmbeddedKahunaNode node, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await BaseCluster.RetryOnMustRetryAsync(
            async () => await node.Kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct),
            static r => r.Item1);

        return type == KeyValueResponseType.Get ? Encoding.UTF8.GetString(entry?.Value ?? []) : null;
    }

    /// <summary>
    /// Runs the script. A fresh node can answer a MustRetry for a reason that is not under test, such as a leader
    /// that is not ready. Such an answer had no effect, so the script runs again; an answer whose reason contains
    /// <paramref name="expectedReason"/> is returned as it is.
    /// </summary>
    private static async Task<KeyValueTransactionResult> Run(
        EmbeddedKahunaNode node, string script, CancellationToken ct, string? expectedReason = null, List<KeyValueParameter>? parameters = null)
    {
        long deadline = Environment.TickCount64 + (long)(10_000 * BaseCluster.TimingScale);

        while (true)
        {
            KeyValueTransactionResult result = await node.Kahuna.TryExecuteTransactionScript(Encoding.UTF8.GetBytes(script), null, parameters);

            bool expected = expectedReason is not null && result.Reason is not null && result.Reason.Contains(expectedReason, StringComparison.Ordinal);

            if (result.Type != KeyValueResponseType.MustRetry || expected || Environment.TickCount64 >= deadline)
                return result;

            await Task.Delay(50, ct);
        }
    }

    /// <summary>
    /// The refused script must keep nothing on the keys it staged. One write with no retry shows it: a kept intent
    /// answers MustRetry.
    /// </summary>
    private static async Task AssertReleased(EmbeddedKahunaNode node, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, "after"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);

        Assert.True(type == KeyValueResponseType.Set, $"a write to {key} after the refused script answered {type}");
    }

    private static void AssertAnswer(KeyValueResponseType expected, KeyValueTransactionResult result) =>
        Assert.True(result.Type == expected, $"expected {expected}, the script answered {result.Type} ({result.Reason})");

    /// <summary>Puts a prepared write of another transaction on the key, with no decision.</summary>
    private static PreparedIntentStore PrepareForeignWrite(EmbeddedKahunaNode node)
    {
        PreparedIntentStore store = ((KahunaManager)node.Kahuna).DurablePreparedIntentStore;

        store.Apply(new PrepareIntentCommand(new PreparedIntent(
            TransactionId: HolderTransaction, Epoch: 1, Key: Waited, ManifestHash: 0, RecordAnchorKey: Waited,
            CommitTimestamp: new HLCTimestamp(0, 1_500, 0),
            State: KeyValueState.Set, Value: "holder"u8.ToArray(), Bucket: null, Revision: 2,
            Expires: HLCTimestamp.Zero, NoRevision: false, BaseRevision: 1, BaseState: KeyValueState.Set,
            // Far-future recovery deadline so the periodic sweep never resolves it mid-test.
            RecoveryDeadline: new HLCTimestamp(0, long.MaxValue, 0), Resolution: PreparedIntentResolution.Pending)));

        return store;
    }

    // ── a commit of another transaction with no decision ─────────────────────

    /// <summary>
    /// The write under test is first in an optimistic script, which takes no lock before it runs. The LET ends the
    /// batch, so the last SET is a statement of its own. The script must not commit that SET. When the other
    /// transaction has ended, the same script commits all of its writes.
    /// </summary>
    [Theory]
    [InlineData($"SET `{Waited}` 'new'")]
    [InlineData($"DELETE `{Waited}`")]
    [InlineData($"EXTEND `{Waited}` 600000")]
    [InlineData($"SET `{Waited}` 'new'\nSET `{Batched}` 'new'")]
    [InlineData($"SET `{Batched}` 'new'\nSET `{Waited}` 'new'")]
    [InlineData($"DELETE `{Waited}`\nDELETE `{Batched}`")]
    [InlineData($"DELETE `{Batched}`\nDELETE `{Waited}`")]
    public async Task WriteOverAnUndecidedCommit_StopsTheScript_AndIsRetryable(string writes)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        await Seed(node, ct);

        PreparedIntentStore store = PrepareForeignWrite(node);
        string script = $"BEGIN (locking=optimistic)\n{writes}\nLET x = 1\nSET `{Later}` 'new'\nCOMMIT\nEND";

        KeyValueTransactionResult refused = await Run(node, script, ct, expectedReason: nameof(KeyValueResponseType.WaitingForReplication));

        AssertAnswer(KeyValueResponseType.MustRetry, refused);
        Assert.Contains(Waited, refused.Reason);
        Assert.Contains(nameof(KeyValueResponseType.WaitingForReplication), refused.Reason);
        Assert.Equal("seed", await Read(node, Later, ct));
        Assert.Equal("seed", await Read(node, Batched, ct));
        await AssertReleased(node, Batched, ct);
        await AssertReleased(node, Later, ct);

        store.Apply(new ResolveIntentCommand(HolderTransaction, 1, Waited, Commit: false));
        store.Apply(new RemoveIntentCommand(HolderTransaction, 1, Waited));

        KeyValueTransactionResult committed = await Run(node, script, ct);

        Assert.True(committed.Type == KeyValueResponseType.Set, $"the second run answered {committed.Type} ({committed.Reason})");
        Assert.Equal("new", await Read(node, Later, ct));

        if (writes.StartsWith("DELETE", StringComparison.Ordinal))
            Assert.Null(await Read(node, Waited, ct));
        else
            Assert.Equal(writes.StartsWith("EXTEND", StringComparison.Ordinal) ? "seed" : "new", await Read(node, Waited, ct));
    }

    /// <summary>
    /// A script that is one statement runs without a transaction. The clients return every type below
    /// <see cref="KeyValueResponseType.Errored"/> as a success, so this answer must be the retryable one as well.
    /// </summary>
    [Theory]
    [InlineData($"SET `{Waited}` 'new'")]
    [InlineData($"DELETE `{Waited}`")]
    [InlineData($"EXTEND `{Waited}` 600000")]
    public async Task StandaloneWriteOverAnUndecidedCommit_AnswersMustRetry(string script)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        await Seed(node, ct);
        PrepareForeignWrite(node);

        KeyValueTransactionResult refused = await Run(node, script, ct, expectedReason: nameof(KeyValueResponseType.WaitingForReplication));

        AssertAnswer(KeyValueResponseType.MustRetry, refused);
        Assert.Contains(Waited, refused.Reason);
    }

    // ── a snapshot read below the history the store keeps ────────────────────

    /// <summary>
    /// The key existed at the timestamp, but the revision of that time is gone. A script that took the refusal for
    /// an absent key returned 'absent'.
    /// </summary>
    [Theory]
    [InlineData("LET v = GET `doc/a` AS OF {0} IF NOT FOUND THEN RETURN 'absent' END RETURN 'present'")]
    [InlineData("LET v = EXISTS `doc/a` AS OF {0} IF NOT FOUND THEN RETURN 'absent' END RETURN 'present'")]
    [InlineData("LET v = GET BY BUCKET `doc` AS OF {0} IF NOT FOUND THEN RETURN 'absent' END RETURN 'present'")]
    [InlineData("GET `doc/a` AS OF {0}")]
    [InlineData("EXISTS `doc/a` AS OF {0}")]
    [InlineData("GET BY BUCKET `doc` AS OF {0}")]
    public async Task ReadBelowThePrunedHistory_IsReported_NotReadAsAbsent(string script)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string path = Path.Combine(Path.GetTempPath(), "kahuna-script-refused-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(path);

        try
        {
            SeedPrunedHistory(path);

            await using EmbeddedKahunaNode node = await StartNode(ct, "sqlite", path);

            KeyValueTransactionResult refused = await Run(node, string.Format(script, MinutesAgo(150)), ct);

            AssertAnswer(KeyValueResponseType.SnapshotTooOld, refused);
            Assert.Contains("doc", refused.Reason);

            // Inside the retention window the same script finds the key.
            KeyValueTransactionResult answered = await Run(node, string.Format(script, MinutesAgo(30)), ct);

            Assert.True(answered.Type is KeyValueResponseType.Get or KeyValueResponseType.Exists, $"answered {answered.Type} ({answered.Reason})");
            Assert.NotEqual("absent", Encoding.UTF8.GetString(answered.Value ?? []));
        }
        finally
        {
            try { Directory.Delete(path, recursive: true); } catch { /* best effort */ }
        }
    }

    private static long MinutesAgo(double minutes) =>
        DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - (long)TimeSpan.FromMinutes(minutes).TotalMilliseconds;

    /// <summary>Writes "doc/a" three hours ago, two hours ago and ten minutes ago, and prunes what a read of the last hour does not need.</summary>
    private static void SeedPrunedHistory(string path)
    {
        using SqlitePersistenceBackend backend = new(NodeClock.System, path, "v1");

        foreach ((long revision, double minutes) in new[] { (0L, 180d), (1L, 120d), (2L, 10d) })
            Assert.True(backend.StoreKeyValues([
                new("doc/a", [(byte)('0' + revision)], revision, 0, 0, 0, 0, 0, 0, 0, MinutesAgo(minutes), 0, (int)KeyValueState.Set)
            ]));

        Assert.True(backend.PruneKeyValueRevisions(null, 0, TimeSpan.FromHours(1), 10_000, HLCTimestamp.Zero, out RevisionPruneResult pruned));
        Assert.Equal(1, pruned.RevisionsDeleted);
    }

    // ── an invalid key ───────────────────────────────────────────────────────

    /// <summary>
    /// The key comes from a parameter that is empty, so the store refuses the statement as invalid input. A new run
    /// gives the same answer, so the script reports the type as it is.
    /// </summary>
    [Theory]
    [InlineData("SET @key 'new'")]
    [InlineData($"SET @key 'new'\nSET `{Batched}` 'new'")]
    [InlineData($"SET `{Batched}` 'new'\nSET @key 'new'")]
    [InlineData("DELETE @key")]
    [InlineData($"DELETE @key\nDELETE `{Batched}`")]
    [InlineData("EXTEND @key 600000")]
    [InlineData($"SET `{Batched}` 'new'\nLET y = 1\nSET @key 'new'")]
    [InlineData($"DELETE `{Batched}`\nDELETE `{Batched}`\nDELETE @key")]
    [InlineData($"SET `{Batched}` 'new'\nLET v = GET @key")]
    [InlineData("LET v = GET @key")]
    [InlineData("LET v = EXISTS @key")]
    public async Task StatementWithAnEmptyKey_StopsTheScript(string statements)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        await Seed(node, ct);

        KeyValueTransactionResult refused = await Run(
            node,
            $"BEGIN (locking=optimistic)\n{statements}\nLET x = 1\nSET `{Later}` 'new'\nCOMMIT\nEND",
            ct,
            parameters: [new() { Key = "@key", Value = "" }]);

        AssertAnswer(KeyValueResponseType.InvalidInput, refused);
        Assert.Equal("seed", await Read(node, Later, ct));
        Assert.Equal("seed", await Read(node, Batched, ct));
        await AssertReleased(node, Batched, ct);
        await AssertReleased(node, Later, ct);
    }

    // ── a stopped loop ───────────────────────────────────────────────────────

    /// <summary>
    /// The body of the loop starts with two SETs, which run as one batch. The script ends in the first iteration, so
    /// the batch of the second iteration must not run.
    /// </summary>
    [Theory]
    [InlineData($"FOR i IN 1..3 DO\nSET `{Batched}` i\nSET `{Later}` i\nIF i == 1 THEN RETURN i END END")]
    [InlineData($"BEGIN FOR i IN 1..3 DO\nSET `{Batched}` i\nSET `{Later}` i\nIF i == 1 THEN COMMIT END END END")]
    public async Task LoopThatEndsTheScript_DoesNotRunTheBatchOfTheNextIteration(string script)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EmbeddedKahunaNode node = await StartNode(ct);
        await Seed(node, ct);

        KeyValueTransactionResult result = await Run(node, script, ct);

        Assert.True(result.Type is KeyValueResponseType.Get or KeyValueResponseType.Set, $"answered {result.Type} ({result.Reason})");
        Assert.Equal("1 1", $"{await Read(node, Batched, ct)} {await Read(node, Later, ct)}");
    }
}
