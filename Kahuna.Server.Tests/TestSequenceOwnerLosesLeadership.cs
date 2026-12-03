using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Sequencer;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Sequences;
using Kommander;
using Kommander.Data;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// The leadership of a sequence record's partition moves after the owning node confirmed that it leads the
/// partition and before the node reads or writes the record. The node that lost the partition no longer owns the
/// sequence, so it answers <see cref="SequenceResponseType.MustRetry"/> and writes nothing. The caller then finds
/// the new leader, whose own actor serves the request.
///
/// <para>The record lives under the reserved key prefix, which the public key-value entry points refuse. A read or
/// write of the record that a node sent to another node would arrive at that public entry point and be refused
/// with <see cref="KeyValueResponseType.InvalidInput"/>, so the system accessors serve on the local node only.</para>
/// </summary>
public sealed class TestSequenceOwnerLosesLeadership : BaseCluster
{
    private const int DataPartitions = 2;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestSequenceOwnerLosesLeadership(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    public enum Operation
    {
        Reserve,
        Create,
        Update,
        Delete,
        Get
    }

    /// <summary>
    /// Each sequence operation that reaches the owner's actor (or, for a get, the owner's read of the record) has
    /// the leadership of the record's partition moved to another node inside the window between the ownership check
    /// and the storage call. The operation answers <see cref="SequenceResponseType.MustRetry"/>. A retry of the same
    /// call then succeeds as a first attempt would, which shows that the refused attempt changed nothing: a create
    /// is not answered <see cref="SequenceResponseType.AlreadyExists"/> and a delete is not answered
    /// <see cref="SequenceResponseType.NotFound"/>.
    /// </summary>
    [Theory]
    [InlineData(Operation.Reserve)]
    [InlineData(Operation.Create)]
    [InlineData(Operation.Update)]
    [InlineData(Operation.Delete)]
    [InlineData(Operation.Get)]
    public async Task LeadershipMovesAfterTheOwnerCheck_TheOperationAnswersMustRetry(Operation operation)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft raft1, IRaft raft2, IRaft raft3, IKahuna kahuna1, IKahuna kahuna2, IKahuna kahuna3, _) =
            await AssembleThreNodeClusterWithTransport("memory", DataPartitions, raftLogger, kahunaLogger, c =>
            {
                // A successful update holds its answer for one lease, so the default of five seconds would be
                // this test's run time.
                c.SequencerBlockLease = TimeSpan.FromMilliseconds(500);
            });

        IRaft[] rafts = [raft1, raft2, raft3];
        KahunaManager[] nodes = [(KahunaManager)kahuna1, (KahunaManager)kahuna2, (KahunaManager)kahuna3];

        try
        {
            string name = "moved/" + Guid.NewGuid().ToString("N");

            // Every operation except a create works on a record that exists.
            if (operation != Operation.Create)
                Assert.Equal(SequenceResponseType.Success, await RunWithRetry(Operation.Create, kahuna1, name, ct));

            int partitionId = new DataPartitionRouter(raft1).Locate(SequenceActor.GetStorageKey(name));
            int owner = await LeaderIndexOf(partitionId, rafts, ct);
            int successor = (owner + 1) % rafts.Length;

            bool moved = false;

            nodes[owner].Sequencer.TestAfterOwnerCheckHook = async hookCt =>
            {
                nodes[owner].Sequencer.TestAfterOwnerCheckHook = null;
                await MoveLeadership(rafts, partitionId, owner, successor, hookCt);
                moved = true;
            };

            SequenceResponseType response = await Run(operation, nodes[owner], name, ct);

            Assert.True(moved, "the leadership did not move inside the operation");
            Assert.Equal(SequenceResponseType.MustRetry, response);

            Assert.Equal(SequenceResponseType.Success, await RunWithRetry(operation, nodes[owner], name, ct));
        }
        finally
        {
            foreach (KahunaManager node in nodes)
                node.Sequencer.TestAfterOwnerCheckHook = null;

            await LeaveCluster(raft1, raft2, raft3);
        }
    }

    /// <summary>
    /// The system accessors called on a node that does not lead the record's partition answer
    /// <see cref="KeyValueResponseType.MustRetry"/>. They do not send the call to the leader, and the record on the
    /// leader is not changed.
    /// </summary>
    [Fact]
    public async Task SystemAccessorsOnANodeThatDoesNotLeadThePartition_AnswerMustRetry()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft raft1, IRaft raft2, IRaft raft3, IKahuna kahuna1, IKahuna kahuna2, IKahuna kahuna3, _) =
            await AssembleThreNodeClusterWithTransport("memory", DataPartitions, raftLogger, kahunaLogger);

        IRaft[] rafts = [raft1, raft2, raft3];
        KahunaManager[] nodes = [(KahunaManager)kahuna1, (KahunaManager)kahuna2, (KahunaManager)kahuna3];

        try
        {
            string name = "follower/" + Guid.NewGuid().ToString("N");
            string storageKey = SequenceActor.GetStorageKey(name);

            Assert.Equal(SequenceResponseType.Success, await RunWithRetry(Operation.Create, kahuna1, name, ct));

            int partitionId = new DataPartitionRouter(raft1).Locate(storageKey);
            int leader = await LeaderIndexOf(partitionId, rafts, ct);
            KeyValuesManager leaderKeyValues = nodes[leader].KeyValues;
            KeyValuesManager followerKeyValues = nodes[(leader + 1) % rafts.Length].KeyValues;

            (KeyValueResponseType leaderRead, ReadOnlyKeyValueEntry? before) = await leaderKeyValues.SystemGetKeyValue(storageKey, ct);
            Assert.Equal(KeyValueResponseType.Get, leaderRead);
            Assert.NotNull(before);

            (KeyValueResponseType followerRead, ReadOnlyKeyValueEntry? followerEntry) = await followerKeyValues.SystemGetKeyValue(storageKey, ct);
            Assert.Equal(KeyValueResponseType.MustRetry, followerRead);
            Assert.Null(followerEntry);

            (KeyValueResponseType followerWrite, _, _) = await followerKeyValues.SystemSetKeyValue(
                storageKey, before.Value, before.Revision, KeyValueFlags.SetIfEqualToRevision, ct);
            Assert.Equal(KeyValueResponseType.MustRetry, followerWrite);

            (KeyValueResponseType followerDelete, _, _) = await followerKeyValues.SystemDeleteKeyValue(storageKey, ct);
            Assert.Equal(KeyValueResponseType.MustRetry, followerDelete);

            (KeyValueResponseType leaderReadAfter, ReadOnlyKeyValueEntry? after) = await leaderKeyValues.SystemGetKeyValue(storageKey, ct);
            Assert.Equal(KeyValueResponseType.Get, leaderReadAfter);
            Assert.NotNull(after);
            Assert.Equal(before.Revision, after.Revision);
        }
        finally
        {
            await LeaveCluster(raft1, raft2, raft3);
        }
    }

    /// <summary>
    /// A refusal of the record's storage call is not about the caller's parameters, so it does not reach the caller
    /// as the sequence's <see cref="SequenceResponseType.InvalidInput"/>, which a caller cannot retry.
    /// </summary>
    [Fact]
    public void AKeyValueInvalidInputOnTheRecord_IsAnErrorOfTheSequence()
    {
        Assert.Equal(SequenceResponseType.Error, SequenceActor.Map(KeyValueResponseType.InvalidInput));
        Assert.Equal(SequenceResponseType.MustRetry, SequenceActor.Map(KeyValueResponseType.MustRetry));
    }

    private static async Task<SequenceResponseType> Run(Operation operation, IKahuna kahuna, string name, CancellationToken ct)
    {
        switch (operation)
        {
            case Operation.Reserve:
                return (await kahuna.LocateAndReserveSequenceRange(name, 1, null, SequenceDurability.Persistent, ct)).Item1;

            case Operation.Create:
                return (await kahuna.LocateAndCreateSequence(name, 0, 1, null, null, SequenceDurability.Persistent, ct)).Item1;

            case Operation.Update:
                return (await kahuna.LocateAndUpdateSequence(name, new SequenceUpdate(CurrentValue: 1_000), SequenceDurability.Persistent, ct)).Item1;

            case Operation.Delete:
                return await kahuna.LocateAndDeleteSequence(name, SequenceDurability.Persistent, ct);

            case Operation.Get:
                return (await kahuna.LocateAndGetSequence(name, SequenceDurability.Persistent, ct)).Item1;

            default:
                throw new ArgumentOutOfRangeException(nameof(operation));
        }
    }

    /// <summary>
    /// Runs the operation until it stops answering <see cref="SequenceResponseType.MustRetry"/>, as a client does
    /// while the partition's new leader settles.
    /// </summary>
    private static async Task<SequenceResponseType> RunWithRetry(Operation operation, IKahuna kahuna, string name, CancellationToken ct)
    {
        SequenceResponseType response = SequenceResponseType.MustRetry;

        for (int attempt = 0; attempt < 60; attempt++)
        {
            response = await Run(operation, kahuna, name, ct);

            if (response != SequenceResponseType.MustRetry)
                return response;

            await Task.Delay(Math.Min(10 * (attempt + 1), 100), ct);
        }

        return response;
    }

    private static string EndpointOf(int index) => $"localhost:{8001 + index}";

    private static async Task<int> LeaderIndexOf(int partition, IRaft[] rafts, CancellationToken ct)
    {
        int index = -1;

        await WaitUntilAsync(async () =>
        {
            for (int i = 0; i < rafts.Length; i++)
            {
                if (!await rafts[i].AmILeaderIfHosted(partition, ct))
                    continue;

                index = i;
                return true;
            }

            return false;
        }, timeoutMs: 30_000);

        return index;
    }

    /// <summary>
    /// Moves the partition's leadership from <paramref name="from"/> to <paramref name="to"/> and waits until both
    /// nodes see the change.
    /// </summary>
    private static async Task MoveLeadership(IRaft[] rafts, int partition, int from, int to, CancellationToken ct)
    {
        RaftOperationStatus status = await rafts[from].TransferLeadershipAsync(partition, EndpointOf(to), ct);
        Assert.Equal(RaftOperationStatus.Success, status);

        await WaitUntilAsync(async () =>
            await rafts[to].AmILeaderIfHosted(partition, ct) && !await rafts[from].AmILeaderIfHosted(partition, ct),
            timeoutMs: 30_000);
    }
}
