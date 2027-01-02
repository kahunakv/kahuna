using System.Globalization;
using Kommander.Simulation.Plans;

namespace Kahuna.Server.Tests.Simulation.Plans;

/// <summary>
/// The actions of a Kahuna simulation plan. A target is a node name, <c>n0</c> to <c>n{count-1}</c>.
/// </summary>
internal enum KahunaActionKind
{
    /// <summary>Does nothing. The runner steps once.</summary>
    Idle,

    /// <summary>Runs <c>value</c> steps.</summary>
    Steps,

    /// <summary>Writes a new value to register <c>value</c> through the target.</summary>
    Write,

    /// <summary>Reads register <c>value</c> through the target.</summary>
    Read,

    /// <summary>Appends a new value to list <c>value</c> and reads the next list, through the target.</summary>
    Append,

    /// <summary>
    /// Moves money between two accounts through the target. <c>value</c> is <c>from * 16 + to</c>. The secondary node, when
    /// there is one, coordinates the transaction while it leads a data partition. Without it the client picks the
    /// coordinator partition from the seed and the position of the action, so an edit of the plan can change it. A plan
    /// that needs the fault of one coordinator names it. Plans with waiting transfers or waiting locks ignore it.
    /// </summary>
    Transfer,

    /// <summary>Reads every account through the target.</summary>
    BankRead,

    /// <summary>Writes one new value to every snapshot key through the target.</summary>
    SnapshotWrite,

    /// <summary>Reads every snapshot key through the target.</summary>
    SnapshotRead,

    /// <summary>Reads every snapshot key at the commit timestamp of the latest snapshot write, through the target.</summary>
    PinnedRead,

    /// <summary>Asks for the lock as owner <c>value</c> through the target.</summary>
    Acquire,

    /// <summary>Releases the lock as owner <c>value</c> through the target.</summary>
    Release,

    /// <summary>Takes the next value of the sequence through the target.</summary>
    NextValue,

    /// <summary>Reserves <c>value</c> values of the sequence through the target.</summary>
    ReserveRange,

    /// <summary>Crashes the target. <see cref="Restart"/> repairs it.</summary>
    Crash,

    Restart,

    /// <summary>Stops the ticks and the links of the target. <see cref="Resume"/> repairs it.</summary>
    Pause,

    Resume,

    /// <summary>Blocks every link of the target. <see cref="Heal"/> repairs it.</summary>
    Isolate,

    Heal,

    /// <summary>
    /// Blocks one direction, from the target to the secondary node. The Raft messages of the target to the secondary
    /// are lost. An inter-node call of the target to the secondary fails before it runs, and a call of the secondary
    /// to the target runs and loses its reply. <see cref="UnblockLink"/> and <see cref="Heal"/> repair it.
    /// </summary>
    BlockLink,

    UnblockLink,

    /// <summary>Loses the replies of the next <c>value</c> inter-node calls from the target to the secondary node.</summary>
    LoseReplies,

    /// <summary>Runs the next <c>value</c> inter-node calls from the target to the secondary node twice.</summary>
    DuplicateRequests,

    /// <summary>Makes each synced store write of the target wait <c>value</c> simulated milliseconds in its disk queue.</summary>
    SlowDisk,

    FastDisk,

    /// <summary>Fails the next <c>value</c> store writes of the target.</summary>
    FailDiskWrites,

    /// <summary>Fails every store write of the target as a full disk. <see cref="DiskFree"/> repairs it.</summary>
    DiskFull,

    DiskFree,

    /// <summary>
    /// Makes each sync Raft log write of the target wait <c>value</c> simulated milliseconds before it applies. The
    /// write is durable when it returns, so a crash fails only a write that still waits. <see cref="FastWal"/> repairs
    /// it.
    /// </summary>
    SlowWal,

    FastWal,

    /// <summary>
    /// Moves the wall clock of the target by <c>value</c> milliseconds; a negative value moves it back. The HLC, the
    /// TTLs and the lease expiries of the node read that clock. <see cref="UnskewClock"/> repairs it.
    /// </summary>
    SkewClock,

    UnskewClock,

    /// <summary>Asks the leader of partition <c>value</c> to hand its leadership to the target.</summary>
    TransferLeader,

    /// <summary>
    /// Takes a snapshot hold through the target at the commit time of the latest snapshot write.
    /// <see cref="ReleaseSnapshot"/> releases it.
    /// </summary>
    HoldSnapshot,

    ReleaseSnapshot,

    /// <summary>
    /// Crashes the target at the commit decision barrier of the next two-phase transaction that it finalizes: every
    /// prepare is durable and nothing is decided. The step after the transaction reaches the barrier crashes the
    /// node. <see cref="Restart"/> repairs it.
    /// </summary>
    CrashCoordinator,

    /// <summary>
    /// Crashes the target after the claim of the staged intents of the next two-phase transaction that it finalizes:
    /// the written keys carry claimed intents, which ignore their lease, and nothing durable exists. The step after
    /// the transaction reaches the claim crashes the node. <see cref="Restart"/> repairs it.
    /// </summary>
    CrashAfterClaim,

    /// <summary>
    /// Splits the range of the ranged key space at one of the keys that the workloads write: key <c>value</c> modulo
    /// their count, in ordinal order. The leader of the meta partition runs the split. Only a mix with range moves
    /// draws it.
    /// </summary>
    SplitRange,

    /// <summary>
    /// Runs one merge pass on the leader of the meta partition. The pass merges one pair of adjacent ranges of the
    /// ranged key space, whatever their size. Only a mix with range moves draws it.
    /// </summary>
    MergeRanges,

    /// <summary>
    /// Sets the replication factor of one data partition through the leader of the meta partition. <c>value</c> holds
    /// a replica slot and the factor (see <see cref="KahunaPlanVocabulary.TrimValue"/>). The slot picks the partition
    /// when the action runs: the data partitions of the map of that leader, in id order, at the slot modulo their
    /// count. The placement pass then removes replicas down to the factor. <see cref="RestoreReplicas"/> repairs it.
    /// Only a mix with replica moves draws it.
    /// </summary>
    TrimReplicas,

    /// <summary>
    /// Clears the replication factor that <see cref="TrimReplicas"/> set through replica slot <c>value</c>, so the
    /// placement pass adds the replicas back.
    /// </summary>
    RestoreReplicas,

    /// <summary>
    /// Appends a new value to a list and reads the next list, through the target, under range locks: a Shared lock on
    /// each key before its read, then an Exclusive lock on the list before its write, all held to the commit.
    /// <c>value</c> holds the list and a wait between the reads and the write (see
    /// <see cref="KahunaPlanVocabulary.LockedAppendValue"/>). During the wait the transaction holds its Shared locks
    /// and sends nothing.
    /// </summary>
    LockedAppend,

    /// <summary>
    /// Cuts the target from one node when it starts the durable round of the next transaction over several partitions
    /// that it finalizes, and crashes it soon after. A participant that the other node leads then never gets its part
    /// of the round. <c>value</c> holds the node and the steps to the crash (see
    /// <see cref="KahunaPlanVocabulary.RoundCutPeer"/>). <see cref="Restart"/> repairs it. Only a mix with staged commits
    /// draws it.
    /// </summary>
    CrashInsideRound,

    /// <summary>
    /// Fails each inter-node call between the target and the secondary node, in both directions, after the claim of the
    /// staged intents of the next two-phase transaction that the target finalizes. The target goes on, holds the
    /// session, and can still call the third node. <see cref="Heal"/> repairs it. No mix draws it, so the plans of the
    /// seeds stay as they are.
    /// </summary>
    CutAfterClaim,
}

/// <summary>How the plan machinery reads <see cref="KahunaActionKind"/>: which actions open a fault and which repair one.</summary>
internal sealed class KahunaPlanVocabulary : ScenarioVocabulary<KahunaActionKind>
{
    public static KahunaPlanVocabulary Instance { get; } = new();

    /// <summary>The replica slots of <see cref="KahunaActionKind.TrimReplicas"/>: at most this many partitions run with fewer replicas at once.</summary>
    public const int ReplicaSlots = 3;

    /// <summary>The value of a <see cref="KahunaActionKind.TrimReplicas"/> action: the slot times 2, plus the replication factor minus 1.</summary>
    public static long TrimValue(int slot, int replicationFactor) => slot * 2L + (replicationFactor - 1);

    /// <summary>The replica slot of a <see cref="KahunaActionKind.TrimReplicas"/> value.</summary>
    public static int TrimSlot(long value) => (int)(Math.Max(0, value) / 2 % ReplicaSlots);

    /// <summary>The replication factor of a <see cref="KahunaActionKind.TrimReplicas"/> value: 1 or 2.</summary>
    public static int TrimReplicationFactor(long value) => 1 + (int)(Math.Max(0, value) % 2);

    /// <summary>The length of one unit of the wait of a <see cref="KahunaActionKind.LockedAppend"/>, in simulated milliseconds.</summary>
    public const int LockedAppendHoldUnitMilliseconds = 100;

    /// <summary>The most units of wait that a <see cref="KahunaActionKind.LockedAppend"/> value holds.</summary>
    public const int LockedAppendMaxHoldUnits = 15;

    /// <summary>The value of a <see cref="KahunaActionKind.LockedAppend"/> action: the units of wait times 16, plus the list.</summary>
    public static long LockedAppendValue(int list, int holdUnits) => holdUnits * 16L + list;

    /// <summary>The list of a <see cref="KahunaActionKind.LockedAppend"/> value.</summary>
    public static int LockedAppendList(long value) => (int)(Math.Max(0, value) % 16);

    /// <summary>The wait of a <see cref="KahunaActionKind.LockedAppend"/> value, in simulated milliseconds.</summary>
    public static int LockedAppendHoldMilliseconds(long value) =>
        (int)Math.Min(LockedAppendMaxHoldUnits, Math.Max(0, value) / 16) * LockedAppendHoldUnitMilliseconds;

    /// <summary>The largest value of a <see cref="KahunaActionKind.CrashInsideRound"/> action. The smallest is 1.</summary>
    public const int MaxRoundCut = 6;

    /// <summary>The node that a <see cref="KahunaActionKind.CrashInsideRound"/> value cuts from <paramref name="target"/>:
    /// one of the next two nodes, by the lowest bit of the value.</summary>
    public static int RoundCutPeer(int target, long value, int nodeCount) => (target + 1 + (int)(value & 1)) % nodeCount;

    /// <summary>The steps from the cut to the crash of a <see cref="KahunaActionKind.CrashInsideRound"/> value.</summary>
    public static int RoundCutSteps(long value) => (int)(Math.Clamp(value, 1, MaxRoundCut) / 2);

    public static string NodeName(int index) => "n" + index.ToString(CultureInfo.InvariantCulture);

    public static int NodeIndex(string? name)
    {
        if (name is null || name.Length < 2 || name[0] != 'n'
            || !int.TryParse(name.AsSpan(1), NumberStyles.None, CultureInfo.InvariantCulture, out int index))
            throw new FormatException($"'{name}' is not a node name.");

        return index;
    }

    public override string? FaultKeyOf(ScenarioAction<KahunaActionKind> action) => action.Kind switch
    {
        KahunaActionKind.Crash or KahunaActionKind.CrashCoordinator or KahunaActionKind.CrashAfterClaim or KahunaActionKind.CrashInsideRound => "down:" + action.Target,
        KahunaActionKind.Pause => "pause:" + action.Target,
        KahunaActionKind.Isolate or KahunaActionKind.CutAfterClaim => "isolate:" + action.Target,
        KahunaActionKind.BlockLink => $"link:{action.Target}>{action.Secondary}",
        KahunaActionKind.SlowDisk => "slow-disk:" + action.Target,
        KahunaActionKind.DiskFull => "disk-full:" + action.Target,
        KahunaActionKind.SlowWal => "slow-wal:" + action.Target,
        KahunaActionKind.SkewClock => "skew:" + action.Target,
        KahunaActionKind.HoldSnapshot => "hold:" + action.Target,
        KahunaActionKind.TrimReplicas => "replicas:" + TrimSlot(action.Value).ToString(CultureInfo.InvariantCulture),
        _ => null,
    };

    public override string? RepairKeyOf(ScenarioAction<KahunaActionKind> action) => action.Kind switch
    {
        KahunaActionKind.Restart => "down:" + action.Target,
        KahunaActionKind.Resume => "pause:" + action.Target,
        KahunaActionKind.Heal => "isolate:" + action.Target,
        KahunaActionKind.UnblockLink => $"link:{action.Target}>{action.Secondary}",
        KahunaActionKind.FastDisk => "slow-disk:" + action.Target,
        KahunaActionKind.DiskFree => "disk-full:" + action.Target,
        KahunaActionKind.FastWal => "slow-wal:" + action.Target,
        KahunaActionKind.UnskewClock => "skew:" + action.Target,
        KahunaActionKind.ReleaseSnapshot => "hold:" + action.Target,
        KahunaActionKind.RestoreReplicas => "replicas:" + (Math.Max(0, action.Value) % ReplicaSlots).ToString(CultureInfo.InvariantCulture),
        _ => null,
    };

    public override long? MinimumValueOf(ScenarioAction<KahunaActionKind> action) => action.Kind switch
    {
        KahunaActionKind.Steps or KahunaActionKind.LoseReplies or KahunaActionKind.DuplicateRequests or KahunaActionKind.FailDiskWrites => 1,
        KahunaActionKind.SlowDisk or KahunaActionKind.SlowWal or KahunaActionKind.CrashInsideRound => 1,
        _ => null,
    };
}
