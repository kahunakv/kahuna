using Kommander.Simulation.Plans;
using Kommander.Simulation.Random;

namespace Kahuna.Server.Tests.Simulation.Plans;

/// <summary>What the generator sees of the run before each draw.</summary>
internal sealed record KahunaObservation(int OutstandingOperations);

/// <summary>The workloads that a generated plan uses, and the faults it may inject.</summary>
internal sealed record KahunaPlanMix
{
    public bool Registers { get; init; } = true;

    public bool Appends { get; init; } = true;

    public bool Bank { get; init; } = true;

    /// <summary>Snapshot writes, snapshot reads, pinned reads and snapshot holds.</summary>
    public bool Snapshots { get; init; } = true;

    public bool Locks { get; init; } = true;

    public bool Sequences { get; init; } = true;

    /// <summary>Crash, coordinator crash, pause, isolation and link faults, and leader transfers.</summary>
    public bool NodeFaults { get; init; } = true;

    /// <summary>Lost replies and duplicated requests of inter-node calls.</summary>
    public bool CallFaults { get; init; } = true;

    /// <summary>Slow, failed and full stores, and slow Raft logs.</summary>
    public bool StorageFaults { get; init; } = true;

    /// <summary>A wall clock of one node that runs ahead of or behind the others.</summary>
    public bool ClockSkew { get; init; } = true;

    /// <summary>
    /// Range splits and range merges. The key-value workloads then write to one key space that routes by key range
    /// (<see cref="SimulationKeys.Ranged"/>), so a split or a merge moves their keys between partitions.
    /// </summary>
    public bool RangeMoves { get; init; } = true;

    /// <summary>
    /// Replica moves. Each node then runs with a replication factor of 3 and the placement rebalancer on, and a fault
    /// action sets a replication factor of 1 or 2 on one data partition, so the placement pass removes replicas of it
    /// and its repair adds them back.
    /// </summary>
    public bool ReplicaMoves { get; init; } = true;

    /// <summary>
    /// List appends under range locks (<see cref="KahunaActionKind.LockedAppend"/>). They write the lists of
    /// <see cref="Appends"/>, and the list-append checker reads both histories as one.
    /// </summary>
    public bool LockedAppends { get; init; } = true;

    /// <summary>
    /// Each node commits a transaction over several partitions in one staged round. Each list append then also appends
    /// to a third list, so more of these transactions read and write on several partitions, and the plan can crash a
    /// coordinator inside its round. Off by default, as the option of the server: a seed search turns it on for every
    /// second seed (<see cref="ForSeed"/>), so it also covers the two rounds.
    /// </summary>
    public bool StagedCommits { get; init; }

    /// <summary>
    /// The transfers of the bank write with a wait limit (<see cref="SimulationClient.WaitingTransferAsync"/>), so a
    /// write waits on the leader of an account while a fault reaches that leader or the node that sent the write.
    /// </summary>
    public bool WaitingTransfers { get; init; }

    /// <summary>
    /// The transfers and the reads of the bank lock their accounts with a wait limit
    /// (<see cref="SimulationClient.LockingTransferAsync"/>), so a lock request waits on the leader of an account while a
    /// fault reaches that leader or the node that sent the request. With <see cref="WaitingTransfers"/> also on, each
    /// transfer is of one kind or the other, and both kinds wait for the same accounts.
    /// </summary>
    public bool WaitingLocks { get; init; }

    /// <summary>Register keys, list keys and lock owners.</summary>
    public int Keys { get; init; } = 3;

    /// <summary>Bank accounts.</summary>
    public int Accounts { get; init; } = 4;

    public static KahunaPlanMix Default { get; } = new();

    /// <summary>
    /// Waiting transfers over three accounts and no other workload, with the node, call and range faults. Most of its
    /// transfers meet on an account, so a write waits in many steps of the run.
    /// </summary>
    public static KahunaPlanMix WaitingTransfersOnly { get; } = new()
    {
        WaitingTransfers = true,
        Accounts = 3,
        Registers = false,
        Appends = false,
        LockedAppends = false,
        Snapshots = false,
        Locks = false,
        Sequences = false,
        StorageFaults = false,
        ReplicaMoves = false
    };

    /// <summary>The mix <see cref="WaitingTransfersOnly"/> with <see cref="WaitingLocks"/>: lock requests and writes wait for
    /// the same accounts.</summary>
    public static KahunaPlanMix WaitingLocksOnly { get; } = WaitingTransfersOnly with { WaitingLocks = true };

    /// <summary>
    /// The default mix of a seed: every workload and every fault, with staged commits for an even seed. Such a run has
    /// five lists, because two of its appends can then read what the other one writes and write no list in common.
    /// </summary>
    public static KahunaPlanMix ForSeed(int seed) => seed % 2 == 0 ? Default with { StagedCommits = true, Keys = 5 } : Default;

    /// <summary>
    /// A mix drawn from a seed. Each workload and each fault family is on with even odds, at least one workload is on,
    /// and the key and account counts vary. A plan of such a mix spends its actions on fewer features, so each feature
    /// runs more often and next to fewer others than in the default mix.
    /// </summary>
    public static KahunaPlanMix Swarm(int seed)
    {
        SimulationRandom random = new(unchecked((ulong)seed * 0x9E3779B97F4A7C15UL + 0x5357524DUL));

        bool On(string choice) => random.NextInt(choice, 0, 2) == 1;

        int[] keyCounts = [1, 2, 3, 5];
        int[] accountCounts = [2, 3, 4, 6];

        KahunaPlanMix mix = new()
        {
            Registers = On("swarm-registers"),
            Appends = On("swarm-appends"),
            Bank = On("swarm-bank"),
            Snapshots = On("swarm-snapshots"),
            Locks = On("swarm-locks"),
            Sequences = On("swarm-sequences"),
            NodeFaults = On("swarm-node-faults"),
            CallFaults = On("swarm-call-faults"),
            StorageFaults = On("swarm-storage-faults"),
            ClockSkew = On("swarm-clock-skew"),
            Keys = keyCounts[random.NextInt("swarm-keys", 0, keyCounts.Length)],
            Accounts = accountCounts[random.NextInt("swarm-accounts", 0, accountCounts.Length)],
        };

        // Drawn after the other choices, in the order the features came, so a seed keeps the choices that it drew
        // before a feature came.
        mix = mix with { RangeMoves = On("swarm-range-moves") };
        mix = mix with { ReplicaMoves = On("swarm-replica-moves") };
        mix = mix with { LockedAppends = On("swarm-locked-appends") };
        mix = mix with { StagedCommits = On("swarm-staged-commits") };
        mix = mix with { WaitingTransfers = On("swarm-waiting-transfers") };
        mix = mix with { WaitingLocks = On("swarm-waiting-locks") };

        if (!mix.Registers && !mix.Appends && !mix.Bank && !mix.Snapshots && !mix.Locks && !mix.Sequences)
            mix = mix with { Registers = true };

        return mix;
    }

    /// <summary>The features that the mix turns off, and its key and account counts, on one line.</summary>
    public string Describe()
    {
        List<string> off = [];

        foreach (KeyValuePair<string, string> line in ToHeader())
        {
            if (line.Value == bool.FalseString)
                off.Add(line.Key);
        }

        string features = off.Count == 0 ? "all features on" : "off: " + string.Join(", ", off);
        return features + "; keys " + Keys.ToString(System.Globalization.CultureInfo.InvariantCulture) + ", accounts " +
            Accounts.ToString(System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>The mix as plan header lines.</summary>
    public IEnumerable<KeyValuePair<string, string>> ToHeader()
    {
        yield return new("registers", Registers.ToString());
        yield return new("appends", Appends.ToString());
        yield return new("bank", Bank.ToString());
        yield return new("snapshots", Snapshots.ToString());
        yield return new("locks", Locks.ToString());
        yield return new("sequences", Sequences.ToString());
        yield return new("node-faults", NodeFaults.ToString());
        yield return new("call-faults", CallFaults.ToString());
        yield return new("storage-faults", StorageFaults.ToString());
        yield return new("clock-skew", ClockSkew.ToString());
        yield return new("range-moves", RangeMoves.ToString());
        yield return new("replica-moves", ReplicaMoves.ToString());
        yield return new("locked-appends", LockedAppends.ToString());
        yield return new("staged-commits", StagedCommits.ToString());
        yield return new("waiting-transfers", WaitingTransfers.ToString());
        yield return new("waiting-locks", WaitingLocks.ToString());
        yield return new("keys", Keys.ToString(System.Globalization.CultureInfo.InvariantCulture));
        yield return new("accounts", Accounts.ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    /// <summary>
    /// Reads the mix back from plan header lines. A missing line keeps its default, apart from range moves, replica
    /// moves, locked appends, staged commits, waiting transfers and waiting locks: a plan written before they were features
    /// has no line for them and ran without them.
    /// </summary>
    public static KahunaPlanMix FromHeader(IReadOnlyDictionary<string, string> header)
    {
        KahunaPlanMix mix = new();

        bool Flag(string key, bool fallback) => header.TryGetValue(key, out string? text) && bool.TryParse(text, out bool value) ? value : fallback;
        int Number(string key, int fallback) => header.TryGetValue(key, out string? text) && int.TryParse(text, out int value) ? value : fallback;

        return mix with
        {
            Registers = Flag("registers", mix.Registers),
            Appends = Flag("appends", mix.Appends),
            Bank = Flag("bank", mix.Bank),
            Snapshots = Flag("snapshots", mix.Snapshots),
            Locks = Flag("locks", mix.Locks),
            Sequences = Flag("sequences", mix.Sequences),
            NodeFaults = Flag("node-faults", mix.NodeFaults),
            CallFaults = Flag("call-faults", mix.CallFaults),
            StorageFaults = Flag("storage-faults", mix.StorageFaults),
            ClockSkew = Flag("clock-skew", mix.ClockSkew),
            RangeMoves = Flag("range-moves", false),
            ReplicaMoves = Flag("replica-moves", false),
            LockedAppends = Flag("locked-appends", false),
            StagedCommits = Flag("staged-commits", false),
            WaitingTransfers = Flag("waiting-transfers", false),
            WaitingLocks = Flag("waiting-locks", false),
            Keys = Number("keys", mix.Keys),
            Accounts = Number("accounts", mix.Accounts),
        };
    }
}

/// <summary>
/// Draws the actions of a random Kahuna plan from a seed. At most one fault that costs the cluster a node is active
/// at once, so three nodes keep a majority. A fault is repaired after twelve actions at the latest.
/// </summary>
internal sealed class KahunaScenarioGenerator : ScenarioGenerator<KahunaActionKind, KahunaObservation>
{
    private const int Workload = 0;
    private const int Pause = 1;
    private const int Fault = 2;
    private const int Repair = 3;

    /// <summary>The largest clock skew that the generator draws, in milliseconds.</summary>
    public const int MaxSkewMilliseconds = 250;

    private readonly int nodeCount;

    private readonly int partitionCount;

    private readonly KahunaPlanMix mix;

    /// <summary>
    /// Splits drawn and not yet followed by a merge pass. A merge pass is drawn only after a split, because a pass
    /// before any split finds one range and merges nothing.
    /// </summary>
    private int splitsToMerge;

    public KahunaScenarioGenerator(SimulationRandom random, int nodeCount, int partitionCount, KahunaPlanMix mix)
        : base(random, KahunaActionKind.Idle, maxFaultAgeInActions: 12, maxImpairedFaults: 1)
    {
        this.nodeCount = nodeCount;
        this.partitionCount = partitionCount;
        this.mix = mix;
    }

    protected override ScenarioAction<KahunaActionKind> Draw(int index, KahunaObservation observation)
    {
        // The fault category is on when the mix turns on any fault action, so a mix with only clock skew or only
        // snapshot holds still draws them.
        List<(int Weight, int Category)> offers =
        [
            (60, Workload),
            (12, Pause),
            (FaultOffers().Any(offer => offer.Weight > 0) ? 18 : 0, Fault),
            (ActiveFaultCount > 0 ? 10 : 0, Repair),
        ];

        return DrawCategory(offers, "category") switch
        {
            Workload => DrawWorkload(index),
            Pause => new ScenarioAction<KahunaActionKind>(index, KahunaActionKind.Steps, Value: 1 + Random.NextInt("steps", 0, 8)),
            Fault => DrawFault(index),
            Repair => DrawHeal(index),
            _ => Idle(index),
        };
    }

    private string Node(string choice) => KahunaPlanVocabulary.NodeName(Random.NextInt(choice, 0, nodeCount));

    private ScenarioAction<KahunaActionKind> DrawWorkload(int index)
    {
        List<(int Weight, int Category)> offers =
        [
            (mix.Registers ? 3 : 0, (int)KahunaActionKind.Write),
            (mix.Registers ? 3 : 0, (int)KahunaActionKind.Read),
            (mix.Appends ? 4 : 0, (int)KahunaActionKind.Append),
            (mix.Bank ? 3 : 0, (int)KahunaActionKind.Transfer),
            (mix.Bank ? 2 : 0, (int)KahunaActionKind.BankRead),
            (mix.Snapshots ? 2 : 0, (int)KahunaActionKind.SnapshotWrite),
            (mix.Snapshots ? 2 : 0, (int)KahunaActionKind.SnapshotRead),
            (mix.Snapshots ? 1 : 0, (int)KahunaActionKind.PinnedRead),
            (mix.Locks ? 2 : 0, (int)KahunaActionKind.Acquire),
            (mix.Locks ? 2 : 0, (int)KahunaActionKind.Release),
            (mix.Sequences ? 2 : 0, (int)KahunaActionKind.NextValue),
            (mix.Sequences ? 1 : 0, (int)KahunaActionKind.ReserveRange),
            (mix.NodeFaults ? 1 : 0, (int)KahunaActionKind.TransferLeader),
            (mix.RangeMoves ? 2 : 0, (int)KahunaActionKind.SplitRange),
            (mix.RangeMoves && splitsToMerge > 0 ? 2 : 0, (int)KahunaActionKind.MergeRanges),
            (mix.LockedAppends ? 3 : 0, (int)KahunaActionKind.LockedAppend),
        ];

        int? drawn = DrawCategory(offers, "workload");

        if (drawn is null)
            return Idle(index);

        KahunaActionKind kind = (KahunaActionKind)drawn.Value;

        // The leader of the meta partition runs a split or a merge, so neither has a target.
        if (kind == KahunaActionKind.MergeRanges)
        {
            splitsToMerge--;
            return new ScenarioAction<KahunaActionKind>(index, kind);
        }

        if (kind == KahunaActionKind.SplitRange)
        {
            splitsToMerge++;
            return new ScenarioAction<KahunaActionKind>(index, kind, Value: Random.NextInt("split-key", 0, 64));
        }

        string target = Node("client-node");

        long value = kind switch
        {
            KahunaActionKind.Write or KahunaActionKind.Read or KahunaActionKind.Append => Random.NextInt("key", 0, mix.Keys),
            KahunaActionKind.Acquire or KahunaActionKind.Release => Random.NextInt("owner", 0, mix.Keys),
            KahunaActionKind.Transfer => Random.NextInt("from", 0, mix.Accounts) * 16 + Random.NextInt("to", 0, mix.Accounts),
            KahunaActionKind.ReserveRange => 2 + Random.NextInt("range", 0, 8),
            // A split adds partitions after the ones of the start. An id that no partition has yet makes no transfer.
            KahunaActionKind.TransferLeader => Random.NextInt("partition", 0, partitionCount + (mix.RangeMoves ? 3 : 0)),
            // The wait is 0 to 300 simulated milliseconds, so a leader transfer or a range move can fall in it.
            KahunaActionKind.LockedAppend => KahunaPlanVocabulary.LockedAppendValue(
                Random.NextInt("key", 0, mix.Keys), Random.NextInt("hold", 0, 4)),
            _ => 0,
        };

        return new ScenarioAction<KahunaActionKind>(index, kind, target, Value: value);
    }

    /// <summary>The fault actions and their weights under the mix and the fault budget of this moment.</summary>
    private List<(int Weight, int Category)> FaultOffers() =>
        [
            (mix.NodeFaults && HasBudget ? 3 : 0, (int)KahunaActionKind.Crash),
            (mix.NodeFaults && HasBudget ? 2 : 0, (int)KahunaActionKind.CrashCoordinator),
            (mix.NodeFaults && HasBudget ? 1 : 0, (int)KahunaActionKind.CrashAfterClaim),
            (mix.NodeFaults && HasBudget ? 2 : 0, (int)KahunaActionKind.Pause),
            (mix.NodeFaults && HasBudget ? 2 : 0, (int)KahunaActionKind.Isolate),
            (mix.NodeFaults && HasBudget ? 2 : 0, (int)KahunaActionKind.BlockLink),
            (mix.CallFaults ? 3 : 0, (int)KahunaActionKind.LoseReplies),
            (mix.CallFaults ? 2 : 0, (int)KahunaActionKind.DuplicateRequests),
            (mix.StorageFaults ? 2 : 0, (int)KahunaActionKind.SlowDisk),
            (mix.StorageFaults ? 1 : 0, (int)KahunaActionKind.FailDiskWrites),
            (mix.StorageFaults && HasBudget ? 1 : 0, (int)KahunaActionKind.DiskFull),
            (mix.StorageFaults ? 2 : 0, (int)KahunaActionKind.SlowWal),
            (mix.ClockSkew ? 2 : 0, (int)KahunaActionKind.SkewClock),
            (mix.Snapshots ? 1 : 0, (int)KahunaActionKind.HoldSnapshot),
            (mix.ReplicaMoves ? 2 : 0, (int)KahunaActionKind.TrimReplicas),
            (mix.StagedCommits && mix.NodeFaults && HasBudget ? 3 : 0, (int)KahunaActionKind.CrashInsideRound),
        ];

    private ScenarioAction<KahunaActionKind> DrawFault(int index)
    {
        int? drawn = DrawCategory(FaultOffers(), "fault");

        if (drawn is null)
            return Idle(index);

        KahunaActionKind kind = (KahunaActionKind)drawn.Value;
        string target = Node("fault-node");

        switch (kind)
        {
            case KahunaActionKind.Crash:
            case KahunaActionKind.CrashCoordinator:
            case KahunaActionKind.CrashAfterClaim:
            case KahunaActionKind.CrashInsideRound:
            case KahunaActionKind.Pause:
            case KahunaActionKind.Isolate:
            case KahunaActionKind.DiskFull:
                {
                    long value = kind == KahunaActionKind.CrashInsideRound ? 1 + Random.NextInt("round-cut", 0, KahunaPlanVocabulary.MaxRoundCut) : 0;
                    ScenarioAction<KahunaActionKind> action = new(index, kind, target, Value: value);
                    KahunaActionKind repair = kind switch
                    {
                        KahunaActionKind.Crash or KahunaActionKind.CrashCoordinator or KahunaActionKind.CrashAfterClaim or KahunaActionKind.CrashInsideRound => KahunaActionKind.Restart,
                        KahunaActionKind.Pause => KahunaActionKind.Resume,
                        KahunaActionKind.Isolate => KahunaActionKind.Heal,
                        _ => KahunaActionKind.DiskFree,
                    };

                    return Start(action, KahunaPlanVocabulary.Instance.FaultKeyOf(action)!, new ScenarioAction<KahunaActionKind>(0, repair, target), costsQuorum: true, index);
                }

            case KahunaActionKind.BlockLink:
                {
                    string secondary = Other(target, "link-peer");
                    ScenarioAction<KahunaActionKind> action = new(index, kind, target, secondary);
                    return Start(action, KahunaPlanVocabulary.Instance.FaultKeyOf(action)!, new ScenarioAction<KahunaActionKind>(0, KahunaActionKind.UnblockLink, target, secondary), costsQuorum: true, index);
                }

            case KahunaActionKind.LoseReplies:
            case KahunaActionKind.DuplicateRequests:
                return new ScenarioAction<KahunaActionKind>(index, kind, target, Other(target, "call-peer"), 1 + Random.NextInt("calls", 0, 3));

            case KahunaActionKind.FailDiskWrites:
                return new ScenarioAction<KahunaActionKind>(index, kind, target, Value: 1 + Random.NextInt("writes", 0, 3));

            case KahunaActionKind.SlowDisk:
            case KahunaActionKind.SlowWal:
                {
                    ScenarioAction<KahunaActionKind> action = new(index, kind, target, Value: 25 * (1 + Random.NextInt("latency", 0, 8)));
                    KahunaActionKind repair = kind == KahunaActionKind.SlowDisk ? KahunaActionKind.FastDisk : KahunaActionKind.FastWal;
                    return Start(action, KahunaPlanVocabulary.Instance.FaultKeyOf(action)!, new ScenarioAction<KahunaActionKind>(0, repair, target), costsQuorum: false, index);
                }

            case KahunaActionKind.SkewClock:
                {
                    int magnitude = 25 * (1 + Random.NextInt("skew", 0, MaxSkewMilliseconds / 25));
                    long skew = Random.NextInt("skew-sign", 0, 2) == 0 ? -magnitude : magnitude;
                    ScenarioAction<KahunaActionKind> action = new(index, kind, target, Value: skew);
                    return Start(action, KahunaPlanVocabulary.Instance.FaultKeyOf(action)!, new ScenarioAction<KahunaActionKind>(0, KahunaActionKind.UnskewClock, target), costsQuorum: false, index);
                }

            case KahunaActionKind.HoldSnapshot:
                {
                    ScenarioAction<KahunaActionKind> action = new(index, kind, target);
                    return Start(action, KahunaPlanVocabulary.Instance.FaultKeyOf(action)!, new ScenarioAction<KahunaActionKind>(0, KahunaActionKind.ReleaseSnapshot, target), costsQuorum: false, index);
                }

            // The leader of the meta partition sets the replication factor, so the action has no target. A node stays
            // up when its replicas go, so the fault does not count against the quorum.
            case KahunaActionKind.TrimReplicas:
                {
                    int slot = Random.NextInt("replica-slot", 0, KahunaPlanVocabulary.ReplicaSlots);
                    int replicationFactor = 1 + Random.NextInt("replication-factor", 0, 2);
                    ScenarioAction<KahunaActionKind> action = new(index, kind, Value: KahunaPlanVocabulary.TrimValue(slot, replicationFactor));
                    return Start(action, KahunaPlanVocabulary.Instance.FaultKeyOf(action)!, new ScenarioAction<KahunaActionKind>(0, KahunaActionKind.RestoreReplicas, Value: slot), costsQuorum: false, index);
                }

            default:
                return Idle(index);
        }
    }

    private string Other(string target, string choice)
    {
        int self = KahunaPlanVocabulary.NodeIndex(target);
        int pick = Random.NextInt(choice, 0, nodeCount - 1);
        return KahunaPlanVocabulary.NodeName(pick >= self ? pick + 1 : pick);
    }
}
