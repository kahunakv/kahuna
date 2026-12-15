using System.Globalization;

namespace Kahuna.Server.Tests.Simulation;

/// <summary>
/// The names of the keys of the key-value workloads.
/// <para>
/// In the hashed layout each key has a key space of its own (the prefix before its last '/'), so placement hashes the
/// keys of one workload over the partitions. In the ranged layout every key is in one key space that routes by key
/// range, so a range split or a range merge moves keys from one partition to another while the workloads run.
/// </para>
/// </summary>
internal sealed class SimulationKeys
{
    // Before Hashed: static fields start in the order of the text.
    private static readonly string[] SnapshotStems = ["snapa", "snapb", "snapc"];

    /// <summary>The layout in which each key has a hashed key space of its own.</summary>
    public static SimulationKeys Hashed { get; } = new(null);

    /// <summary>The layout in which every key is in <paramref name="keySpace"/>, which routes by key range.</summary>
    public static SimulationKeys Ranged(string keySpace) => new(keySpace);

    private SimulationKeys(string? keySpace)
    {
        KeySpace = keySpace;

        string[] snapshots = new string[SnapshotStems.Length];

        for (int i = 0; i < snapshots.Length; i++)
            snapshots[i] = Name(SnapshotStems[i]);

        SnapshotKeys = snapshots;
    }

    /// <summary>The key space that routes by key range, or null in the hashed layout.</summary>
    public string? KeySpace { get; }

    /// <summary>The keys that the snapshot workload writes together.</summary>
    public IReadOnlyList<string> SnapshotKeys { get; }

    public string Register(int key) => Name("reg" + key.ToString(CultureInfo.InvariantCulture));

    public string List(int key) => Name("list" + key.ToString(CultureInfo.InvariantCulture));

    public string Account(int account) => Name("bank" + account.ToString(CultureInfo.InvariantCulture));

    /// <summary>
    /// The keys that the workloads of a run can write, in ordinal order: <paramref name="registers"/> register keys,
    /// <paramref name="lists"/> list keys, <paramref name="accounts"/> accounts and, when <paramref name="snapshots"/>
    /// is true, the snapshot keys.
    /// </summary>
    public string[] Written(int registers, int lists, int accounts, bool snapshots)
    {
        List<string> keys = new(registers + lists + accounts + SnapshotStems.Length);

        for (int i = 0; i < registers; i++)
            keys.Add(Register(i));

        for (int i = 0; i < lists; i++)
            keys.Add(List(i));

        for (int i = 0; i < accounts; i++)
            keys.Add(Account(i));

        if (snapshots)
            keys.AddRange(SnapshotKeys);

        keys.Sort(StringComparer.Ordinal);
        return [.. keys];
    }

    private string Name(string stem) => KeySpace is null ? stem + "/v" : KeySpace + "/" + stem;
}
