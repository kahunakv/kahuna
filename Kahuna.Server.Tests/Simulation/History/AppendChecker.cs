namespace Kahuna.Server.Tests.Simulation.History;

/// <summary>
/// One step of a list-append transaction: an append of <see cref="Value"/> to <see cref="Key"/>, or a read of
/// <see cref="Key"/> that saw <see cref="Read"/>.
/// </summary>
internal sealed record AppendMop(bool IsAppend, string Key, int Value = 0, IReadOnlyList<int>? Read = null)
{
    public static AppendMop Append(string key, int value) => new(true, key, value);

    public static AppendMop ReadOf(string key, params int[] seen) => new(false, key, Read: seen);

    public override string ToString() => IsAppend ? $"append {Key} {Value}" : $"read {Key} [{string.Join(' ', Read ?? [])}]";
}

/// <summary>
/// One list-append transaction. <see cref="Invoke"/> and <see cref="Complete"/> are positions on one shared clock,
/// used only for the real-time order. <see cref="Final"/> marks a read that ran after every other operation ended and
/// the cluster converged: it must hold every append that committed.
/// </summary>
internal sealed record AppendTxn(int Id, int Process, IReadOnlyList<AppendMop> Mops, long Invoke, long Complete, OpOutcome Outcome, bool Final = false);

/// <summary>
/// A compact form of the Elle list-append checker. Each append writes a value that no other append writes, so a read
/// of a list shows which transaction wrote each element and in which order.
/// <list type="bullet">
/// <item><c>duplicate-elements</c>: a read holds one value twice.</item>
/// <item><c>G1a</c>: a read holds a value that only a failed transaction appended.</item>
/// <item><c>incompatible-order</c>: two reads of one key are not prefixes of one list.</item>
/// <item><c>lost-update</c>: two transactions read one key at the same length and both appended to it, so the one
/// that committed second did not see the append of the other.</item>
/// <item><c>lost-append</c>: a final read of a key misses an append to it that committed.</item>
/// <item><c>G0</c>, <c>G1c</c>, <c>G-single</c>, <c>G2</c>: a cycle in the dependency graph of the committed
/// transactions, named by its edges. ww: the next element of a key's list. wr: a read that ends with an element
/// written by another transaction. rw: a read that misses the next element of the list. With
/// <c>realTime</c> on, an edge also joins a transaction that completed before another one started, and a cycle that
/// needs such an edge gets the suffix <c>-realtime</c> (strict serializability).</item>
/// </list>
/// <para>
/// The longest read of a key gives the known order of its list. A committed append that no read saw comes after
/// every element of that order, in an order that no read shows. The checker still uses it: the writer of the last
/// known element precedes it (ww), and a read that saw the whole known order but not that append precedes its
/// writer (rw), whatever the order of the unseen appends.
/// </para>
/// A transaction with an unknown outcome joins the graph only when a read saw one of its appends.
/// </summary>
internal static class AppendChecker
{
    public const string Name = "list-append";

    [Flags]
    private enum EdgeKind
    {
        None = 0,
        WW = 1,
        WR = 2,
        RW = 4,
        RealTime = 8,
    }

    public static HistoryCheckResult Check(IReadOnlyList<AppendTxn> history, bool realTime = false)
    {
        List<string> anomalies = [];

        Dictionary<(string Key, int Value), AppendTxn> writers = [];

        foreach (AppendTxn txn in history)
        {
            foreach (AppendMop mop in txn.Mops)
            {
                if (!mop.IsAppend)
                    continue;

                if (!writers.TryAdd((mop.Key, mop.Value), txn))
                    throw new ArgumentException($"Value {mop.Value} is appended to '{mop.Key}' twice; the checker needs a unique value for each append.");
            }
        }

        // The reads of each key by the transactions that did not fail.
        Dictionary<string, List<(AppendTxn Txn, IReadOnlyList<int> Read)>> readsByKey = new(StringComparer.Ordinal);

        foreach (AppendTxn txn in history.Where(t => t.Outcome == OpOutcome.Ok))
        {
            foreach (AppendMop mop in txn.Mops)
            {
                if (mop.IsAppend || mop.Read is null)
                    continue;

                if (!readsByKey.TryGetValue(mop.Key, out List<(AppendTxn, IReadOnlyList<int>)>? reads))
                {
                    reads = [];
                    readsByKey[mop.Key] = reads;
                }

                reads.Add((txn, mop.Read));

                if (mop.Read.Distinct().Count() != mop.Read.Count)
                    anomalies.Add($"duplicate-elements: txn {txn.Id} read '{mop.Key}' as [{string.Join(' ', mop.Read)}]");

                foreach (int value in mop.Read)
                {
                    if (writers.TryGetValue((mop.Key, value), out AppendTxn? writer) && writer.Outcome == OpOutcome.Fail)
                        anomalies.Add($"G1a: txn {txn.Id} read value {value} of '{mop.Key}', which only the failed txn {writer.Id} appended");
                }
            }
        }

        // The version order of each key is its longest read; every other read must be a prefix of it.
        Dictionary<string, IReadOnlyList<int>> versionOrder = new(StringComparer.Ordinal);

        foreach ((string key, List<(AppendTxn Txn, IReadOnlyList<int> Read)> reads) in readsByKey.OrderBy(pair => pair.Key, StringComparer.Ordinal))
        {
            IReadOnlyList<int> longest = reads.MaxBy(r => r.Read.Count).Read;
            versionOrder[key] = longest;

            foreach ((AppendTxn txn, IReadOnlyList<int> read) in reads)
            {
                for (int i = 0; i < read.Count; i++)
                {
                    if (read[i] != longest[i])
                    {
                        anomalies.Add($"incompatible-order: txn {txn.Id} read '{key}' as [{string.Join(' ', read)}], which is not a prefix of [{string.Join(' ', longest)}]");
                        break;
                    }
                }
            }
        }

        if (anomalies.Count > 0)
            return new HistoryCheckResult(Name, anomalies);

        // The transactions in the graph: the committed ones, and the unknown ones that a read saw.
        HashSet<AppendTxn> observedUnknown = [];

        foreach ((string key, IReadOnlyList<int> order) in versionOrder)
        {
            foreach (int value in order)
            {
                if (writers.TryGetValue((key, value), out AppendTxn? writer) && writer.Outcome == OpOutcome.Unknown)
                    observedUnknown.Add(writer);
            }
        }

        List<AppendTxn> nodes = history.Where(t => t.Outcome == OpOutcome.Ok || observedUnknown.Contains(t)).OrderBy(t => t.Id).ToList();
        Dictionary<AppendTxn, int> indexOf = [];

        for (int i = 0; i < nodes.Count; i++)
            indexOf[nodes[i]] = i;

        Dictionary<(int From, int To), EdgeKind> edges = [];

        void AddEdge(AppendTxn from, AppendTxn to, EdgeKind kind)
        {
            if (ReferenceEquals(from, to) || !indexOf.TryGetValue(from, out int f) || !indexOf.TryGetValue(to, out int t))
                return;

            edges[(f, t)] = edges.GetValueOrDefault((f, t)) | kind;
        }

        // The appends that committed or that a read saw, by key, without the ones in the known order.
        Dictionary<string, List<AppendTxn>> unseen = new(StringComparer.Ordinal);

        foreach (AppendTxn txn in nodes)
        {
            foreach (AppendMop mop in txn.Mops)
            {
                if (!mop.IsAppend || (versionOrder.TryGetValue(mop.Key, out IReadOnlyList<int>? known) && known.Contains(mop.Value)))
                    continue;

                if (!unseen.TryGetValue(mop.Key, out List<AppendTxn>? list))
                {
                    list = [];
                    unseen[mop.Key] = list;
                }

                list.Add(txn);
            }
        }

        foreach ((string key, List<AppendTxn> unseenWriters) in unseen)
        {
            // Every unseen append comes after the last element that a read saw.
            if (versionOrder.TryGetValue(key, out IReadOnlyList<int>? order) && order.Count > 0 && writers.TryGetValue((key, order[^1]), out AppendTxn? lastKnown))
            {
                foreach (AppendTxn writer in unseenWriters)
                    AddEdge(lastKnown, writer, EdgeKind.WW);
            }
        }

        foreach ((string key, IReadOnlyList<int> order) in versionOrder)
        {
            for (int i = 0; i + 1 < order.Count; i++)
            {
                if (writers.TryGetValue((key, order[i]), out AppendTxn? a) && writers.TryGetValue((key, order[i + 1]), out AppendTxn? b))
                    AddEdge(a, b, EdgeKind.WW);
            }

            List<AppendTxn>? unseenWriters = unseen.GetValueOrDefault(key);

            foreach ((AppendTxn reader, IReadOnlyList<int> read) in readsByKey[key])
            {
                if (read.Count > 0 && writers.TryGetValue((key, read[^1]), out AppendTxn? lastWriter))
                    AddEdge(lastWriter, reader, EdgeKind.WR);

                if (read.Count < order.Count)
                {
                    if (writers.TryGetValue((key, order[read.Count]), out AppendTxn? nextWriter))
                        AddEdge(reader, nextWriter, EdgeKind.RW);
                }
                else if (unseenWriters is not null)
                {
                    // The read saw the whole known order, so it ran before every append that no read saw.
                    foreach (AppendTxn writer in unseenWriters)
                        AddEdge(reader, writer, EdgeKind.RW);
                }
            }
        }

        if (realTime)
        {
            foreach (AppendTxn a in nodes.Where(t => t.Outcome == OpOutcome.Ok))
            {
                foreach (AppendTxn b in nodes)
                {
                    if (a.Complete < b.Invoke)
                        AddEdge(a, b, EdgeKind.RealTime);
                }
            }
        }

        foreach (List<int> component in StronglyConnectedComponents(nodes.Count, edges))
        {
            if (component.Count < 2)
                continue;

            List<(int From, int To, EdgeKind Kind)> cycle = FindCycle(component, edges);
            anomalies.Add($"{Classify(cycle)}: {string.Join(" -> ", cycle.Select(e => $"txn {nodes[e.From].Id} ({e.Kind})"))} -> txn {nodes[cycle[0].From].Id}");
        }

        CheckLostUpdates(history, anomalies);
        CheckFinalReads(history, anomalies);

        return new HistoryCheckResult(Name, anomalies);
    }

    /// <summary>A final read of a key must hold every append to that key that committed.</summary>
    private static void CheckFinalReads(IReadOnlyList<AppendTxn> history, List<string> anomalies)
    {
        foreach (AppendTxn final in history.Where(t => t.Final && t.Outcome == OpOutcome.Ok))
        {
            foreach (AppendMop read in final.Mops)
            {
                if (read.IsAppend || read.Read is null)
                    continue;

                HashSet<int> seen = [.. read.Read];

                foreach (AppendTxn writer in history.Where(t => t.Outcome == OpOutcome.Ok))
                {
                    foreach (AppendMop mop in writer.Mops)
                    {
                        if (mop.IsAppend && string.Equals(mop.Key, read.Key, StringComparison.Ordinal) && !seen.Contains(mop.Value))
                            anomalies.Add($"lost-append: the final read txn {final.Id} of '{read.Key}' saw [{string.Join(' ', read.Read)}] without value {mop.Value}, which txn {writer.Id} appended and committed");
                    }
                }
            }
        }
    }

    /// <summary>
    /// Two transactions in the graph read one key at the same length and then both appended to it. In any serial
    /// order the second of them reads the append of the first, so no order explains both reads.
    /// </summary>
    private static void CheckLostUpdates(IReadOnlyList<AppendTxn> history, List<string> anomalies)
    {
        // (key, length of the read) -> the committed transactions that read the key at that length and appended to it.
        Dictionary<(string Key, int Length), List<AppendTxn>> readThenAppended = [];

        foreach (AppendTxn txn in history.Where(t => t.Outcome == OpOutcome.Ok))
        {
            Dictionary<string, int> readLength = new(StringComparer.Ordinal);

            foreach (AppendMop mop in txn.Mops)
            {
                if (!mop.IsAppend)
                {
                    if (mop.Read is not null)
                        readLength.TryAdd(mop.Key, mop.Read.Count);

                    continue;
                }

                if (!readLength.Remove(mop.Key, out int length))
                    continue;

                if (!readThenAppended.TryGetValue((mop.Key, length), out List<AppendTxn>? txns))
                {
                    txns = [];
                    readThenAppended[(mop.Key, length)] = txns;
                }

                txns.Add(txn);
            }
        }

        foreach (((string key, int length), List<AppendTxn> txns) in readThenAppended.OrderBy(p => p.Key.Key, StringComparer.Ordinal).ThenBy(p => p.Key.Length))
        {
            if (txns.Count > 1)
                anomalies.Add($"lost-update: txns {string.Join(", ", txns.Select(t => t.Id))} each read '{key}' with {length} elements and appended to it");
        }
    }

    private static string Classify(List<(int From, int To, EdgeKind Kind)> cycle)
    {
        // Each edge counts as the weakest relation it carries: ww before wr before rw before real time.
        int rw = 0;
        bool wr = false;
        bool realTime = false;

        foreach ((_, _, EdgeKind kind) in cycle)
        {
            if ((kind & EdgeKind.WW) != 0)
                continue;

            if ((kind & EdgeKind.WR) != 0)
            {
                wr = true;
                continue;
            }

            if ((kind & EdgeKind.RW) != 0)
            {
                rw++;
                continue;
            }

            realTime = true;
        }

        string name = rw switch
        {
            0 when !wr => "G0",
            0 => "G1c",
            1 => "G-single",
            _ => "G2",
        };

        return realTime ? name + "-realtime" : name;
    }

    /// <summary>A shortest cycle through the first node of the component, found by breadth-first search.</summary>
    private static List<(int From, int To, EdgeKind Kind)> FindCycle(List<int> component, Dictionary<(int From, int To), EdgeKind> edges)
    {
        HashSet<int> members = [.. component];
        int start = component.Min();

        Dictionary<int, int> parent = new() { [start] = -1 };
        Queue<int> queue = new();
        queue.Enqueue(start);

        while (queue.Count > 0)
        {
            int current = queue.Dequeue();

            foreach (((int from, int to), EdgeKind _) in edges.OrderBy(e => e.Key.To))
            {
                if (from != current || !members.Contains(to))
                    continue;

                if (to == start)
                {
                    List<int> path = [];
                    for (int node = current; node != -1; node = parent[node])
                        path.Add(node);

                    path.Reverse();
                    path.Add(start);

                    List<(int, int, EdgeKind)> cycle = new(path.Count - 1);
                    for (int i = 0; i + 1 < path.Count; i++)
                        cycle.Add((path[i], path[i + 1], edges[(path[i], path[i + 1])]));

                    return cycle;
                }

                if (parent.TryAdd(to, current))
                    queue.Enqueue(to);
            }
        }

        throw new InvalidOperationException("A strongly connected component with more than one node has a cycle.");
    }

    /// <summary>Tarjan's algorithm, without recursion.</summary>
    private static List<List<int>> StronglyConnectedComponents(int count, Dictionary<(int From, int To), EdgeKind> edges)
    {
        List<int>[] adjacent = new List<int>[count];
        for (int i = 0; i < count; i++)
            adjacent[i] = [];

        foreach ((int from, int to) in edges.Keys)
            adjacent[from].Add(to);

        foreach (List<int> list in adjacent)
            list.Sort();

        int[] index = Enumerable.Repeat(-1, count).ToArray();
        int[] low = new int[count];
        bool[] onStack = new bool[count];
        Stack<int> stack = new();
        List<List<int>> components = [];
        int next = 0;

        for (int root = 0; root < count; root++)
        {
            if (index[root] >= 0)
                continue;

            Stack<(int Node, int Edge)> work = new();
            work.Push((root, 0));

            while (work.Count > 0)
            {
                (int node, int edge) = work.Pop();

                if (edge == 0)
                {
                    index[node] = low[node] = next++;
                    stack.Push(node);
                    onStack[node] = true;
                }

                if (edge < adjacent[node].Count)
                {
                    work.Push((node, edge + 1));
                    int target = adjacent[node][edge];

                    if (index[target] < 0)
                        work.Push((target, 0));
                    else if (onStack[target])
                        low[node] = Math.Min(low[node], index[target]);

                    continue;
                }

                if (low[node] == index[node])
                {
                    List<int> component = [];
                    int member;

                    do
                    {
                        member = stack.Pop();
                        onStack[member] = false;
                        component.Add(member);
                    }
                    while (member != node);

                    components.Add(component);
                }

                if (work.Count > 0)
                {
                    int parentNode = work.Peek().Node;
                    low[parentNode] = Math.Min(low[parentNode], low[node]);
                }
            }
        }

        return components;
    }
}
