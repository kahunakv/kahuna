
using System.Collections.Concurrent;

using Google.Protobuf;
using Kommander.Data;
using Kommander.Time;

using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Node-local store of persistent-participant completion receipts, keyed by
/// <c>(transactionId, key)</c>. A receipt records that this participant durably committed the
/// persistent value for a transaction on a given key.
/// <para>
/// It exists to answer the one question the in-memory prepare state cannot survive: after a
/// participant's write intent and MVCC entry are gone — including after a leader change that erases
/// them — was a re-delivered commit for that key already applied here? The receipt is recorded at
/// every apply/restore site of the committed value (leader commit, follower replication apply, and
/// log restore on restart/leader change), so a re-commit finds it and answers <c>Committed</c>
/// instead of the ambiguous <c>MustRetry</c>. This is the durable replacement the bounded in-memory
/// recent-commit FIFO cannot provide (the FIFO evicts and never crosses a leader change).
/// </para>
/// <para>
/// Receipts are not evicted by a size bound: dropping a receipt still needed for recovery would
/// reintroduce the ambiguity. They are removed either by <see cref="Forget"/>, which a durable
/// coordinator acknowledgement drives once the decision is safely recorded elsewhere, or by the age
/// backstop <see cref="CollectExpired"/> once no re-delivery can still arrive.
/// </para>
/// </summary>
internal sealed class CompletionReceiptStore
{
    // A sharded map: a loaded node holds two receipts for each retained transaction, and one concurrent
    // dictionary of a million receipts replaces a bucket array of 11 MiB, and makes a new node for every
    // receipt, at each doubling on the apply path. A shard has one lock: two writers wait for each other only
    // when they write to the same shard.
    private readonly ShardedConcurrentMap<ReceiptKey, CompletionReceipt, KeyHashShardHasher<ReceiptKey>> receipts =
        new(ReceiptMapShards, concurrencyLevel: 1);

    // At 1,120,000 receipts a shard holds about 4,400 of them, and its bucket array is 67 KB.
    private const int ReceiptMapShards = 256;

    // Number of retained receipts. The sharded map keeps no count. Maintained with every add and remove.
    private int receiptCount;

    // Running estimate of the heap the resident receipts retain, maintained on every record/forget so the
    // retention memory budget reads a counter instead of scanning two million entries.
    private long estimatedBytes;

    // Heap cost of one receipt. The node of the map: header (16), the key of 32 bytes, the value of 16 bytes,
    // the next reference and the hash (76, padded to 80), with one bucket reference (8). A string is 2 bytes
    // for each character plus its header and terminator, rounded to 8.
    private const int ReceiptEntryBytes = 80 + 8;
    private const int StringOverheadBytes = 26;

    // A receipt counts a string only when the receipt brought it to the node (see SharedKeyStrings): the key
    // and the anchor of a receipt are in most cases strings that the transaction record, another receipt of
    // the transaction or a settled identity already holds, and that holder counts them.
    private static long EstimateBytes(string key, in CompletionReceipt receipt) =>
        ReceiptEntryBytes
        + (receipt.KeyCounted ? StringOverheadBytes + 2L * key.Length : 0)
        + (receipt.AnchorCounted && receipt.RecordAnchorKey is not null ? StringOverheadBytes + 2L * receipt.RecordAnchorKey.Length : 0);

    // Gives the key and the anchor of a receipt the string instances that the other stores of the node hold
    // for the same keys.
    private readonly SharedKeyStrings keyStrings;

    // Monotonic tick source for the dirty stamps below: each mutation mints one tick, so stamps taken
    // from it order mutations against the pre-scan capture in <see cref="PersistSnapshot"/>.
    private long version;

    // Per-partition dirty stamp: the tick of the last mutation whose key routed to that partition. A
    // partition's checkpoint snapshot is skipped when neither its stamp, nor <see cref="allPartitionsVersion"/>,
    // nor the routing stamp moved since its last durable write — the file already holds exactly this content —
    // which turns the common quiet checkpoint from a full scan + serialize + rewrite into a counter comparison.
    // With the previous single global stamp, one receipt change anywhere re-dirtied every partition, so a busy
    // checkpoint rescanned the whole set once per partition.
    private readonly ConcurrentDictionary<int, long> partitionVersion = new();

    // Tick of the last mutation that could not be attributed to one partition: no resolver attached yet
    // (load-time records), or a bulk sweep that touched many keys. Dirties every partition; over-dirty is safe.
    private long allPartitionsVersion;

    // Stamps captured just before that partition's last successful snapshot write: the mutation tick it
    // covered and the routing stamp it routed with. Captured before the scan, so a mutation or a routing
    // change racing the scan leaves a stamp ahead and the next checkpoint rewrites the file. The routing
    // stamp is what keeps a skip from hiding a receipt that silently moved partitions when the range map
    // changed: until every partition has re-persisted under the new routing, none of them compares equal.
    private readonly ConcurrentDictionary<int, PersistedStamp> persistedVersion = new();

    /// <summary>
    /// Directory + filename prefix for the per-partition on-disk snapshots, or null when persistence is
    /// disabled (memory-only stores and the no-arg fallback). Each data partition writes the receipts whose key
    /// routes to it into "{prefix}_p{partitionId}.snapshot", so a per-partition WAL checkpoint can gate on the
    /// matching snapshot being durable before it compacts the receipt-bearing log entry.
    /// </summary>
    private readonly string? snapshotDirectory;
    private readonly string? snapshotPrefix;

    private readonly object fileLock = new();

    // Resolves a receipt key to its current owning data partition (RangeRouting.Locate). Attached after
    // construction, once the locator exists; a per-partition snapshot needs it, load does not.
    private Func<string, int>? keyToPartition;

    // Monotonic stamp of the routing the resolver reads (RangeMapStore.MapVersion), or null when routing is
    // fixed for the store's lifetime (tests, memory-only fallback). Pulled by the checkpoint guard.
    private Func<long>? routingVersion;

    private readonly ILogger<IKahuna>? logger;

    /// <summary>
    /// Test-only injection point: when set and it returns true for a partition, <see cref="PersistSnapshot"/>
    /// reports failure without writing, so the checkpoint gate must not advance the WAL retention floor.
    /// </summary>
    internal Func<int, bool>? PersistSnapshotFault { get; set; }

    /// <summary>Memory-only store: no durable snapshot. Used by the no-persistence fallback and tests.</summary>
    public CompletionReceiptStore() => keyStrings = new SharedKeyStrings();

    /// <summary>
    /// Durable store: reloads any persisted receipts from disk immediately, and writes the per-partition sets
    /// back on <see cref="PersistSnapshot"/> (driven at checkpoint time, before the WAL retention floor advances).
    /// </summary>
    /// <param name="keyStrings">The shared key strings of the node, so a receipt holds the same string for a
    /// key as the transaction record and the settled identities. Null gives the store a cache of its own.</param>
    public CompletionReceiptStore(string? storagePath, string storageRevision, ILogger<IKahuna> logger, SharedKeyStrings? keyStrings = null)
    {
        this.logger = logger;
        this.keyStrings = keyStrings ?? new SharedKeyStrings();
        if (string.IsNullOrEmpty(storagePath))
        {
            snapshotDirectory = null;
            snapshotPrefix = null;
        }
        else
        {
            snapshotDirectory = storagePath;
            snapshotPrefix = $"completionreceipts_{storageRevision}";
        }

        LoadFromDisk();
    }

    /// <summary>
    /// Wires the receipt-key → data-partition resolver once the locator is constructed. Called during manager
    /// construction, before any checkpoint can run. <paramref name="routingVersion"/> reports a stamp that
    /// changes whenever the resolver's routing may have changed (the range-map version); null means the
    /// routing is fixed for the store's lifetime.
    /// </summary>
    /// <param name="probe">The same routing as <paramref name="resolver"/>, answering an unroutable key with
    /// <see langword="false"/> instead of an exception. Null (unit tests) leaves the store catching the
    /// resolver's exception where it tolerates an unroutable key.</param>
    public void AttachPartitionResolver(Func<string, int> resolver, Func<long>? routingVersion = null, Ranges.PartitionProbe? probe = null)
    {
        keyToPartition = resolver;
        probePartition = probe;
        this.routingVersion = routingVersion;
    }

    // The non-throwing form of keyToPartition, for the stamp on the replicated apply path. Null when only the
    // throwing resolver was attached.
    private Ranges.PartitionProbe? probePartition;

    // Resolves the partition owning <paramref name="key"/> without failing: false when the key cannot be
    // routed on this node now. The wired probe answers that with a lookup; without one the resolver's
    // exception is caught.
    private bool TryResolvePartition(Func<string, int> resolver, string key, out int partitionId)
    {
        Ranges.PartitionProbe? probe = probePartition;
        if (probe is not null)
            return probe(key, out partitionId);

        try
        {
            partitionId = resolver(key);
            return true;
        }
        catch
        {
            partitionId = -1;
            return false;
        }
    }

    // Marks the partition owning <paramref name="key"/> dirty for the checkpoint guard. Mutators call this
    // after the dictionary write, so a stamp equal to a pre-scan capture implies the scan saw the mutation.
    // Without a resolver the mutation cannot be attributed, so every partition is marked instead.
    //
    // This runs on the replicated apply/restore path, so it must never throw: routing can legitimately fail
    // there (a restart replays data-partition entries before the meta partition has rebuilt the range map,
    // and the resolver throws on an uncovered key-range key). An unattributable mutation falls back to the
    // all-partitions stamp — over-dirty is safe, a failed apply is not.
    private void StampDirty(string key)
    {
        long tick = Interlocked.Increment(ref version);

        Func<string, int>? resolver = keyToPartition;
        if (resolver is not null && TryResolvePartition(resolver, key, out int owner))
        {
            partitionVersion.AddOrUpdate(owner, static (_, t) => t, static (_, prev, t) => Math.Max(prev, t), tick);
            return;
        }

        StampMax(ref allPartitionsVersion, tick);
    }

    // Marks every partition dirty: for bulk sweeps whose per-key attribution would cost more than the
    // over-inclusive rewrite it avoids.
    private void StampAllDirty() => StampMax(ref allPartitionsVersion, Interlocked.Increment(ref version));

    // Monotonic max-write: a stamp must never move backward, or two racing mutators could leave the stamp
    // equal to a checkpoint's pre-scan capture while the later mutation was missed by its scan.
    private static void StampMax(ref long location, long tick)
    {
        long observed = Interlocked.Read(ref location);
        while (tick > observed)
        {
            long prior = Interlocked.CompareExchange(ref location, tick, observed);
            if (prior == observed)
                return;
            observed = prior;
        }
    }

    /// <summary>
    /// Records a completion receipt for a committed persistent participant. Idempotent: a replayed
    /// apply (Raft re-delivery, log replay twice) keeps the first receipt rather than overwriting it.
    /// </summary>
    public void Record(HLCTimestamp transactionId, string key, string? recordAnchorKey, KeyValueDurability durability)
    {
        if (transactionId == HLCTimestamp.Zero || string.IsNullOrEmpty(key))
            return;

        // The caller decoded the key and the anchor from a log entry of its own. The receipt keeps the shared
        // instances, so the receipts of one transaction hold one anchor string between them, and a receipt
        // holds the key string of the transaction record and of the settled identity.
        key = keyStrings.Share(key, out bool keyCounted);

        bool anchorCounted = false;
        if (recordAnchorKey is not null)
            recordAnchorKey = keyStrings.Share(recordAnchorKey, out anchorCounted);

        CompletionReceipt receipt = new(recordAnchorKey, durability, keyCounted, anchorCounted);

        if (receipts.TryAdd(new ReceiptKey(transactionId, key), receipt))
        {
            Interlocked.Increment(ref receiptCount);
            Interlocked.Add(ref estimatedBytes, EstimateBytes(key, receipt));
            StampDirty(key);
        }
    }

    /// <summary>
    /// True when a completion receipt exists for the transaction's mutation on <paramref name="key"/> whose
    /// stored identity matches the request. The full immutable tuple is validated: a receipt proves a specific
    /// <paramref name="durability"/> committed, so a persistent receipt must not satisfy an ephemeral request for
    /// the same logical key. When <paramref name="expectedAnchor"/> is supplied it must also equal the stored
    /// record anchor; callers that do not carry the anchor pass null and validate on transaction/key/durability.
    /// </summary>
    public bool Contains(HLCTimestamp transactionId, string key, KeyValueDurability durability, string? expectedAnchor = null)
    {
        if (!receipts.TryGetValue(new ReceiptKey(transactionId, key), out CompletionReceipt receipt))
            return false;

        if (receipt.Durability != durability)
            return false;

        if (expectedAnchor is not null && !string.Equals(receipt.RecordAnchorKey, expectedAnchor, StringComparison.Ordinal))
            return false;

        return true;
    }

    /// <summary>
    /// Idempotently forgets a receipt once a durable coordinator acknowledgement confirms the
    /// decision is safely recorded and the participant no longer needs to prove completion. Returns
    /// true when a receipt was removed. Not called until the durable coordinator decision exists.
    /// </summary>
    public bool Forget(HLCTimestamp transactionId, string key)
    {
        if (!receipts.TryRemove(new ReceiptKey(transactionId, key), out CompletionReceipt removed))
            return false;

        Interlocked.Decrement(ref receiptCount);
        Interlocked.Add(ref estimatedBytes, -EstimateBytes(key, removed));
        StampDirty(key);
        return true;
    }

    /// <summary>
    /// Drops every receipt whose key satisfies <paramref name="shouldRemove"/> and returns how many were
    /// removed. This is the un-host purge: when this node stops being a replica of the keys' partition, the
    /// idempotency answers these receipts prove are served by the partition's live replicas — and travel back
    /// in the seeding snapshot if the partition is ever hosted here again — so the local copies are dead
    /// retention.
    /// </summary>
    public int PurgeWhere(Func<string, bool> shouldRemove)
    {
        int removed = 0;

        // The map is walked directly, and each matching receipt is removed as the walk meets it. A list of
        // every receipt of the store, to filter after, is an array of megabytes on a loaded node.
        foreach (KeyValuePair<ReceiptKey, CompletionReceipt> receipt in receipts)
        {
            if (shouldRemove(receipt.Key.Key) && Forget(receipt.Key.TransactionId, receipt.Key.Key))
                removed++;
        }

        return removed;
    }

    /// <summary>
    /// Drops every receipt older than <paramref name="ttl"/> and returns how many were removed. This is the age
    /// backstop that bounds the store independently of the coordinator-driven <see cref="Forget"/> path.
    /// <para>
    /// A receipt can outlive the transaction whose completion it proves: every replay of a committed persistent
    /// mutation re-records one — on a follower applying the log, and on a cold restart or partition leader change
    /// replaying the retained log — including for transactions whose canonical record was already reclaimed. Those
    /// receipts have no owner left to release them, so without an age bound they accumulate for the node's
    /// lifetime. Sweeping by age reclaims them, and needs no replication: a receipt is node-local state that every
    /// replica derives from the same log, so each node ages out its own copy and they converge without a log entry.
    /// </para>
    /// <para>
    /// Age is measured from the receipt's transaction id — the HLC minted when the transaction began, which is
    /// necessarily earlier than the commit the receipt attests to. The measured age therefore <i>overstates</i> the
    /// true age by at most one transaction's lifetime (itself bounded by the decision deadline), so
    /// <paramref name="ttl"/> must exceed the transaction-record retention window by a comfortable margin for this
    /// to stay a backstop rather than preempt the ordinary release.
    /// </para>
    /// </summary>
    public int CollectExpired(HLCTimestamp now, TimeSpan ttl)
    {
        if (ttl <= TimeSpan.Zero || now == HLCTimestamp.Zero)
            return 0;

        int removed = 0;

        foreach (KeyValuePair<ReceiptKey, CompletionReceipt> receipt in receipts)
        {
            if (now - receipt.Key.TransactionId < ttl)
                continue;

            // Remove only if the value is still the one just observed, so a receipt re-recorded concurrently
            // under the same key is left for the next pass rather than dropped on stale information.
            if (receipts.TryRemove(receipt))
            {
                Interlocked.Decrement(ref receiptCount);
                Interlocked.Add(ref estimatedBytes, -EstimateBytes(receipt.Key.Key, receipt.Value));
                removed++;
            }
        }

        if (removed > 0)
            StampAllDirty();

        return removed;
    }

    /// <summary>Current number of retained receipts. Diagnostic only.</summary>
    public int Count => Volatile.Read(ref receiptCount);

    /// <summary>Estimated heap bytes retained by the resident receipts — a running counter for the retention
    /// memory budget, which reads it every tick.</summary>
    public long EstimatedBytes => Math.Max(0, Interlocked.Read(ref estimatedBytes));

    /// <summary>Records a batch of receipts (used by split/merge routing on the destination leader).</summary>
    public void ImportRange(IEnumerable<CompletionReceiptRecord> records)
    {
        foreach (CompletionReceiptRecord record in records)
            Record(record.TransactionId, record.Key, record.RecordAnchorKey, record.Durability);
    }

    /// <summary>
    /// Serializes a batch of receipts as one replicated log entry, either to <b>record</b> them on a destination
    /// partition (split/merge handoff) or to <b>forget</b> them on a participant partition (a durable coordinator
    /// acknowledgement releasing the proof on every replica). The wire type is shared with the on-disk snapshot
    /// container; <paramref name="destinationPartitionId"/> is carried so the apply side knows routing is resolved,
    /// and <paramref name="forget"/> selects record vs. remove.
    /// </summary>
    public static byte[] SerializeImport(IReadOnlyCollection<CompletionReceiptRecord> records, int destinationPartitionId, bool forget = false)
    {
        GrpcImportCompletionReceiptsRequest message = new() { DestinationPartitionId = destinationPartitionId, Forget = forget };

        foreach (CompletionReceiptRecord record in records)
        {
            GrpcCompletionReceiptEntry entry = new()
            {
                TransactionIdNode     = record.TransactionId.N,
                TransactionIdPhysical = record.TransactionId.L,
                TransactionIdCounter  = record.TransactionId.C,
                Key                   = record.Key,
                Durability            = (int)record.Durability,
            };

            if (record.RecordAnchorKey is not null)
                entry.RecordAnchorKey = record.RecordAnchorKey;

            message.Receipts.Add(entry);
        }

        return message.ToByteArray();
    }

    /// <summary>Applies a batch of receipts replayed from a WAL restore of a split/merge handoff entry.</summary>
    public bool Restore(int partitionId, RaftLog log) => Apply(partitionId, log);

    /// <summary>Applies a batch of receipts committed to a destination partition's Raft log (follower / leader echo).</summary>
    public bool Replicate(int partitionId, RaftLog log) => Apply(partitionId, log);

    // Applies a receipt batch committed to a partition's Raft log: records each receipt (split/merge handoff) or
    // forgets each (durable-acknowledgement release), on every replica. Idempotent: Record keeps the first
    // receipt and Forget of an absent receipt is a no-op, so a re-delivery or a replay after restart converges.
    private bool Apply(int partitionId, RaftLog log)
    {
        if (log.LogType != ReplicationTypes.CompletionReceipt || log.LogData is null)
            return true;

        try
        {
            // Stream-decode the batch instead of materializing the generated message tree: on a busy durable
            // workload this apply runs on every replica for every receipt record/forget, and ParseFrom would
            // allocate the container, the repeated-field array, and one GrpcCompletionReceiptEntry per receipt
            // only to read six scalars and throw them away. Reading fields straight off a CodedInputStream keeps
            // the strings that become dictionary keys and drops the rest of the garbage.
            //
            // Field numbers are pinned to GrpcImportCompletionReceiptsRequest / GrpcCompletionReceiptEntry in
            // keyvalues.proto; if that message changes, this decoder must change with it.
            CodedInputStream input = new(log.LogData);

            bool forget = false;
            List<PendingReceipt> pending = new();

            uint tag;
            while ((tag = input.ReadTag()) != 0)
            {
                switch (WireFormat.GetTagFieldNumber(tag))
                {
                    case 1: // repeated GrpcCompletionReceiptEntry Receipts
                        pending.Add(ParseReceiptEntry(input));
                        break;

                    case 2: // int32 DestinationPartitionId — routing already resolved; irrelevant on apply
                        input.ReadInt32();
                        break;

                    case 3: // bool Forget — record vs. remove; wire order is not guaranteed, hence the buffer
                        forget = input.ReadBool();
                        break;

                    default:
                        input.SkipLastField();
                        break;
                }
            }

            foreach (PendingReceipt receipt in pending)
            {
                if (forget)
                    Forget(receipt.TransactionId, receipt.Key);
                else
                    Record(receipt.TransactionId, receipt.Key, receipt.RecordAnchorKey, receipt.Durability);
            }

            return true;
        }
        catch (Exception ex) when (Diagnostics.ProcessFaults.Survivable(ex, "CompletionReceiptStore.Apply"))
        {
            logger?.LogError(ex, "Failed to apply completion-receipt batch on partition {Partition}", partitionId);
            return false;
        }
    }

    /// <summary>
    /// Decodes a receipt batch in the <see cref="SerializeImport"/> / <see cref="WritePartitionReceipts"/> format
    /// one receipt at a time off <paramref name="payload"/>, as the caller enumerates — for the whole-partition
    /// install and the startup load of the per-partition snapshot files, whose receipt sets are too large to hold
    /// as one array plus a decoded list. Only a recording batch
    /// is a valid snapshot slice: a batch flagged <c>Forget</c> throws <see cref="InvalidDataException"/> when the
    /// flag is reached, so a caller that enumerates the whole payload before applying anything (the install's
    /// verification pass) refuses it before any state changes. A malformed entry throws
    /// <see cref="InvalidProtocolBufferException"/>.
    /// </summary>
    public static IEnumerable<CompletionReceiptRecord> ReadReceipts(Stream payload)
    {
        CodedInputStream input = new(payload, leaveOpen: true);

        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (WireFormat.GetTagFieldNumber(tag))
            {
                case 1: // repeated GrpcCompletionReceiptEntry Receipts
                    PendingReceipt receipt = ParseReceiptEntry(input);
                    yield return new CompletionReceiptRecord(receipt.TransactionId, receipt.Key, receipt.RecordAnchorKey, receipt.Durability);
                    break;

                case 2: // int32 DestinationPartitionId — routing already resolved
                    input.ReadInt32();
                    break;

                case 3: // bool Forget
                    if (input.ReadBool())
                        throw new InvalidDataException("A receipt batch flagged Forget is not a snapshot slice.");
                    break;

                default:
                    input.SkipLastField();
                    break;
            }
        }
    }

    // Reads one GrpcCompletionReceiptEntry off the stream into a value tuple, without allocating the generated
    // message object. An absent RecordAnchorKey (field 5) stays null, matching HasRecordAnchorKey == false.
    private static PendingReceipt ParseReceiptEntry(CodedInputStream input)
    {
        // The entry is a length-delimited sub-message; bound the read by its byte length rather than the
        // internal PushLimit helper (not part of the public surface in this protobuf version).
        long end = input.Position + input.ReadLength();

        int node = 0;
        long physical = 0;
        uint counter = 0;
        string key = string.Empty;
        string? recordAnchorKey = null;
        int durability = 0;

        while (input.Position < end)
        {
            uint tag = input.ReadTag();
            switch (WireFormat.GetTagFieldNumber(tag))
            {
                case 1: node = input.ReadInt32(); break;            // TransactionIdNode
                case 2: physical = input.ReadInt64(); break;        // TransactionIdPhysical
                case 3: counter = input.ReadUInt32(); break;        // TransactionIdCounter
                case 4: key = input.ReadString(); break;            // Key
                case 5: recordAnchorKey = input.ReadString(); break; // RecordAnchorKey (optional)
                case 6: durability = input.ReadInt32(); break;      // Durability
                default: input.SkipLastField(); break;
            }
        }

        return new PendingReceipt(new HLCTimestamp(node, physical, counter), key, recordAnchorKey, (KeyValueDurability)durability);
    }

    /// <summary>
    /// Applies a receipt-handoff batch through the follower/restore apply path, for tests that assert the
    /// handoff reaches every replica. Mirrors exactly what a replicated receipt entry does on a follower.
    /// </summary>
    internal bool ApplyImportForTest(int partitionId, IReadOnlyCollection<CompletionReceiptRecord> records) =>
        Replicate(partitionId, new RaftLog
        {
            LogType = ReplicationTypes.CompletionReceipt,
            LogData = SerializeImport(records, partitionId)
        });

    /// <summary>
    /// Snapshot of the receipts whose key falls in <c>[startKey, endKey)</c> (ordinal), or all receipts
    /// when both bounds are null. Used to route receipts by key to a destination partition during a
    /// split or merge, mirroring the range-lock transfer.
    /// </summary>
    public IReadOnlyCollection<CompletionReceiptRecord> SnapshotRange(string? startKey, string? endKey)
    {
        List<CompletionReceiptRecord> result = new();

        foreach (KeyValuePair<ReceiptKey, CompletionReceipt> receipt in receipts)
        {
            string key = receipt.Key.Key;

            if (startKey is not null && string.CompareOrdinal(key, startKey) < 0)
                continue;

            if (endKey is not null && string.CompareOrdinal(key, endKey) >= 0)
                continue;

            result.Add(new CompletionReceiptRecord(receipt.Key.TransactionId, key, receipt.Value.RecordAnchorKey, receipt.Value.Durability));
        }

        return result;
    }

    /// <summary>
    /// Writes the receipts whose key satisfies <paramref name="isOwnedKey"/> to <paramref name="output"/> in the
    /// <see cref="SerializeImport"/> wire format (a record batch addressed to <paramref name="destinationPartitionId"/>)
    /// and returns how many were written. The whole-partition export streams a partition's slice through this
    /// instead of copying the store: the filter runs inside one lock-free walk of the map and each owned receipt
    /// goes through one reused entry message, so the cost is the walk plus the owned rows — never a copy of every
    /// receipt the node holds, and never one protobuf object per receipt.
    ///
    /// <para>The walk is not a point-in-time cut: a receipt present for the whole walk is always written; one
    /// recorded or forgotten during the walk may or may not be. That matches the export's at-least contract —
    /// every receipt applied before the export began is written, and the log entries that record or forget
    /// receipts after that are replayed on the receiver above the snapshot boundary, where a re-recorded receipt
    /// keeps the first copy and forgetting an absent receipt is a no-op.</para>
    /// </summary>
    public int WritePartitionReceipts(Stream output, int destinationPartitionId, Func<string, bool> isOwnedKey)
    {
        int written = 0;

        using CodedOutputStream coded = new(output, leaveOpen: true);
        GrpcCompletionReceiptEntry entry = new();

        foreach (KeyValuePair<ReceiptKey, CompletionReceipt> receipt in receipts)
        {
            string key = receipt.Key.Key;

            if (!isOwnedKey(key))
                continue;

            FillSnapshotEntry(entry, new CompletionReceiptRecord(receipt.Key.TransactionId, key, receipt.Value.RecordAnchorKey, receipt.Value.Durability));
            coded.WriteTag(GrpcImportCompletionReceiptsRequest.ReceiptsFieldNumber, WireFormat.WireType.LengthDelimited);
            coded.WriteMessage(entry);
            written++;
        }

        // Canonical field order: the repeated entries (field 1) precede the destination partition (field 2), and a
        // zero partition is omitted exactly as proto3 omits a default scalar, so the bytes equal SerializeImport's.
        if (destinationPartitionId != 0)
        {
            coded.WriteTag(GrpcImportCompletionReceiptsRequest.DestinationPartitionIdFieldNumber, WireFormat.WireType.Varint);
            coded.WriteInt32(destinationPartitionId);
        }

        return written;
    }

    /// <summary>
    /// Writes the receipts whose key routes to <paramref name="partitionId"/> to that partition's on-disk
    /// snapshot (atomic tmp-then-move) and reports whether the write is durable. Called at checkpoint time —
    /// after every dirty key-value write has flushed and before the partition's WAL retention floor advances —
    /// so a receipt whose committed log entry is about to be compacted is captured durably; only on a
    /// <c>true</c> return may the checkpoint proceed. A no-op returning <c>true</c> when persistence is disabled
    /// or the resolver is not yet attached. An over-inclusive snapshot is safe: a stale receipt only ever answers
    /// <c>Committed</c> for a value that genuinely committed, and recovery forgets it when the decision reconciles.
    /// </summary>
    public bool PersistSnapshot(int partitionId) => PersistSnapshots([partitionId])[0];

    /// <summary>
    /// <see cref="PersistSnapshot"/> for several partitions with one walk of the store. Element <c>i</c> of the
    /// result is the answer for partition <c>i</c>, and it is the answer the one-partition form gives: each
    /// partition has its own file, stamp and failure.
    ///
    /// <para>A walk reads the receipts of every partition, whichever one it writes. With one walk for each
    /// partition, a node with 8 partitions routed every receipt 8 times in each checkpoint round, on the turn of
    /// the writer that flushes the store.</para>
    /// </summary>
    /// <param name="partitionIds">The partitions to capture, each one once.</param>
    public bool[] PersistSnapshots(IReadOnlyList<int> partitionIds)
    {
        bool[] durable = new bool[partitionIds.Count];

        if (snapshotDirectory is null || snapshotPrefix is null)
        {
            Array.Fill(durable, true);
            return durable;
        }

        Func<string, int>? resolver = keyToPartition;
        List<(int Index, PersistedStamp Stamp)>? toWrite = null;

        for (int i = 0; i < partitionIds.Count; i++)
        {
            int partitionId = partitionIds[i];

            if (PersistSnapshotFault is not null && PersistSnapshotFault(partitionId))
                continue;

            if (resolver is null)
            {
                durable[i] = true;
                continue;
            }

            // Unchanged since this partition's last durable write — no mutation routed here, no bulk sweep, and
            // no routing change: the file already holds exactly this content, so the checkpoint may proceed
            // without scanning or rewriting anything. All three stamps are captured before the scan and recorded
            // only after a successful write, so a faulted write, a mutation racing the scan, or a range-map swap
            // racing the scan always leaves the partition due for a rewrite.
            long observedVersion = Math.Max(
                Interlocked.Read(ref allPartitionsVersion),
                partitionVersion.TryGetValue(partitionId, out long dirtyTick) ? dirtyTick : 0);
            long observedRouting = routingVersion?.Invoke() ?? 0;

            if (persistedVersion.TryGetValue(partitionId, out PersistedStamp last)
                && last.Version == observedVersion && last.RoutingVersion == observedRouting)
            {
                durable[i] = true;
                continue;
            }

            (toWrite ??= []).Add((i, new PersistedStamp(observedVersion, observedRouting)));
        }

        if (toWrite is null)
            return durable;

        try
        {
            // Entries stream straight into the temp files through one reused entry message, producing the same
            // bytes as serializing a whole GrpcImportCompletionReceiptsRequest whose routing/forget fields are
            // at their defaults: each entry is written length-delimited under the repeated field's tag.
            // Materializing one protobuf object per retained receipt plus one byte[] for the whole set made
            // every checkpoint's allocation proportional to the store size, which dominated the node's
            // allocation profile whenever the retained set was large.
            lock (fileLock)
            {
                using PartitionSnapshotFiles files = new(
                    snapshotDirectory, snapshotPrefix, toWrite.ConvertAll(item => partitionIds[item.Index]), LogSnapshotFailure);

                GrpcCompletionReceiptEntry entry = new();

                foreach (KeyValuePair<ReceiptKey, CompletionReceipt> receipt in receipts)
                {
                    if (files.OpenCount == 0)
                        break;

                    int owner = resolver!(receipt.Key.Key);

                    if (!files.Accepts(owner))
                        continue;

                    FillSnapshotEntry(entry, new CompletionReceiptRecord(
                        receipt.Key.TransactionId, receipt.Key.Key, receipt.Value.RecordAnchorKey, receipt.Value.Durability));
                    files.Write(owner, GrpcImportCompletionReceiptsRequest.ReceiptsFieldNumber, entry);
                }

                foreach ((int index, _) in toWrite)
                    durable[index] = files.Publish(partitionIds[index]);
            }

            foreach ((int index, PersistedStamp stamp) in toWrite)
            {
                if (durable[index])
                    persistedVersion[partitionIds[index]] = stamp;
            }
        }
        catch (Exception ex)
        {
            // The walk itself failed (a key that does not route on this node), before any file was published.
            LogSnapshotFailure(Path.Combine(snapshotDirectory, $"{snapshotPrefix}_p*.snapshot"), ex);
        }

        return durable;
    }

    private void LogSnapshotFailure(string path, Exception ex) =>
        logger?.LogError(ex, "Failed to persist completion-receipt snapshot to {Path}", path);

    // Sets every field of the reused snapshot entry, so the target may be a recycled message. A new proto
    // field must be set (or cleared) here too, or a recycled entry would leak the previous receipt's value.
    // Internal so a test can drive two consecutive fills through one entry and assert the reset.
    internal static void FillSnapshotEntry(GrpcCompletionReceiptEntry entry, CompletionReceiptRecord record)
    {
        entry.TransactionIdNode     = record.TransactionId.N;
        entry.TransactionIdPhysical = record.TransactionId.L;
        entry.TransactionIdCounter  = record.TransactionId.C;
        entry.Key                   = record.Key;
        entry.Durability            = (int)record.Durability;

        if (record.RecordAnchorKey is not null)
            entry.RecordAnchorKey = record.RecordAnchorKey;
        else
            entry.ClearRecordAnchorKey();
    }

    // Loads every per-partition snapshot present in the storage directory. A snapshot file that exists but
    // cannot be parsed is corruption the receipt set cannot silently recover from — a below-floor receipt may be
    // gone from the WAL — so it fails closed (throws) rather than starting empty and losing proof of a commit.
    private void LoadFromDisk()
    {
        if (snapshotDirectory is null || snapshotPrefix is null || !Directory.Exists(snapshotDirectory))
            return;

        string[] files;

        lock (fileLock)
            files = Directory.GetFiles(snapshotDirectory, $"{snapshotPrefix}_p*.snapshot");

        // Each file is decoded one receipt at a time straight off the file and recorded as it is read, rather than
        // read into one array and parsed into one message holding every receipt: a partition's receipt set can be
        // hundreds of thousands of entries under a busy durable workload. A failure part-way through leaves a
        // partial set, which is harmless: the constructor throws and the node refuses to start.
        foreach (string path in files)
        {
            try
            {
                lock (fileLock)
                {
                    using FileStream file = new(path, FileMode.Open, FileAccess.Read, FileShare.Read, 64 * 1024);

                    foreach (CompletionReceiptRecord receipt in ReadReceipts(file))
                        Record(receipt.TransactionId, receipt.Key, receipt.RecordAnchorKey, receipt.Durability);
                }
            }
            catch (Exception ex) when (ex is InvalidProtocolBufferException or InvalidDataException)
            {
                throw new InvalidDataException($"Corrupt completion-receipt snapshot {path}; refusing to start empty and lose proof of a commit", ex);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                throw new IOException($"Failed to read completion-receipt snapshot {path}; refusing to start with a possibly incomplete receipt set", ex);
            }
        }
    }

    /// <summary>
    /// Composite receipt key. String keys compare with ordinal semantics.
    ///
    /// <para>The key computes its hash once, when it is built, and keeps it: the map reads the hash to select a
    /// shard and the shard's map reads it again. The fields are laid out so that the stored hash adds no bytes
    /// to an entry.</para>
    /// </summary>
    private readonly struct ReceiptKey : IEquatable<ReceiptKey>
    {
        private readonly long transactionL;

        private readonly uint transactionC;

        private readonly int transactionN;

        private readonly int hash;

        public ReceiptKey(HLCTimestamp transactionId, string key)
        {
            transactionL = transactionId.L;
            transactionC = transactionId.C;
            transactionN = transactionId.N;
            Key = key;
            hash = TransactionKeyHash.Combine(key, transactionId);
        }

        public HLCTimestamp TransactionId => new(transactionN, transactionL, transactionC);

        public string Key { get; }

        public bool Equals(ReceiptKey other) =>
            hash == other.hash
            && transactionL == other.transactionL
            && transactionC == other.transactionC
            && transactionN == other.transactionN
            && string.Equals(Key, other.Key);

        public override bool Equals(object? obj) => obj is ReceiptKey other && Equals(other);

        public override int GetHashCode() => hash;
    }

    // The pair of stamps a partition's snapshot file was written under: the mutation tick it covered and the
    // routing stamp it routed with. A checkpoint skips the rewrite only when both still match.
    private readonly record struct PersistedStamp(long Version, long RoutingVersion);

    // KeyCounted and AnchorCounted say whether the estimate of this receipt includes the string of its key
    // and of its anchor. They fill the padding of the struct, so they add no bytes to an entry.
    private readonly record struct CompletionReceipt(
        string? RecordAnchorKey,
        KeyValueDurability Durability,
        bool KeyCounted = false,
        bool AnchorCounted = false);

    // A receipt decoded from a replicated batch, buffered until the batch's Forget flag is known so the
    // record-vs-remove action can be applied regardless of the flag's wire position.
    private readonly record struct PendingReceipt(
        HLCTimestamp TransactionId,
        string Key,
        string? RecordAnchorKey,
        KeyValueDurability Durability);
}

/// <summary>A transferable completion receipt: the full tuple used when routing receipts across split/merge.</summary>
public readonly record struct CompletionReceiptRecord(
    HLCTimestamp TransactionId,
    string Key,
    string? RecordAnchorKey,
    KeyValueDurability Durability);
