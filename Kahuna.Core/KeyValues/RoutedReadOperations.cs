using Kommander;
using Kommander.Diagnostics;
using Kommander.Time;

using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// The routing façade for key-value reads — get, exists, their many-key variants, and the write-intent probes.
///
/// A read that is part of an interactive transaction still registers on the coordinator, because the read
/// observation it produces belongs in the transaction's working set and is what a later validation checks.
/// Its completion follows the same contract as a lock or a write: a completion that does not land answers
/// <c>MustRetry</c> instead of the value, keeps the observation in the participant retry cache, and a same-id
/// retry recovers it — never a value handed back over a record left pending, which would stall every finalize
/// of the transaction on the drain. The unconfirmed variant deliberately skips the leadership confirmation and
/// is only for callers that can tolerate a stale answer.
/// </summary>
internal sealed class RoutedReadOperations
{

    private readonly KeyValuesRuntime runtime;

    private readonly OperationRegistrar registrar;

    private readonly TransactionReadFloors readFloors;

    internal RoutedReadOperations(KeyValuesRuntime runtime, OperationRegistrar registrar)
    {
        this.runtime = runtime;
        this.registrar = registrar;
        readFloors = new(runtime.Configuration.Clock, runtime.Configuration.MaxProbeBatchSize, ReadCommittedHead, ReadCommittedHeads);
    }

    /// <summary>The transactions whose reads this node holds to a floor, or whose reads it keeps for the node that does.</summary>
    internal int HeldReadFloors => readFloors.Count;

    /// <summary>Drops the read floor of a transaction this node committed or rolled back, or whose session ended here.</summary>
    internal void ForgetReadFloor(HLCTimestamp transactionId) => readFloors.Forget(transactionId);

    /// <summary>Starts holding the reads of a transaction this node started with a read floor.</summary>
    internal void TrackReadFloor(HLCTimestamp transactionId) => readFloors.Track(transactionId);

    /// <summary>
    /// Whether a registered read is held to its transaction's read floor: the transaction asked for one and the
    /// read is a latest read. A statement read and an as-of read name their own point in time.
    /// </summary>
    private bool HoldsToReadFloor(HLCTimestamp transactionId, HLCTimestamp readTimestamp) =>
        readTimestamp.IsNull() && readFloors.Tracks(transactionId);

    /// <summary>The committed head of a key as a read outside any transaction answers it.</summary>
    private async ValueTask<(KeyValueResponseType, long)> ReadCommittedHead(string key, KeyValueDurability durability, CancellationToken cancellationToken)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) =
            await locator.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, durability, cancellationToken);

        return (type, entry?.Revision ?? -1);
    }

    /// <summary>
    /// The committed heads of several keys of one key space, each answered as <see cref="ReadCommittedHead"/> answers
    /// it. A head read by another node comes back without its value: the floor compares revisions only, and an answer
    /// for a full batch of large values would not fit in one message between nodes.
    /// </summary>
    private Task<KeyValueProbeResult[]> ReadCommittedHeads(IReadOnlyList<string> keys, KeyValueDurability durability, CancellationToken cancellationToken) =>
        locator.LocateAndTryProbeMany(
            HLCTimestamp.Zero, HLCTimestamp.Zero, keys, KeyValueProbeLock.None, 0, durability, cancellationToken, omitRemoteValues: true);

    // Aliases matching the field names the moved bodies use, so those bodies stay byte-for-byte as they were.
    private IRaft raft => runtime.Raft;

    private ILogger<IKahuna> logger => runtime.Logger;

    private KeyValueLocator locator => runtime.Locator;

    private ParticipantOperationCache participantOperationCache => registrar.ParticipantOperationCache;

    private static RegistrationRouting ClassifyRegistration(HLCTimestamp transactionId, string coordinatorKey, TransactionOperationId operationId) =>
        OperationRegistrar.ClassifyRegistration(transactionId, coordinatorKey, operationId);

    private Task<CompletionAcknowledgement> CompleteRegisteredOperation<TResponse>(
        string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId,
        TResponse response, OperationCompletionPayload payload) where TResponse : notnull =>
        registrar.CompleteRegisteredOperation(coordinatorKey, transactionId, operationId, response, payload);

    private Task<bool> TryRecoverRegisteredRead(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId) =>
        registrar.TryRecoverRegisteredRead(coordinatorKey, transactionId, operationId);

    private Task AbandonRegisteredOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId) =>
        registrar.AbandonRegisteredOperation(coordinatorKey, transactionId, operationId);

    private ValueTask<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)> LocateAndBeginOperation(
        string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, CancellationToken cancellationToken, int itemCount = 0) =>
        registrar.LocateAndBeginOperation(coordinatorKey, transactionId, operationId, kind, payloadDigest, cancellationToken, itemCount);

    /// <summary>
    /// Locates the leader node for the given key and executes the TryGetValue request.
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="revision"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> LocateAndTryGetValue(
        HLCTimestamp transactionId,
        string key,
        long revision,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken,
        string coordinatorKey = "",
        TransactionOperationId operationId = default,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        KeyValueIntentWait intentWait = default
    )
    {
        if (ReservedKeys.IsReserved(key) || !KeyValueReadModeChecks.IsWellFormed(readMode, readTimestamp))
            return new((KeyValueResponseType.InvalidInput, null));

        RegistrationRouting routing = ClassifyRegistration(transactionId, coordinatorKey, operationId);
        if (routing is RegistrationRouting.Legacy)
            return TryGetValueDirect(transactionId, key, revision, readTimestamp, durability, readMode, intentWait, cancellationToken);
        if (routing is RegistrationRouting.Malformed)
            return new((KeyValueResponseType.InvalidInput, null));

        // A registered read always suspends on its registration, so its task is the one allocation it needs.
        return new(RegisterAndTryReadValue(OperationKind.Get, transactionId, coordinatorKey, operationId, key, revision, readTimestamp, durability, cancellationToken, readMode, intentWait));
    }

    /// <summary>
    /// A get outside any transaction session: no registration, no completion, just the located read. Stamped
    /// as a whole so the <c>direct</c> total series exists beside the <c>registered</c> one.
    /// <para>
    /// The located read usually completes on the calling thread (a leadership lease and a published head
    /// record), and then this path allocates nothing: the answer travels to the caller inside the
    /// <see cref="ValueTask{TResult}"/>. A read that suspended is finished by <see cref="AwaitDirectRead"/>.
    /// </para>
    /// </summary>
    private ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryGetValueDirect(
        HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, KeyValueReadMode readMode, KeyValueIntentWait intentWait, CancellationToken cancellationToken)
    {
        long start = ValueStopwatch.GetTimestamp();
        ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> read = locator.LocateAndTryGetValue(transactionId, key, revision, readTimestamp, durability, cancellationToken, readMode, intentWait);

        if (!read.IsCompletedSuccessfully)
            return AwaitDirectRead(read, start);

        (KeyValueResponseType, ReadOnlyKeyValueEntry?) result = read.Result;
        KeyValueReadMetrics.RecordTotal(start, ValueStopwatch.GetTimestamp(), registered: false);
        return new(result);
    }

    private static async ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> AwaitDirectRead(
        ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> read, long start)
    {
        (KeyValueResponseType, ReadOnlyKeyValueEntry?) result = await read;
        KeyValueReadMetrics.RecordTotal(start, ValueStopwatch.GetTimestamp(), registered: false);
        return result;
    }

    /// <summary>
    /// Whether a registered read at <paramref name="readTimestamp"/> records what it observed into the read set. A
    /// latest read always does. A statement read (<see cref="KeyValueReadMode.StatementSnapshot"/>) does too: it is
    /// one of the transaction's own reads, served at the statement's timestamp, and the revision it served is what
    /// commit validation compares against the head. Only a plain as-of read is pinned to a past state the
    /// transaction never depends on, so it records nothing.
    /// </summary>
    internal static bool RecordsReadObservation(HLCTimestamp readTimestamp, KeyValueReadMode readMode) =>
        readTimestamp.IsNull() || readMode == KeyValueReadMode.StatementSnapshot;

    /// <summary>
    /// The read floor of a read that another node sent here whole: what the sender asks for, and the floor state of
    /// this node that judged the read.
    /// </summary>
    private sealed class SenderFloor(ReadFloorClaim claim)
    {
        public ReadFloorClaim Claim { get; } = claim;

        /// <summary>Zero until a floor state judged the read.</summary>
        public long JudgedBy { get; set; }
    }

    /// <summary>
    /// Serves a registered read that another node sent here whole, because this node leads the coordinator partition
    /// and the key by the belief of the sender. The belief is not proof: each step finds its own leader, so a read that
    /// arrives at a node that leads one of the two only, or none, costs more calls and gives the same answer.
    /// </summary>
    internal async Task<RegisteredReadAnswer> RegisteredReadInbound(RegisteredRead read, CancellationToken cancellationToken)
    {
        if (read.Kind is not (OperationKind.Get or OperationKind.Exists)
            || ReservedKeys.IsReserved(read.Key)
            || !KeyValueReadModeChecks.IsWellFormed(read.ReadMode, read.ReadTimestamp)
            || ClassifyRegistration(read.TransactionId, read.CoordinatorKey, read.OperationId) is not RegistrationRouting.Registered)
            return new(KeyValueResponseType.InvalidInput, null, 0);

        SenderFloor floor = new(read.Floor);

        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RegisterAndTryReadValue(
            read.Kind, read.TransactionId, read.CoordinatorKey, read.OperationId, read.Key, read.Revision, read.ReadTimestamp,
            read.Durability, cancellationToken, read.ReadMode, read.IntentWait, floor);

        return new(type, entry, floor.JudgedBy);
    }

    /// <summary>
    /// Sends a registered read whole to <paramref name="owner"/>, which leads the coordinator partition and the key,
    /// and takes its answer into the read floor of the transaction.
    ///
    /// <para>The owner registers and completes the operation, so nothing is left to release here when the answer does
    /// not arrive. The read can have run then: a retry with the same id finds a completed operation, reads again and
    /// records nothing new.</para>
    /// </summary>
    private async Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> SendRegisteredRead(string owner, int partitionId, RegisteredRead read, CancellationToken cancellationToken)
    {
        long start = ValueStopwatch.GetTimestamp();

        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry, long judgedBy) = await locator.SendRegisteredRead(owner, partitionId, read, cancellationToken);

        if (read.Floor.Requested)
        {
            if (type == KeyValueResponseType.Aborted && judgedBy != 0)
                readFloors.Refuse(read.TransactionId);
            else if (AnswersCommittedState(type, entry)
                && !await readFloors.AdmitFromOwner(read.TransactionId, owner, judgedBy, Observe(read.Key, read.Durability, type, entry), cancellationToken))
                (type, entry) = (KeyValueResponseType.Aborted, null);
        }

        if (read.Kind == OperationKind.Get)
            KeyValueReadMetrics.RecordTotal(start, ValueStopwatch.GetTimestamp(), registered: true);

        return (type, entry);
    }

    /// <summary>
    /// Whether an answer shows the committed state of its key, which a read floor can judge. An answer from the
    /// transaction's own staged write, a value or an absence, does not: the committed head is still the one below
    /// that write.
    /// </summary>
    private static bool AnswersCommittedState(KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) =>
        type is KeyValueResponseType.Get or KeyValueResponseType.Exists or KeyValueResponseType.DoesNotExist
        && entry is not { IsOwnStagedWrite: true };

    private static TransactionReadFloors.Observation Observe(string key, KeyValueDurability durability, KeyValueResponseType type, ReadOnlyKeyValueEntry? entry)
    {
        bool exists = entry is not null && type is KeyValueResponseType.Get or KeyValueResponseType.Exists;
        return new(key, durability, exists, exists ? entry!.Revision : -1, entry?.HeadSeenTicks ?? 0, entry?.ServedTicks ?? 0);
    }

    /// <summary>
    /// Holds a read to the read floor of its transaction: a key new to the transaction is answered only if the keys it
    /// read before still have the revisions it read. False when the read must answer <c>Aborted</c>. A read that came
    /// from another node is held to the floor that its sender asks for.
    /// </summary>
    private ValueTask<bool> HoldToReadFloor(
        HLCTimestamp transactionId, string key, HLCTimestamp readTimestamp, KeyValueDurability durability,
        KeyValueResponseType type, ReadOnlyKeyValueEntry? entry, SenderFloor? sender, CancellationToken cancellationToken)
    {
        bool held = sender is null ? HoldsToReadFloor(transactionId, readTimestamp) : sender.Claim.Requested && readTimestamp.IsNull();

        if (!held || !AnswersCommittedState(type, entry))
            return new(true);

        TransactionReadFloors.Observation[] observed = [Observe(key, durability, type, entry)];

        return sender is null
            ? readFloors.Admit(transactionId, observed, cancellationToken)
            : HoldToSenderFloor(transactionId, observed, sender, cancellationToken);
    }

    private async ValueTask<bool> HoldToSenderFloor(
        HLCTimestamp transactionId, TransactionReadFloors.Observation[] observed, SenderFloor sender, CancellationToken cancellationToken)
    {
        (bool admitted, sender.JudgedBy) = await readFloors.AdmitForSender(transactionId, sender.Claim, observed, cancellationToken);
        return admitted;
    }

    /// <summary>
    /// Register-remote wrapper for a transaction-scoped read: registers the read for finalize fencing
    /// and records its <c>{exists, revision}</c> observation into the coordinator-owned read set. On a
    /// duplicate operation id the read is re-executed without re-folding: the first-recorded observation
    /// is authoritative for commit validation even if this re-execution returns a newer value. A completion
    /// that does not land answers <c>MustRetry</c>, and the same-id retry recovers it before re-reading.
    ///
    /// <para>When another node leads both the coordinator partition and the key, the read is sent there whole and none
    /// of these steps runs here (see <see cref="SendRegisteredRead"/>).</para>
    /// </summary>
    /// <param name="sender">The read floor of the node that sent the read here whole; null for a read of this node.</param>
    private async Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> RegisterAndTryReadValue(
        OperationKind kind, HLCTimestamp transactionId, string coordinatorKey, TransactionOperationId operationId, string key,
        long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken,
        KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default, SenderFloor? sender = null)
    {
        // A first attempt that read here and whose completion did not land left its result on this node, so its retry
        // must come here to complete it.
        if (sender is null
            && locator.FindSharedLeader(coordinatorKey, transactionId, key, out int keyPartition) is { } owner
            && !registrar.HoldsUnacknowledgedResult(transactionId, operationId))
        {
            ReadFloorClaim claim = default;

            // Only a latest read is held to the floor, so only a latest read must follow it.
            if (!readTimestamp.IsNull() || readFloors.MaySendTo(transactionId, owner, out claim))
                return await SendRegisteredRead(
                    owner,
                    keyPartition,
                    new(kind, transactionId, coordinatorKey, operationId, key, revision, readTimestamp, durability, readMode, intentWait, claim),
                    cancellationToken);
        }

        // The wait is not part of the digest: it changes when the read is answered, not what it reads.
        byte[] digest = OperationDigest.ForRead(kind, key, revision, readTimestamp, durability, readMode);

        long start = ValueStopwatch.GetTimestamp();

        (OperationRegistrationOutcome outcome, _, _, _, _, _) =
            await LocateAndBeginOperation(coordinatorKey, transactionId, operationId, kind, digest, cancellationToken);

        KeyValueReadMetrics.RecordRegister(start, ValueStopwatch.GetTimestamp());

        // Pending means an earlier attempt read but its completion did not land: re-drive it from the retry
        // cache, then re-read below as under an already-completed id.
        if (outcome == OperationRegistrationOutcome.AlreadyPending)
        {
            if (!await TryRecoverRegisteredRead(coordinatorKey, transactionId, operationId))
                return (KeyValueResponseType.MustRetry, null);

            outcome = OperationRegistrationOutcome.AlreadyCompleted;
        }

        switch (outcome)
        {
            case OperationRegistrationOutcome.RejectedCapacity:
                return (KeyValueResponseType.MustRetry, null);
            case OperationRegistrationOutcome.RejectedSessionBudget:
                return (KeyValueResponseType.Aborted, null);
            case OperationRegistrationOutcome.RejectedMutationLimit:
                return (KeyValueResponseType.TransactionMutationLimitReached, null);
            case OperationRegistrationOutcome.RejectedSessionClosed:
                return (KeyValueResponseType.Aborted, null);
            case OperationRegistrationOutcome.RejectedDuplicate:
                return (KeyValueResponseType.Errored, null);
        }

        KeyValueResponseType type;
        ReadOnlyKeyValueEntry? entry;
        bool admitted;

        // This frame is the registration's only completer, so a throw from the work must release it. The check of
        // the read floor is part of the work: it reads keys on other nodes.
        try
        {
            (type, entry) = kind == OperationKind.Exists
                ? await locator.LocateAndTryExistsValue(transactionId, key, revision, readTimestamp, durability, cancellationToken)
                : await locator.LocateAndTryGetValue(transactionId, key, revision, readTimestamp, durability, cancellationToken, readMode, intentWait);

            // A re-read under a known id is judged too. The answer of the first attempt can be lost after the floor
            // refused it, or after the floor took a key that the sender of the read does not know of.
            admitted = await HoldToReadFloor(transactionId, key, readTimestamp, durability, type, entry, sender, cancellationToken);
        }
        catch
        {
            // A re-read under an already-completed id holds no pending registration; only a fresh one does.
            if (outcome == OperationRegistrationOutcome.New)
                await AbandonRegisteredOperation(coordinatorKey, transactionId, operationId);
            throw;
        }

        // A re-read under an already-completed id re-executes without re-folding:
        // the first-recorded observation is authoritative for commit validation.
        if (outcome != OperationRegistrationOutcome.New)
            return admitted ? (type, entry) : (KeyValueResponseType.Aborted, null);

        bool exists = entry is not null && type is KeyValueResponseType.Get or KeyValueResponseType.Exists;

        // The observation of a read that the floor refused is folded too, so the commit of the transaction is
        // refused as well.
        //
        // A plain as-of read is pinned to a past timestamp: it owns no live transactional MVCC entry and so
        // contributes no read dependency to validate at commit. It still completes for finalize fencing and
        // idempotent replay, but records no observation into the read set. A latest read and a statement read
        // record the revision they served (see RecordsReadObservation). Every read shape reports its read
        // dependency, so the transaction commits after the commit of the value it was served.
        OperationCompletionPayload payload = OperationCompletionPayloadPool.Rent();
        payload.Read = RecordsReadObservation(readTimestamp, readMode)
            ? new KeyValueTransactionReadKey { Key = key, Durability = durability, Exists = exists, Revision = ReadObservationRevision.Of(exists, entry) }
            : null;
        payload.ReadDependency = ReadDependencies.Of(readTimestamp, exists ? entry : null);
        payload.Durability = durability;
        payload.CachedType = type;
        payload.CachedRevision = exists ? entry!.Revision : 0;
        payload.CachedTimestamp = exists ? entry!.LastModified : HLCTimestamp.Zero;

        // Owns the shell from here: recycled on an acknowledged fold, retained in the retry cache otherwise.
        // A completion that did not land must not hand the value back over a still-pending record.
        long completeStart = ValueStopwatch.GetTimestamp();
        bool completed = await CompleteRegisteredOperation(coordinatorKey, transactionId, operationId, type, payload);
        long end = ValueStopwatch.GetTimestamp();

        if (kind == OperationKind.Get)
        {
            KeyValueReadMetrics.RecordComplete(completeStart, end);

            // The node that sent the read here records the whole of it.
            if (sender is null)
                KeyValueReadMetrics.RecordTotal(start, end, registered: true);
        }

        if (!completed)
            return (KeyValueResponseType.MustRetry, null);

        if (!admitted)
            return (KeyValueResponseType.Aborted, null);

        return (type, entry);
    }
    
    /// <summary>
    /// Locates the leader node for the given key and executes the TryExistsValue request.
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="revision"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> LocateAndTryExistsValue(
        HLCTimestamp transactionId,
        string key,
        long revision,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken,
        string coordinatorKey = "",
        TransactionOperationId operationId = default
    )
    {
        if (ReservedKeys.IsReserved(key))
            return Task.FromResult((KeyValueResponseType.InvalidInput, (ReadOnlyKeyValueEntry?)null));

        RegistrationRouting routing = ClassifyRegistration(transactionId, coordinatorKey, operationId);
        if (routing is RegistrationRouting.Legacy)
            return locator.LocateAndTryExistsValue(transactionId, key, revision, readTimestamp, durability, cancellationToken);
        if (routing is RegistrationRouting.Malformed)
            return Task.FromResult((KeyValueResponseType.InvalidInput, (ReadOnlyKeyValueEntry?)null));

        return RegisterAndTryReadValue(OperationKind.Exists, transactionId, coordinatorKey, operationId, key, revision, readTimestamp, durability, cancellationToken);
    }

    public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryExistsManyValues(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        CancellationToken cancellationToken,
        string coordinatorKey = "",
        TransactionOperationId operationId = default,
        HLCTimestamp lockOwnerId = default
    )
    {
        RegistrationRouting routing = ClassifyRegistration(transactionId, coordinatorKey, operationId);
        if (routing is RegistrationRouting.Legacy)
            return locator.LocateAndTryExistsManyValues(transactionId, readTimestamp, keys, cancellationToken, lockOwnerId);
        if (routing is RegistrationRouting.Malformed)
            return Task.FromResult(BuildManyReadRejection(keys, KeyValueResponseType.InvalidInput));

        return RegisterAndTryReadManyValues(OperationKind.ExistsMany, transactionId, coordinatorKey, operationId, readTimestamp, keys, cancellationToken);
    }

    /// <summary>
    /// Staged-base variant of <see cref="LocateAndTryExistsManyValues"/> — see
    /// <see cref="KeyValueLocator.LocateAndTryExistsManyValuesUnconfirmed"/> for the leadership
    /// contract that makes the unconfirmed local read safe for the commit-time write-side
    /// compare-and-set and for no other caller. Never registers the reads: the probe is a commit
    /// guard, not part of any transaction's read set.
    /// </summary>
    public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryExistsManyValuesUnconfirmed(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        CancellationToken cancellationToken
    )
    {
        return locator.LocateAndTryExistsManyValuesUnconfirmed(transactionId, readTimestamp, keys, cancellationToken);
    }

    /// <summary>
    /// Serves a probe already grouped to this node, confirming the leadership of every partition its keys route
    /// to first; see <see cref="KeyValueLocator.TryCheckManyWriteIntentsConfirmedLocally"/>.
    /// </summary>
    public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> TryCheckManyWriteIntentValuesConfirmed(
        HLCTimestamp transactionId,
        List<KeyValueConflictProbe> keys,
        CancellationToken cancellationToken
    )
    {
        return locator.TryCheckManyWriteIntentsConfirmedLocally(transactionId, keys, cancellationToken);
    }

    /// <summary>
    /// Staged-base variant of <see cref="LocateAndTryCheckManyWriteIntents"/> — see
    /// <see cref="KeyValueLocator.LocateAndTryCheckManyWriteIntentsUnconfirmed"/> for the leadership
    /// contract that makes the unconfirmed local probe safe for the commit-time write-side
    /// compare-and-set and for no other caller. Never registers anything: the probe is a commit
    /// guard, not part of any transaction's read set.
    /// </summary>
    public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> LocateAndTryCheckManyWriteIntentsUnconfirmed(
        HLCTimestamp transactionId,
        List<KeyValueConflictProbe> keys,
        CancellationToken cancellationToken
    )
    {
        return locator.LocateAndTryCheckManyWriteIntentsUnconfirmed(transactionId, keys, cancellationToken);
    }

    public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryGetManyValues(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        CancellationToken cancellationToken,
        string coordinatorKey = "",
        TransactionOperationId operationId = default
    )
    {
        RegistrationRouting routing = ClassifyRegistration(transactionId, coordinatorKey, operationId);
        if (routing is RegistrationRouting.Legacy)
            return locator.LocateAndTryGetManyValues(transactionId, readTimestamp, keys, cancellationToken);
        if (routing is RegistrationRouting.Malformed)
            return Task.FromResult(BuildManyReadRejection(keys, KeyValueResponseType.InvalidInput));

        return RegisterAndTryReadManyValues(OperationKind.GetMany, transactionId, coordinatorKey, operationId, readTimestamp, keys, cancellationToken);
    }

    /// <summary>
    /// Locates and runs a batched probe: many keys of one key space, each answered as a single get of it is, and
    /// with <see cref="KeyValueProbeLock.Shared"/> each under a Shared <c>[k,k]</c> range lock taken in the same actor
    /// turn as its read (see <see cref="Handlers.TryProbeManyHandler"/>). Returns one result per key, in input order.
    /// A transaction-scoped probe registers as one coordinator operation; see <see cref="RegisterAndTryProbeMany"/>.
    /// </summary>
    public Task<KeyValueProbeResult[]> LocateAndTryProbeMany(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        IReadOnlyList<string> keys,
        KeyValueProbeLock lockMode,
        int expiresMs,
        KeyValueDurability durability,
        CancellationToken cancellationToken,
        string coordinatorKey = "",
        TransactionOperationId operationId = default,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        KeyValueIntentWait intentWait = default
    )
    {
        if (!KeyValueReadModeChecks.IsWellFormed(readMode, readTimestamp))
            return Task.FromResult(BuildProbeRejection(keys.Count, KeyValueResponseType.InvalidInput));

        RegistrationRouting routing = ClassifyRegistration(transactionId, coordinatorKey, operationId);
        if (routing is RegistrationRouting.Legacy)
            return locator.LocateAndTryProbeMany(transactionId, readTimestamp, keys, lockMode, expiresMs, durability, cancellationToken, readMode, intentWait);

        // The re-entry-only mode is the replay a registered probe derives for itself; a caller never asks for it.
        if (routing is RegistrationRouting.Malformed || lockMode == KeyValueProbeLock.SharedReentryOnly)
            return Task.FromResult(BuildProbeRejection(keys.Count, KeyValueResponseType.InvalidInput));

        return RegisterAndTryProbeMany(transactionId, coordinatorKey, operationId, readTimestamp, keys, lockMode, expiresMs, durability, readMode, intentWait, cancellationToken);
    }

    private static KeyValueProbeResult[] BuildProbeRejection(int count, KeyValueResponseType type)
    {
        KeyValueProbeResult[] rejected = new KeyValueProbeResult[count];
        Array.Fill(rejected, KeyValueProbeResult.MustRetry with { Type = type });
        return rejected;
    }

    /// <summary>
    /// Registers a batched probe as one coordinator operation. On completion it folds the latest reads' confirmed
    /// observations into the read set, exactly as a batch get does, and every Shared <c>[k,k]</c> lock it took into
    /// the held range-lock set with the leaderships they were granted under, so commit validates the reads and
    /// finalize releases the locks.
    ///
    /// <para>A same-id replay re-reads without folding again, as every read replay does. A replay that locks never
    /// takes a lock: the completed operation recorded the locks it took, so the replay only renews the ones this
    /// transaction still holds and reads those keys, and answers <c>MustRetry</c> for the others (see
    /// <see cref="KeyValueProbeLock.SharedReentryOnly"/>). A lock taken by a replay would be held by the actor but
    /// unknown to the coordinator, so no finalize would release it.</para>
    ///
    /// <para>A completion that does not land answers <c>MustRetry</c> for every key, keeping each key's lock flag so
    /// the caller can still release what it holds, and the same-id retry recovers the completion before it re-reads.
    /// A completion with no confirmed observation and no lock cancels the registration, so a same-id retry registers
    /// anew.</para>
    /// </summary>
    private async Task<KeyValueProbeResult[]> RegisterAndTryProbeMany(
        HLCTimestamp transactionId, string coordinatorKey, TransactionOperationId operationId,
        HLCTimestamp readTimestamp, IReadOnlyList<string> keys, KeyValueProbeLock lockMode, int expiresMs,
        KeyValueDurability durability, KeyValueReadMode readMode, KeyValueIntentWait intentWait, CancellationToken cancellationToken)
    {
        byte[] digest = OperationDigest.ForProbeMany(keys, readTimestamp, lockMode, expiresMs, durability, readMode);

        (OperationRegistrationOutcome outcome, _, _, _, _, TransactionConflictPolicy sessionPolicy) =
            await LocateAndBeginOperation(coordinatorKey, transactionId, operationId, OperationKind.ProbeMany, digest, cancellationToken, lockMode != KeyValueProbeLock.None ? keys.Count : 0);

        if (outcome == OperationRegistrationOutcome.AlreadyPending)
        {
            if (!await TryRecoverRegisteredRead(coordinatorKey, transactionId, operationId))
                return BuildProbeRejection(keys.Count, KeyValueResponseType.MustRetry);

            outcome = OperationRegistrationOutcome.AlreadyCompleted;
        }

        switch (outcome)
        {
            case OperationRegistrationOutcome.RejectedCapacity:
                return BuildProbeRejection(keys.Count, KeyValueResponseType.MustRetry);
            case OperationRegistrationOutcome.RejectedSessionBudget:
                return BuildProbeRejection(keys.Count, KeyValueResponseType.Aborted);
            case OperationRegistrationOutcome.RejectedMutationLimit:
                return BuildProbeRejection(keys.Count, KeyValueResponseType.TransactionMutationLimitReached);
            case OperationRegistrationOutcome.RejectedSessionClosed:
                return BuildProbeRejection(keys.Count, KeyValueResponseType.Aborted);
            case OperationRegistrationOutcome.RejectedDuplicate:
                return BuildProbeRejection(keys.Count, KeyValueResponseType.Errored);
        }

        bool locking = lockMode == KeyValueProbeLock.Shared;

        // A yielding transaction may not hold a range lock: the rule a single range-lock acquire applies.
        if (locking && outcome == OperationRegistrationOutcome.New && sessionPolicy == TransactionConflictPolicy.Yield)
        {
            OperationCompletionPayload rejectPayload = OperationCompletionPayloadPool.Rent();
            rejectPayload.CachedType = KeyValueResponseType.Errored;
            await CompleteRegisteredOperation(coordinatorKey, transactionId, operationId, KeyValueResponseType.Errored, rejectPayload);
            logger.LogYieldingPredicateLockRejected("range", KeyValueKeySpace.OfKey(keys[0]) ?? keys[0], transactionId);
            return BuildProbeRejection(keys.Count, KeyValueResponseType.Errored);
        }

        KeyValueProbeLock effectiveLock = locking && outcome != OperationRegistrationOutcome.New
            ? KeyValueProbeLock.SharedReentryOnly
            : lockMode;

        KeyValueProbeResult[] results;
        LockGrantCapture grants;

        // This frame is the registration's only completer, so a throw from the work must release it.
        try
        {
            using (LockGrantScope.Begin(out grants))
                results = await locator.LocateAndTryProbeMany(transactionId, readTimestamp, keys, effectiveLock, expiresMs, durability, cancellationToken, readMode, intentWait);
        }
        catch
        {
            if (outcome == OperationRegistrationOutcome.New)
                await AbandonRegisteredOperation(coordinatorKey, transactionId, operationId);
            throw;
        }

        // A replay re-executes without re-folding: the first-recorded observations and locks are authoritative.
        if (outcome != OperationRegistrationOutcome.New)
            return results;

        List<KeyValueTransactionReadKey>? observations = null;
        List<(RangeLockKey Range, RangeLockMode Mode)>? acquired = null;
        string keySpace = KeyValueKeySpace.OfKey(keys[0]) ?? keys[0];
        bool foldsReads = RecordsReadObservation(readTimestamp, readMode);
        HLCTimestamp readDependency = readTimestamp;

        for (int i = 0; i < results.Length; i++)
        {
            KeyValueProbeResult result = results[i];

            if (result.Locked)
                (acquired ??= []).Add((new RangeLockKey(keySpace, keys[i], true, keys[i], true, durability), RangeLockMode.Shared));

            if (result.Type == KeyValueResponseType.Get)
                readDependency = ReadDependencies.Max(readDependency, result.Entry);

            // A plain as-of read owns no live transactional MVCC entry, so it records no observation; a latest read
            // and a statement read do (see RecordsReadObservation). Only confirmed answers fold, by the allow-list a
            // batch get uses: any other type means the key's state is unknown.
            if (!foldsReads || result.Type is not (KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist))
                continue;

            bool exists = result.Entry is not null && result.Type == KeyValueResponseType.Get;
            (observations ??= new(results.Length)).Add(new KeyValueTransactionReadKey
            {
                Key = keys[i],
                Durability = durability,
                Exists = exists,
                Revision = ReadObservationRevision.Of(exists, result.Entry)
            });
        }

        // A folding probe that neither confirmed a read nor took a lock has no effect: cancel the registration so a
        // same-id retry registers as new (the transient-cancel path of a batch get) and can still fold. A lock is an
        // effect even when every read on it waited, so it always completes.
        KeyValueResponseType cachedType = foldsReads && observations is null && acquired is null
            ? KeyValueResponseType.MustRetry
            : KeyValueResponseType.Get;

        // Hold the probe to the transaction's read floor, as a single read is (see RegisterAndTryReadValue).
        bool admitted = true;

        if (HoldsToReadFloor(transactionId, readTimestamp) && observations is not null)
        {
            List<TransactionReadFloors.Observation> observed = new(observations.Count);

            for (int i = 0; i < results.Length; i++)
            {
                KeyValueProbeResult result = results[i];

                if (result.Type is not (KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist)
                    || result.Entry is { IsOwnStagedWrite: true })
                    continue;

                bool exists = result.Entry is not null && result.Type == KeyValueResponseType.Get;
                observed.Add(new(keys[i], durability, exists, exists ? result.Entry!.Revision : -1, result.Entry?.HeadSeenTicks ?? 0, result.Entry?.ServedTicks ?? 0));
            }

            admitted = await readFloors.Admit(transactionId, observed, cancellationToken);
        }

        OperationCompletionPayload payload = OperationCompletionPayloadPool.Rent();
        payload.ReadObservations = observations;
        payload.ReadDependency = readDependency;
        payload.AcquiredRangeLocks = acquired;
        payload.LockExpiresMs = acquired is null ? 0 : expiresMs;
        payload.LockGrantTerms = acquired is null ? null : grants.Take();
        payload.Durability = durability;
        payload.CachedType = cachedType;

        if (!await CompleteRegisteredOperation(coordinatorKey, transactionId, operationId, cachedType, payload))
        {
            for (int i = 0; i < results.Length; i++)
                results[i] = KeyValueProbeResult.MustRetry with { Locked = results[i].Locked };
        }
        else if (!admitted)
        {
            for (int i = 0; i < results.Length; i++)
                results[i] = new KeyValueProbeResult(KeyValueResponseType.Aborted, null, HLCTimestamp.Zero, results[i].Locked);
        }

        return results;
    }

    /// <summary>
    /// Builds a uniform per-key result list for a batch read that never reached the leaders (malformed
    /// registration, capacity/session rejection). One tuple per requested key carries the shared
    /// <paramref name="type"/> and the key's declared durability so callers see the same shape a real fan-out
    /// would return.
    /// </summary>
    private static List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)> BuildManyReadRejection(
        List<(string key, long revision, KeyValueDurability durability)> keys, KeyValueResponseType type)
    {
        List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)> rejected = new(keys.Count);
        foreach ((string key, _, KeyValueDurability durability) in keys)
            rejected.Add((type, key, durability, null));
        return rejected;
    }

    /// <summary>
    /// Registers a batch point read (GetMany/ExistsMany) as a single coordinator operation so every key it
    /// observes becomes a read dependency of the transaction: an optimistic commit validates them and aborts if
    /// any changed after the read. Mirrors <see cref="RegisterAndTryReadValue"/> but folds one observation per
    /// returned key into <see cref="OperationCompletionPayload.ReadObservations"/>. A snapshot read (pinned read
    /// timestamp) owns no live transactional MVCC and so records no observations, but still registers for
    /// finalize fencing and idempotent replay. A completion that does not land answers <c>MustRetry</c> for
    /// every key, and the same-id retry recovers it before re-reading.
    /// </summary>
    private async Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> RegisterAndTryReadManyValues(
        OperationKind kind, HLCTimestamp transactionId, string coordinatorKey, TransactionOperationId operationId,
        HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys,
        CancellationToken cancellationToken)
    {
        byte[] digest = kind == OperationKind.ExistsMany
            ? OperationDigest.ForExistsMany(keys, readTimestamp)
            : OperationDigest.ForGetMany(keys, readTimestamp);

        (OperationRegistrationOutcome outcome, _, _, _, _, _) =
            await LocateAndBeginOperation(coordinatorKey, transactionId, operationId, kind, digest, cancellationToken);

        // Pending means an earlier attempt read but its completion did not land: re-drive it from the retry
        // cache, then re-read below as under an already-completed id.
        if (outcome == OperationRegistrationOutcome.AlreadyPending)
        {
            if (!await TryRecoverRegisteredRead(coordinatorKey, transactionId, operationId))
                return BuildManyReadRejection(keys, KeyValueResponseType.MustRetry);

            outcome = OperationRegistrationOutcome.AlreadyCompleted;
        }

        switch (outcome)
        {
            case OperationRegistrationOutcome.RejectedCapacity:
                return BuildManyReadRejection(keys, KeyValueResponseType.MustRetry);
            case OperationRegistrationOutcome.RejectedSessionBudget:
                return BuildManyReadRejection(keys, KeyValueResponseType.Aborted);
            case OperationRegistrationOutcome.RejectedMutationLimit:
                return BuildManyReadRejection(keys, KeyValueResponseType.TransactionMutationLimitReached);
            case OperationRegistrationOutcome.RejectedSessionClosed:
                return BuildManyReadRejection(keys, KeyValueResponseType.Aborted);
            case OperationRegistrationOutcome.RejectedDuplicate:
                return BuildManyReadRejection(keys, KeyValueResponseType.Errored);
        }

        List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)> result;

        // This frame is the registration's only completer, so a throw from the work must release it.
        try
        {
            result = kind == OperationKind.ExistsMany
                ? await locator.LocateAndTryExistsManyValues(transactionId, readTimestamp, keys, cancellationToken)
                : await locator.LocateAndTryGetManyValues(transactionId, readTimestamp, keys, cancellationToken);
        }
        catch
        {
            // A re-read under an already-completed id holds no pending registration; only a fresh one does.
            if (outcome == OperationRegistrationOutcome.New)
                await AbandonRegisteredOperation(coordinatorKey, transactionId, operationId);
            throw;
        }

        // A re-read under an already-completed id re-executes without re-folding:
        // the first-recorded observations are authoritative for commit validation.
        if (outcome != OperationRegistrationOutcome.New)
            return result;

        // A snapshot read is pinned to a past timestamp: it owns no live transactional MVCC entry and so
        // contributes no read dependency to validate at commit. It still completes for finalize fencing and
        // idempotent replay, but records no observation into the read set.
        List<KeyValueTransactionReadKey>? observations = null;
        KeyValueResponseType batchCachedType = kind == OperationKind.ExistsMany ? KeyValueResponseType.Exists : KeyValueResponseType.Get;

        if (readTimestamp.IsNull())
        {
            // Fold only confirmed per-key responses: Get (present), Exists (present, exists-check), and
            // DoesNotExist (confirmed absent). Every other type — transients (MustRetry/WaitingForReplication),
            // Errored (dropped actor response), InvalidInput (malformed key) — means the key's state is
            // unknown, not "absent". Folding a non-confirmed result as absent manufactures a false "missing"
            // observation that conflicts with a retry confirming the key present, aborting an otherwise
            // conflict-free optimistic commit. An allowlist (not a transient denylist) stays correct if a
            // future read path introduces another non-confirmed response type.
            observations = new(result.Count);
            bool anyConfirmed = false;

            foreach ((KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry) in result)
            {
                if (type is not (KeyValueResponseType.Get or KeyValueResponseType.Exists or KeyValueResponseType.DoesNotExist))
                    continue;  // state unknown (transient/errored/invalid), not "absent" — exclude from read set

                anyConfirmed = true;
                bool exists = entry is not null && type is KeyValueResponseType.Get or KeyValueResponseType.Exists;
                observations.Add(new KeyValueTransactionReadKey
                {
                    Key = key,
                    Durability = durability,
                    Exists = exists,
                    Revision = ReadObservationRevision.Of(exists, entry)
                });
            }

            // An all-transient latest batch has no confirmed observations: cancel the registration so a
            // same-id retry re-registers as New (mirrors the point/write transient-cancel path).
            if (!anyConfirmed)
            {
                observations = null;
                batchCachedType = KeyValueResponseType.MustRetry;
            }
        }

        HLCTimestamp readDependency = readTimestamp;

        foreach ((KeyValueResponseType type, _, _, ReadOnlyKeyValueEntry? entry) in result)
        {
            if (type is KeyValueResponseType.Get or KeyValueResponseType.Exists)
                readDependency = ReadDependencies.Max(readDependency, entry);
        }

        OperationCompletionPayload payload = OperationCompletionPayloadPool.Rent();
        payload.ReadObservations = observations;
        payload.ReadDependency = readDependency;
        payload.Durability = keys.Count > 0 ? keys[0].durability : KeyValueDurability.Persistent;
        payload.CachedType = batchCachedType;

        // Owns the shell from here: recycled on an acknowledged fold, retained in the retry cache otherwise.
        // A completion that did not land must not hand the values back over a still-pending record.
        if (!await CompleteRegisteredOperation(coordinatorKey, transactionId, operationId, batchCachedType, payload))
            return BuildManyReadRejection(keys, KeyValueResponseType.MustRetry);

        return result;
    }
    
    /// <summary>
    /// Probes a whole read set for concurrent write intents in one pass, grouped by the node owning each key.
    /// Returns one result per requested key; see <see cref="KeyValueLocator.LocateAndTryCheckManyWriteIntents"/>
    /// for the coverage contract callers rely on.
    /// </summary>
    public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> LocateAndTryCheckManyWriteIntents(
        HLCTimestamp transactionId,
        List<KeyValueConflictProbe> keys,
        CancellationToken cancellationToken
    )
    {
        return locator.LocateAndTryCheckManyWriteIntents(transactionId, keys, cancellationToken);
    }

    /// <summary>
    /// Locates the leader node for the given key and checks whether a live write intent from another
    /// transaction exists. Used at commit time by optimistic transactions as a write-skew guard.
    /// </summary>
    public Task<KeyValueResponseType> LocateAndTryCheckWriteIntent(
        HLCTimestamp transactionId,
        string key,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        return locator.LocateAndTryCheckWriteIntent(transactionId, key, durability, cancellationToken);
    }
}
