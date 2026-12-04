namespace Kahuna.Server.KeyValues.Data;

/// <summary>
/// One node's apply state for one partition, as the key-value subsystem sees it: the highest kv log
/// id it applied, the committed heads its ledger slice holds for the partition, and the live prepared
/// intents it holds. Two replicas at the same applied log id must hold the same committed heads — the
/// ledger is a pure function of the log — so a difference at equal ids is a divergence of one replica's
/// apply stream, which is otherwise silent in operation and visible only in hindsight.
///
/// <para>The counts alone miss a slice that holds one key at a different revision. The digests cover
/// that case: each is a sum of one term for each element, which is the same on every replica that holds
/// the same elements (see <c>ApplyFingerprintDigest</c>). A node of an older build sends no digests, and
/// <see cref="HasDigests"/> is then false.</para>
/// </summary>
/// <param name="AppliedLogId">Highest kv log id applied on the node for the partition; 0 when nothing applied yet.</param>
/// <param name="CommittedHeads">Keys held by the node's committed-head ledger slice for the partition.</param>
/// <param name="LiveIntents">Live prepared intents the node holds for the partition.</param>
/// <param name="HeadDigest">Digest of the (key, revision) pairs of the committed heads.</param>
/// <param name="HeadRevisionTotal">Sum of the revisions of the committed heads.</param>
/// <param name="IntentDigest">Digest of the key, the transaction attempt and the staged revision of the live intents.</param>
/// <param name="HasDigests">Whether the node computed the three values above.</param>
public readonly record struct KeyValueApplyFingerprint(
    long AppliedLogId,
    long CommittedHeads,
    long LiveIntents,
    ulong HeadDigest = 0,
    long HeadRevisionTotal = 0,
    ulong IntentDigest = 0,
    bool HasDigests = false);
