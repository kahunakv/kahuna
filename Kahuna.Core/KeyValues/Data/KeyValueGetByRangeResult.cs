
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Represents the result of a paginated range scan over key-value entries.
/// </summary>
/// <remarks>
/// Placement note: this type
/// lives here alongside <see cref="KeyValueGetByBucketResult"/> because it is server-internal.
/// The gRPC boundary uses proto-generated <c>GrpcGetByRangeResponse</c> / <c>GrpcGetByRangePageResponse</c>
/// for cross-node transport; <see cref="KeyValueGetByRangeResult"/> is never serialised directly
/// and does not need to be part of the shared client contract.
/// </remarks>
public sealed class KeyValueGetByRangeResult
{
    public KeyValueResponseType Type { get; }

    public List<(string, ReadOnlyKeyValueEntry)> Items { get; }

    /// <summary>
    /// Opaque cursor that encodes the resume position for the next page.
    /// Null when <see cref="HasMore"/> is false.
    /// </summary>
    public string? NextCursor { get; }

    /// <summary>
    /// True when the scan stopped before the end of the range: at the page limit, or after a number of keys that are
    /// not live. A page can have no items and more rows after it, so the end of a range is a page with
    /// <see cref="HasMore"/> false, and not a page with no items.
    /// </summary>
    public bool HasMore { get; }

    /// <summary>
    /// What the page cost the serving node (see <see cref="KeyValueScanObservation"/>). Null when it is
    /// unknown: a peer on an older build served the page, or the page never reached a scan handler (a
    /// refusal before dispatch). Null never means zero.
    /// </summary>
    public KeyValueScanObservation? Observation { get; internal set; }

    /// <summary>
    /// What kept the page from being served, on an answer that has to be retried. Null on every other answer, and
    /// when the node that answered cannot name it (see <see cref="KeyValueScanBlocker.Describe"/>).
    /// </summary>
    public KeyValueScanBlocker? Blocker { get; }

    public KeyValueGetByRangeResult(
        KeyValueResponseType type,
        List<(string, ReadOnlyKeyValueEntry)> items,
        string? nextCursor,
        bool hasMore,
        KeyValueScanObservation? observation = null,
        KeyValueScanBlocker? blocker = null)
    {
        Type = type;
        Items = items;
        NextCursor = nextCursor;
        HasMore = hasMore;
        Observation = observation;
        Blocker = blocker;
    }

    /// <summary>
    /// The key the next page starts strictly after: the last key this page consumed, which is a returned row or a key
    /// that is not live. Null when <see cref="HasMore"/> is false, and when the page names no such key.
    /// </summary>
    internal string? GetResumeKey()
    {
        if (!HasMore)
            return null;

        if (NextCursor is not null && KeyValueRangeCursor.TryDecode(NextCursor, out string lastKey, out _, out _, out _))
            return lastKey;

        return Items.Count > 0 ? Items[^1].Item1 : null;
    }
}
