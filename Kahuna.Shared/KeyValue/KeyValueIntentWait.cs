namespace Kahuna.Shared.KeyValue;

/// <summary>
/// Lets the first transactional latest read of a key wait for a live write intent of another transaction instead of
/// pinning the committed head below it.
///
/// <para>Without the wait, such a read pins the revision the other transaction is about to replace, so a later write
/// of the key by the reading transaction can commit only if the other transaction rolls back. With the wait, the
/// read parks on the server and runs again when the intent goes away (the holder commits, rolls back, or its lease
/// ends), and then pins the head it finds. No client poll is involved.</para>
///
/// <para>The wait applies only to a read with a transaction and no read timestamp, of a key the transaction has not
/// read or written before. Every case below answers exactly as a read without the wait does:</para>
/// <list type="bullet">
///   <item>the wait reaches <see cref="LimitMs"/> (the server also caps it);</item>
///   <item>too many reads already wait on the key or on the server's share of keys;</item>
///   <item><see cref="HoldsLocks"/> is true and the reading transaction is younger than the holder (wait-die: a
///   reader that holds a write intent or a lock could be waited on in turn, so the younger one does not wait).</item>
/// </list>
///
/// <para>A Shared or Exclusive range lock request on one key (<c>[k,k]</c>, both bounds inclusive) takes the same wait,
/// for a lock or a write of another transaction on that key. The requests that wait for a key get it in the order in
/// which they came, in one line with the batched writes that wait for it. A Shared request goes behind an Exclusive one
/// that came first. A request with <see cref="HoldsLocks"/> set never goes behind a waiting request: it waits only for
/// an actual holder, and only for one that is younger. When the wait ends without the lock, the answer is that of a
/// request without a wait. A request over a wider range does not wait.</para>
/// </summary>
/// <param name="LimitMs">Most milliseconds the read or the lock request waits. Zero or less turns the wait off.</param>
/// <param name="HoldsLocks">Whether the transaction already holds a write intent or a lock anywhere. The server cannot
/// see the transaction's other keys, so the caller states it. A wrong value costs only performance: true when false
/// gives up a wait the caller could take; false when true can make two transactions wait on each other until the
/// limit. Set it on every one of several lock requests that a transaction sends at the same time.</param>
public readonly record struct KeyValueIntentWait(int LimitMs, bool HoldsLocks)
{
    /// <summary>No wait: the read or the lock request behaves as it always did.</summary>
    public static KeyValueIntentWait None => default;

    /// <summary>True when the read or the lock request may wait.</summary>
    public bool IsEnabled => LimitMs > 0;
}
