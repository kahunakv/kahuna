namespace Kahuna.Server.KeyValues;

/// <summary>
/// Ambient mark for "the lock acquire being dispatched was registered on the session of its transaction". The
/// routed operation that registered the acquire enters the scope before it dispatches the call, and the request
/// builder copies the mark onto the actor request, so the intent records that its owner has a session
/// (<see cref="KeyValueWriteIntent.SessionRegistered"/>).
///
/// <para>It flows in-process like <see cref="YieldingIntentPolicyScope"/>. Across an inter-node hop the transport
/// copies the current value onto the wire request, and the receiving node enters the scope from that field before
/// it serves the forwarded call. Unset means false: a plain lock, a script transaction, and a request from a node
/// that does not send the field plant an intent without the mark.</para>
/// </summary>
internal static class SessionRegisteredScope
{
    private static readonly AsyncLocal<bool> current = new();

    /// <summary>Whether the current dispatch serves an acquire registered on its transaction's session.</summary>
    public static bool IsActive => current.Value;

    /// <summary>
    /// Enters a scope whose lock acquires carry the mark when <paramref name="registered"/> is true. Returns a
    /// scope that restores the previous value when disposed by the same async flow. A dispatch that already runs
    /// with the same value gets a scope that changes nothing, which saves the copy of the execution context.
    /// </summary>
    public static Scope Enter(bool registered = true)
    {
        bool previous = current.Value;

        if (previous == registered)
            return default;

        current.Value = registered;
        return new Scope(previous, true);
    }

    public readonly struct Scope(bool previous, bool active) : IDisposable
    {
        public void Dispose()
        {
            if (active)
                current.Value = previous;
        }
    }
}
