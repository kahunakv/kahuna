namespace Kahuna.Server.KeyValues.Transactions.Data;

/// <summary>
/// Whether any node holds the session of a transaction, as one node can tell by asking the others.
/// </summary>
internal enum SessionPresence
{
    /// <summary>The question was not asked to its end, because this node stops. It says nothing about the session.</summary>
    Unknown,

    /// <summary>A node holds the session.</summary>
    Present,

    /// <summary>Every node answered that it holds no session. A session is never created again, so the
    /// transaction has ended and this answer stays true.</summary>
    Absent,

    /// <summary>No node that answered holds the session, and at least one node gave no clear answer. That node can be
    /// dead, or it can be alive and hold the session.</summary>
    Unanswered
}

/// <summary>A node that gave no clear answer to the question whether it holds a session.</summary>
/// <param name="Endpoint">The endpoint of the node.</param>
/// <param name="Silent">True when the node gave no answer in time. False when the question failed at once, or when the
/// answer does not say whether the node holds the session.</param>
internal readonly record struct UnansweredPeer(string Endpoint, bool Silent);

/// <summary>The answer to the question which node holds the session of a transaction.</summary>
/// <param name="Presence">Whether a node holds the session.</param>
/// <param name="Unanswered">The nodes that gave no clear answer. Set for <see cref="SessionPresence.Unanswered"/> only.</param>
internal readonly record struct SessionLocation(SessionPresence Presence, List<UnansweredPeer>? Unanswered = null);
