namespace Kahuna.Server.KeyValues.Transactions.Data;

/// <summary>
/// Whether any node holds the session of a transaction, as one node can tell by asking the others.
/// </summary>
internal enum SessionPresence
{
    /// <summary>A node could not be asked or gave no clear answer, so a session can exist.</summary>
    Unknown,

    /// <summary>A node holds the session.</summary>
    Present,

    /// <summary>Every node answered that it holds no session. A session is never created again, so the
    /// transaction has ended and this answer stays true.</summary>
    Absent
}
