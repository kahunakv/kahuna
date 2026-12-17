
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions.Data;

/// <summary>
/// One interactive session that this node holds, as <see cref="IKahuna.GetLocalTransactionSessions"/> reports it.
/// A snapshot for diagnostics: the session can end or be renewed right after it is taken.
///
/// <para>The session lives on the node that led its coordinator partition when it started, which is often not the
/// node whose caller started it (<see cref="ClientNode"/>). A session whose <see cref="MsSinceClientContact"/> grows
/// past its renewal interval has lost its caller; the reaper ends it once that reaches <see cref="ClientLeaseMs"/>.
/// A caller such as a database server lists these so an operator can see, and end, a transaction whose client node
/// is gone.</para>
/// </summary>
/// <param name="TransactionId">The session's transaction id.</param>
/// <param name="CoordinatorKey">The key the session is routed by; with <paramref name="TransactionId"/> it makes the
/// handle that a commit or a rollback needs.</param>
/// <param name="ClientNode">The endpoint of the node whose caller started the session, or null when the starting
/// node did not send it.</param>
/// <param name="TimeoutMs">The session timeout after the server clamp.</param>
/// <param name="ClientLeaseMs">The client lease after the clamp; zero when the session has none.</param>
/// <param name="MsSinceClientContact">Milliseconds since the start, the last renewal, or the last operation of the
/// session, whichever is latest.</param>
/// <param name="AcceptingOperations">True while the session is open to new operations; false once a commit, a
/// rollback or the reaper began to end it.</param>
public sealed record TransactionSessionInfo(
    HLCTimestamp TransactionId,
    string CoordinatorKey,
    string? ClientNode,
    int TimeoutMs,
    int ClientLeaseMs,
    long MsSinceClientContact,
    bool AcceptingOperations);
