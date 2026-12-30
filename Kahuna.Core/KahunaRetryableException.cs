
namespace Kahuna.Server;

/// <summary>
/// Ends a transaction for a cause that is not a conflict on its data and that a new run can outlive, such as a key
/// lock that another transaction holds. Nothing of the transaction is committed when it is thrown. The transaction
/// answers <see cref="Kahuna.Shared.KeyValue.KeyValueResponseType.MustRetry"/> with the message as its reason, where
/// <see cref="KahunaAbortedException"/> answers <see cref="Kahuna.Shared.KeyValue.KeyValueResponseType.Aborted"/>.
/// </summary>
public class KahunaRetryableException : KahunaServerException
{
    public KahunaRetryableException(string message) : base(message)
    {
    }
}
