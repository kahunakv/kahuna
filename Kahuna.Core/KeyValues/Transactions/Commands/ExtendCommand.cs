
using Kahuna.Shared.KeyValue;
using Kahuna.Server.ScriptParser;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions.Commands;

/// <summary>
/// Represents a command that handles the ability to extend the expiry time of a key-value pair.
/// </summary>
internal sealed class ExtendCommand : BaseCommand
{
    public static async Task<KeyValueTransactionResult> Execute(
        KeyValuesManager manager,
        ScriptTransactionContext context,
        NodeAst ast,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (ast.leftAst is null)
            throw new KahunaScriptException("Invalid key", ast.yyline);
        
        if (ast.leftAst.yytext is null)
            throw new KahunaScriptException("Invalid key", ast.yyline);
        
        string keyName = GetKeyName(context, ast.leftAst);
        
        if (context.Locking == KeyValueTransactionLocking.Optimistic)
        {
            context.LocksAcquired ??= [];
            context.LocksAcquired.Add((keyName, durability));
        }
        
        int expiresMs = 0;
        
        if (ast.rightAst is not null)
        {
            long duration = KeyValueTransactionExpression.IntegerOption(ast.rightAst, "EXTEND duration");

            // The store keeps an expiry as an int of milliseconds.
            if (duration > int.MaxValue)
                throw new KahunaScriptException($"EXTEND duration must be between 0 and {int.MaxValue} milliseconds. Found: {duration}", ast.yyline);

            expiresMs = (int)duration;
        }
        
        // Inside an actor turn the request is served by the actor that is already running the script.
        (KeyValueResponseType type, long revision, HLCTimestamp lastModified) = context.ActorTurn is { } turn
            ? await turn.TryExtend(keyName, expiresMs, durability)
            : ((KeyValueResponseType, long, HLCTimestamp))await manager.LocateAndTryExtendKeyValue(
                context.TransactionId,
                key: keyName,
                expiresMs: expiresMs,
                durability,
                cancellationToken
            );
        
        switch (type)
        {
            case KeyValueResponseType.Extended:
                context.RecordModifiedKey((keyName, durability));
                context.RaiseHighestWriteTime(lastModified);

                // Stage the extend for the durable-intent path so a transaction containing an extend stays on the
                // durable path instead of falling back to the ticket path. An extend changes only the expiry, so
                // the intent carries the key's current value and revision (read back within this transaction, so it
                // sees the extend's own MVCC snapshot) plus the new relative TTL, resolved to an absolute expiry at
                // freeze. If the value cannot be read back, staging is skipped and the transaction falls back.
                (KeyValueResponseType readType, ReadOnlyKeyValueEntry? entry) = context.ActorTurn is { } readTurn
                    ? await readTurn.TryGet(keyName, -1, HLCTimestamp.Zero, durability)
                    : await manager.LocateAndTryGetValue(
                        context.TransactionId, keyName, -1, HLCTimestamp.Zero, durability, cancellationToken);

                if (readType == KeyValueResponseType.Get && entry is not null)
                    context.StageMutation(keyName, entry.Value, KeyValueState.Set, entry.Revision, expiresMs, noRevision: false, lastModified, advancesRevision: false); // an extend keeps the staged revision; it re-materializes the value under the new expiry, retaining history
                break;

            case KeyValueResponseType.Aborted or KeyValueResponseType.Errored or KeyValueResponseType.MustRetry:
                context.StopOnStatementFailure("EXTEND", keyName, durability, type);
                break;
        }
        
        // One list, referenced by both results. The two carried identical values, so building the list
        // twice produced a second copy of the same three objects per statement. Nothing downstream
        // mutates a result's values, and the caller's result is discarded unless this is the script's
        // last statement, so the two can never diverge.
        List<KeyValueTransactionResultValue> values =
        [
            new()
            {
                Key = keyName,
                Revision = revision,
                LastModified = lastModified
            }
        ];

        context.LastExtendType = type;

        context.ModifiedResult = new()
        {
            Type = type,
            Values = values
        };

        return new()
        {
            ServedFrom = "",
            Type = type,
            Values = values
        };
    }
}