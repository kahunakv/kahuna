
using System.Text;
using Kahuna.Shared.KeyValue;
using Kahuna.Server.ScriptParser;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions.Commands;

/// <summary>
/// Represents a command for retrieving a key-value pair within a transactional context.
/// </summary>
/// <remarks>
/// The GetCommand is used to execute operations that fetch data associated with a given key
/// within the key-value store, ensuring compliance with transaction durability settings and
/// leveraging the provided transaction context.
/// </remarks>
internal sealed class GetCommand : BaseCommand
{
    public static async Task<KeyValueTransactionResult> Execute(
        KeyValuesManager manager,
        ScriptTransactionContext context,
        NodeAst ast,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (ast.leftAst?.yytext is null)
            throw new KahunaScriptException("Invalid key", ast.yyline);

        string keyName = GetKeyName(context, ast.leftAst);
        
        if (context.Locking == KeyValueTransactionLocking.Optimistic)
        {
            context.LocksAcquired ??= [];
            context.LocksAcquired.Add((keyName, durability));
        }
        
        long compareRevision = -1;

        if (ast.extendedOne is not null)
            compareRevision = KeyValueTransactionExpression.IntegerOption(ast.extendedOne, "Revision");

        HLCTimestamp readTimestamp = ResolveReadTimestamp(context, ast);

        // Inside an actor turn the request is served by the actor that is already running the script.
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? readOnlyContext) = context.ActorTurn is { } turn
            ? await turn.TryGet(keyName, compareRevision, readTimestamp, durability)
            : await manager.LocateAndTryGetValue(
                context.TransactionId,
                keyName,
                compareRevision,
                readTimestamp,
                durability,
                cancellationToken
            );
        
        if (type is KeyValueResponseType.Aborted or KeyValueResponseType.Errored or KeyValueResponseType.MustRetry)
            context.StopOnStatementFailure("GET", keyName, durability, type);

        context.LastReadType = type;
        context.RaiseReadDependencyFloor(ReadDependencies.Of(readTimestamp, type == KeyValueResponseType.Get ? readOnlyContext : null));

        if (type != KeyValueResponseType.Get || readOnlyContext is null)
        {
            if (type == KeyValueResponseType.DoesNotExist && readTimestamp.IsNull())
                RecordReadKey(context, keyName, durability, false, ReadObservationRevision.OfAbsence(readOnlyContext));

            if (ast.rightAst is not null)
                context.SetVariable(ast.rightAst, ast.rightAst.yytext!, KeyValueExpressionResult.Null);

            return new()
            {
                ServedFrom = "",
                Type = type,
                Values = [
                    new()
                    {
                        Key = keyName,
                        Revision = -1,
                        Expires = HLCTimestamp.Zero
                    }
                ]
            };
        }

        if (readTimestamp.IsNull())
            RecordReadKey(context, keyName, durability, true, readOnlyContext.Revision);
        
        if (ast.rightAst is not null)
            context.SetVariable(ast.rightAst, ast.rightAst.yytext!, new(
                Encoding.UTF8.GetString(readOnlyContext.Value ?? []),
                readOnlyContext.Revision,
                readOnlyContext.Expires.L
            ));
            
        return new()
        {
            ServedFrom = "",
            Type = type,
            Values = [
                new()
                {
                    Key = keyName,
                    Value = readOnlyContext.Value,
                    Revision = readOnlyContext.Revision,
                    Expires = readOnlyContext.Expires,
                    LastModified = readOnlyContext.LastModified
                }
            ]                        
        };
    }
}
