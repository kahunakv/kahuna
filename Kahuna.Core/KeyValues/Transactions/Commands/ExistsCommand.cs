
using Kahuna.Shared.KeyValue;
using Kahuna.Server.ScriptParser;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions.Commands;

/// <summary>
/// Represents a command to check for the existence of a key in the key-value store within a transactional context.
/// </summary>
internal sealed class ExistsCommand : BaseCommand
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
        
        long compareRevision = -1;

        if (ast.extendedOne is not null)
            compareRevision = KeyValueTransactionExpression.IntegerOption(ast.extendedOne, "Revision");

        HLCTimestamp readTimestamp = ResolveReadTimestamp(context, ast);

        // Inside an actor turn the request is served by the actor that is already running the script.
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? readOnlyContext) = context.ActorTurn is { } turn
            ? await turn.TryExists(keyName, compareRevision, readTimestamp, durability)
            : await manager.LocateAndTryExistsValue(
                context.TransactionId,
                keyName,
                compareRevision,
                readTimestamp,
                durability,
                cancellationToken
            );
        
        if (type is KeyValueResponseType.Aborted or KeyValueResponseType.Errored or KeyValueResponseType.MustRetry)
            context.StopOnStatementFailure("EXISTS", keyName, durability, type);

        context.LastReadType = type;
        context.RaiseReadDependencyFloor(ReadDependencies.Of(readTimestamp, type == KeyValueResponseType.Exists ? readOnlyContext : null));

        if (readOnlyContext is null)
        {
            if (type == KeyValueResponseType.DoesNotExist && readTimestamp.IsNull())
                RecordReadKey(context, keyName, durability, false, -1);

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

        bool exists = type == KeyValueResponseType.Exists;

        if (readTimestamp.IsNull())
            RecordReadKey(context, keyName, durability, exists, ReadObservationRevision.Of(exists, readOnlyContext));

        long reportedRevision = ReadObservationRevision.Reported(type, readOnlyContext);
        
        if (ast.rightAst is not null)
            context.SetVariable(ast.rightAst, ast.rightAst.yytext!, new(
                exists, 
                reportedRevision, 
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
                    Revision = reportedRevision,
                    Expires = readOnlyContext.Expires,
                    LastModified = readOnlyContext.LastModified
                }
            ]                        
        };
    }
}
