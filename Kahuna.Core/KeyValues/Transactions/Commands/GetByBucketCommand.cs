
using System.Text;
using Kahuna.Shared.KeyValue;
using Kahuna.Server.ScriptParser;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions.Commands;

/// <summary>
/// Represents a command that retrieves key-value pairs matching a specified prefix.
/// </summary>
/// <remarks>
/// The <c>GetByBucketCommand</c> is a transactional command used within the key-value store
/// system. It facilitates fetching all key-value pairs that share a common prefix key,
/// executing the asynchronous retrieval via the provided manager and transaction context.
/// </remarks>
internal sealed class GetByBucketCommand : BaseCommand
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
        
        /*if (context.Locking == KeyValueTransactionLocking.Optimistic)
        {
            context.LocksAcquired ??= [];
            context.LocksAcquired.Add((keyName, durability));
        }*/
                       
        HLCTimestamp readTimestamp = ResolveReadTimestamp(context, ast);

        KeyValueGetByBucketResult response = await manager.LocateAndGetByBucket(
            context.TransactionId,
            keyName,
            readTimestamp,
            durability,
            cancellationToken
        );
        
        // A refused read has no items either, so it is told apart from an empty bucket before the items are counted.
        if (!ScriptTransactionContext.IsStatementOutcome(response.Type))
            return context.StopOnStatementFailure("GET BY BUCKET", keyName, durability, response.Type);

        // The same answer this statement returns: an empty bucket is not found.
        context.LastReadType = response.Items.Count == 0 ? KeyValueResponseType.DoesNotExist : KeyValueResponseType.Get;

        if (response.Type == KeyValueResponseType.Get)
            RecordReadDependency(context, readTimestamp, response.Items);

        if (response.Items.Count == 0)
        {
            if (ast.rightAst is not null)
                context.SetVariable(ast.rightAst, ast.rightAst.yytext!, new([]));
            
            return new()
            {
                ServedFrom = "",
                Type = KeyValueResponseType.DoesNotExist
            };
        }

        if (ast.rightAst is not null)
        {
            List<KeyValueExpressionResult> varValues = new(response.Items.Count);
            
            foreach ((string key, ReadOnlyKeyValueEntry valueContext) item in response.Items)
                varValues.Add(new(Encoding.UTF8.GetString(item.valueContext.Value ?? []), item.valueContext.Revision, item.valueContext.Expires.L));
            
            context.SetVariable(ast.rightAst, ast.rightAst.yytext!, new(varValues));
        }

        List<KeyValueTransactionResultValue> values = new(response.Items.Count);
        
        foreach ((string key, ReadOnlyKeyValueEntry valueContext) item in response.Items)
        {
            if (readTimestamp.IsNull())
                RecordReadKey(context, item.key, durability, true, item.valueContext.Revision);

            values.Add(new()
            {
                Key = item.key,
                Value = item.valueContext.Value,
                Revision = item.valueContext.Revision,
                Expires = item.valueContext.Expires
            });
        }
        
        return new()
        {
            ServedFrom = "",
            Type = KeyValueResponseType.Get,
            Values = values
        };
    }
}
