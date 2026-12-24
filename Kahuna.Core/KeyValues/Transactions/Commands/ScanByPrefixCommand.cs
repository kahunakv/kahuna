
using System.Text;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.ScriptParser;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions.Commands;

/// <summary>
/// Represents a command that scans all nodes in the cluster to locate key-value pairs matching a specified prefix.
/// </summary>
/// <remarks>
/// The <c>ScanByPrefixCommand</c> is a non-transactional command used within the key-value store
/// system. It facilitates fetching all key-value pairs that share a common prefix key by scanning
/// all nodes and workers in the cluster.
/// It isn't recommended to use this command in a transaction context, as it may lead to slow execution.
/// executing the asynchronous retrieval via the provided manager and transaction context.
/// </remarks>
internal sealed class ScanByPrefixCommand : BaseCommand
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

        KeyValueGetByBucketResult response = await manager.ScanAllByPrefix(
            keyName,
            readTimestamp,
            durability,
            cancellationToken
        );
        
        // A refused scan has no items either, so it is told apart from an empty one before the items are counted.
        if (!ScriptTransactionContext.IsStatementOutcome(response.Type))
            return context.StopOnStatementFailure("SCAN BY PREFIX", keyName, durability, response.Type);

        // The same answer this statement returns: an empty scan is not found.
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
