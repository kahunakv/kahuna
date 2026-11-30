
using Kommander.Time;
using Kahuna.Server.ScriptParser;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Transactions.Commands;

/// <summary>
/// Serves as the base class for command implementations used in the execution of key-value transactions.
/// Provides shared functionality and utilities for commands.
/// </summary>
internal abstract class BaseCommand
{
    internal static string GetKeyName(ScriptTransactionContext context, NodeAst ast)
    {
        if (string.IsNullOrEmpty(ast.yytext))
            throw new KahunaScriptException($"Invalid key name type {ast.nodeType}", ast.yyline);
        
        return ast.nodeType switch
        {
            NodeType.Identifier => ast.yytext,
            NodeType.StringType => ast.yytext,
            NodeType.Placeholder => context.GetParameter(ast),
            _ => throw new KahunaScriptException($"Invalid key name type {ast.nodeType}", ast.yyline)
        };
    }

    /// <summary>
    /// Resolves the effective snapshot timestamp for a read statement.
    /// Per-statement AS OF (ast.extendedTwo) overrides the transaction-level context.ReadTimestamp.
    /// The timestamp is a whole number of milliseconds; AS OF 0, a negative value, a fraction or a value
    /// outside the long range is rejected. When neither is present, returns Zero (latest).
    /// </summary>
    internal static HLCTimestamp ResolveReadTimestamp(ScriptTransactionContext context, NodeAst ast)
    {
        if (ast.extendedTwo is null)
            return context.ReadTimestamp;

        long ms = ScriptIntegerArgument.Require(
            ast.extendedTwo,
            KeyValueTransactionExpression.Eval(context, ast.extendedTwo),
            "AS OF timestamp"
        );

        // The timestamp is the physical part of an HLC timestamp, in milliseconds, so it is positive.
        if (ms <= 0)
            throw new KahunaScriptException($"AS OF {ms} is not a valid snapshot timestamp", ast.extendedTwo.yyline);

        return new HLCTimestamp(0, ms, uint.MaxValue);
    }

    /// <summary>
    /// The options a <c>SET</c> statement carries: its TTL, its comparison operands, and the flag bits
    /// the store reads. Collected in one value so the flag walk can fill them without a closure.
    /// </summary>
    internal struct SetOptions
    {
        internal int ExpiresMs;

        internal long CompareRevision;

        internal byte[]? CompareValue;

        internal KeyValueFlags Flags;
    }

    /// <summary>
    /// Reads a <c>SET</c> statement's flag list into <paramref name="options"/>.
    ///
    /// <para>The flags are walked straight from the syntax tree. Collecting them into a list of flag
    /// objects first rebuilt constant parse output on every execution of the statement — one list, its
    /// backing array, and one object per flag — and a <c>SET</c> inside a loop paid that per iteration.
    /// The tree it reads is already the same tree on every execution.</para>
    ///
    /// <para><paramref name="options"/> travels by reference because the walk recurses into the left
    /// branch of the flag list, and a captured local would put a closure back on the path this exists to
    /// clear.</para>
    /// </summary>
    internal static void ReadSetOptions(ScriptTransactionContext context, NodeAst ast, ref SetOptions options)
    {
        while (true)
        {
            switch (ast.nodeType)
            {
                case NodeType.SetFlagsList:
                {
                    if (ast.leftAst is not null)
                        ReadSetOptions(context, ast.leftAst, ref options);

                    if (ast.rightAst is not null)
                    {
                        ast = ast.rightAst;
                        continue;
                    }

                    break;
                }

                case NodeType.SetEx:
                {
                    if (ast.leftAst is null)
                        throw new KahunaScriptException("Invalid SET EX expression", ast.yyline);

                    KeyValueExpressionResult ex = KeyValueTransactionExpression.Eval(context, ast.leftAst);

                    if (ex.Type != KeyValueExpressionType.LongType)
                        throw new KahunaScriptException("Invalid SET EX expression", ast.yyline);

                    // The store keeps an expiry as an int of milliseconds, and zero means no expiry. A cast
                    // would wrap a larger value: 4294967297 became one millisecond.
                    if (ex.LongValue is < 0 or > int.MaxValue)
                        throw new KahunaScriptException($"SET EX must be between 0 and {int.MaxValue} milliseconds. Found: {ex.LongValue}", ast.yyline);

                    options.ExpiresMs = (int)ex.LongValue;
                    break;
                }

                case NodeType.SetExists:
                    options.Flags |= KeyValueFlags.SetIfExists;
                    break;

                case NodeType.SetNotExists:
                    options.Flags |= KeyValueFlags.SetIfNotExists;
                    break;

                case NodeType.SetCmp:
                {
                    if (ast.leftAst is null)
                        throw new KahunaScriptException("Invalid SET CMP expression", ast.yyline);

                    options.Flags |= KeyValueFlags.SetIfEqualToValue;
                    options.CompareValue = KeyValueTransactionExpression.Eval(context, ast.leftAst).ToBytes();
                    break;
                }

                case NodeType.SetCmpRev:
                {
                    if (ast.leftAst is null)
                        throw new KahunaScriptException("Invalid SET CMPREV expression", ast.yyline);

                    options.Flags |= KeyValueFlags.SetIfEqualToRevision;
                    // A fraction, a value outside the long range or a string that is not a whole number is a
                    // script error, not a truncated, saturated or unparsed revision.
                    options.CompareRevision = ScriptIntegerArgument.Require(
                        ast.leftAst,
                        KeyValueTransactionExpression.Eval(context, ast.leftAst),
                        "CMPREV revision"
                    );
                    break;
                }

                case NodeType.SetNoRev:
                    options.Flags |= KeyValueFlags.SetNoRevision;
                    break;

                default:
                    throw new NotImplementedException();
            }

            break;
        }
    }

    /// <summary>
    /// Raises the transaction's read dependency floor (<see cref="TransactionContext.ReadDependencyFloor"/>) to
    /// what a scan statement read: its read timestamp and the <c>LastModified</c> of every row it returned.
    /// </summary>
    internal static void RecordReadDependency(
        ScriptTransactionContext context,
        HLCTimestamp readTimestamp,
        List<(string, ReadOnlyKeyValueEntry)> items
    )
    {
        HLCTimestamp dependency = readTimestamp;

        foreach ((string _, ReadOnlyKeyValueEntry entry) in items)
            dependency = ReadDependencies.Max(dependency, entry);

        context.RaiseReadDependencyFloor(dependency);
    }

    /// <summary>Records an optimistic script read in the read set. <paramref name="revision"/> is the value's
    /// revision when the key exists, and the revision of the absence otherwise (see
    /// <see cref="ReadObservationRevision"/>).</summary>
    internal static void RecordReadKey(
        ScriptTransactionContext context,
        string key,
        KeyValueDurability durability,
        bool exists,
        long revision
    )
    {
        if (context.Locking != KeyValueTransactionLocking.Optimistic)
            return;

        context.ReadKeys ??= [];
        context.ReadKeys[(key, durability)] = new()
        {
            Key = key,
            Durability = durability,
            Exists = exists,
            Revision = revision
        };
    }
}
