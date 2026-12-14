
using Kahuna.Server.ScriptParser;
using Kahuna.Server.Time;

namespace Kahuna.Server.KeyValues.Transactions.Commands;

internal sealed class SleepCommand : BaseCommand
{
    public static async Task Execute(NodeClock clock, NodeAst ast, CancellationToken cancellationToken)
    {
        if (ast.leftAst is null)
            throw new KahunaScriptException("Invalid SLEEP duration", ast.yyline);
                    
        if (!long.TryParse(ast.leftAst.yytext, out long duration))
            throw new KahunaScriptException($"Invalid SLEEP duration {duration}", ast.yyline);
                    
        if (duration is < 0 or > 300000)
            throw new KahunaScriptException($"Invalid SLEEP duration {duration}", ast.yyline);
                    
        await clock.Delay(TimeSpan.FromMilliseconds(duration), cancellationToken);
    }
}