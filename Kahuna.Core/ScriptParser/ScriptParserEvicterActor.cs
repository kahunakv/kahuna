
using Nixie;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.Time;

namespace Kahuna.Server.ScriptParser;

/// <summary>
/// Represents an actor responsible for evicting expired script parser entries from the script cache.
/// </summary>
public sealed class ScriptParserEvicterActor : IActor<ScriptParserEvicterRequest>
{
    private readonly ILogger<IKahuna> logger;
    
    public ScriptParserEvicterActor(IActorContext<ScriptParserEvicterActor, ScriptParserEvicterRequest> context, ILogger<IKahuna> logger)
    {
        this.logger = logger;
        
        NodeTicker.For(context.ActorSystem).StartPeriodic(
            context.Self, 
            "evict-script-parser",
            new(),
            TimeSpan.FromSeconds(300),
            TimeSpan.FromSeconds(300)
        );
    }
    
    public Task Receive(ScriptParserEvicterRequest message)
    {
        // Process time: the cache is shared by every node in the process, and its entries carry process time.
        long now = ProcessClock.TickCount64;

        foreach (KeyValuePair<string, ScriptCacheEntry> xv in scriptParser.Cache)
        {
            if (xv.Value.ExpiresAt < now)
            {
                if (scriptParser.Cache.TryRemove(xv.Key, out _))
                    logger.LogScriptRemovedFromCache(xv.Key);
            }
        }

        return Task.CompletedTask;
    }
}