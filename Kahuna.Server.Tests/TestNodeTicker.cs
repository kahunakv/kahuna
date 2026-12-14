using Kahuna.Server.Time;
using Kommander.Simulation.Time;
using Nixie;

namespace Kahuna.Server.Tests;

/// <summary>
/// The node ticker: with internal timers off, no periodic or one-shot message runs until the owner posts the due
/// messages; with internal timers on, each message runs on its Nixie timer at its interval.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestNodeTicker
{
    private static readonly DateTimeOffset WallEpoch = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task TimersOff_NothingRunsUntilPostDue_ThenOneMessagePerDueTimePerCall()
    {
        VirtualTickSource ticks = new();
        NodeClock clock = new(ticks, WallEpoch);
        using ActorSystem actors = new(null, null, new ActorSystemOptions { TimeProvider = clock.TimeProvider });

        NodeTicker ticker = NodeTicker.Attach(actors, clock, enableInternalTimers: false);
        Counter counter = new();
        IActorRef<CountingActor, Tick> actor = actors.Spawn<CountingActor, Tick>("counter", counter);

        ticker.StartPeriodic(actor, "periodic", new Tick("periodic"), TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(100));
        ticker.ScheduleOnce(actor, "once", new Tick("once"), TimeSpan.FromMilliseconds(50));

        long start = clock.TickCount64;

        Assert.Equal(["periodic", "once"], ticker.RegisteredNames);
        Assert.Equal(start + 50, ticker.NextDueMilliseconds);

        // Time passes, but nothing runs on its own.
        ticks.AdvanceBy(250);
        await Task.Delay(300, TestContext.Current.CancellationToken);
        Assert.Equal(0, counter.Total);

        // The one-shot message is due at 50 and the periodic one at 100: one call sends both, earliest first.
        List<string> posted = [];
        Assert.Equal(2, ticker.PostDue(posted.Add));
        Assert.Equal(["once", "periodic"], posted);
        await counter.WaitForAsync(2);

        // The periodic message skipped the interval at 200 that passed with no call, and keeps its phase: it is due
        // at 300. The one-shot message is gone.
        Assert.Equal(["periodic"], ticker.RegisteredNames);
        Assert.Equal(start + 300, ticker.NextDueMilliseconds);
        Assert.Equal(0, ticker.PostDue());

        ticks.AdvanceBy(50);
        Assert.Equal(1, ticker.PostDue());
        await counter.WaitForAsync(3);
        Assert.Equal(start + 400, ticker.NextDueMilliseconds);

        await Task.Delay(100, TestContext.Current.CancellationToken);
        Assert.Equal(3, counter.Total);
        Assert.Equal(2, counter.Of("periodic"));
        Assert.Equal(1, counter.Of("once"));
    }

    [Fact]
    public async Task TimersOn_TheActorRunsAtItsIntervalOnItsOwn_AndPostDueSendsNothing()
    {
        using ActorSystem actors = new();

        NodeTicker ticker = NodeTicker.Attach(actors, NodeClock.System, enableInternalTimers: true);
        Counter counter = new();
        IActorRef<CountingActor, Tick> actor = actors.Spawn<CountingActor, Tick>("counter", counter);

        ticker.StartPeriodic(actor, "periodic", new Tick("periodic"), TimeSpan.FromMilliseconds(20), TimeSpan.FromMilliseconds(20));

        await counter.WaitForAsync(3);
        Assert.Equal(0, ticker.PostDue());
        Assert.Empty(ticker.RegisteredNames);
    }

    [Fact]
    public void ActorSystemWithNoTicker_GetsATickerWithInternalTimersOn()
    {
        using ActorSystem actors = new();

        Assert.True(NodeTicker.For(actors).EnableInternalTimers);
        Assert.Same(NodeTicker.For(actors), NodeTicker.For(actors));
    }

    internal sealed record Tick(string Name);

    internal sealed class Counter
    {
        private readonly Lock gate = new();

        private readonly Dictionary<string, int> counts = new(StringComparer.Ordinal);

        public int Total
        {
            get
            {
                lock (gate)
                    return counts.Values.Sum();
            }
        }

        public int Of(string name)
        {
            lock (gate)
                return counts.GetValueOrDefault(name);
        }

        public void Add(string name)
        {
            lock (gate)
                counts[name] = counts.GetValueOrDefault(name) + 1;
        }

        public async Task WaitForAsync(int total)
        {
            using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            deadline.CancelAfter(TimeSpan.FromSeconds(10));

            while (Total < total)
                await Task.Delay(5, deadline.Token);
        }
    }

    internal sealed class CountingActor : IActor<Tick>
    {
        private readonly Counter counter;

        public CountingActor(IActorContext<CountingActor, Tick> context, Counter counter)
        {
            _ = context;
            this.counter = counter;
        }

        public Task Receive(Tick message)
        {
            counter.Add(message.Name);
            return Task.CompletedTask;
        }
    }
}
