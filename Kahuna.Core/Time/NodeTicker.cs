
using System.Runtime.CompilerServices;
using Nixie;

namespace Kahuna.Server.Time;

/// <summary>
/// Starts the periodic and one-shot messages that the actors of a node send to themselves.
/// <para>
/// With internal timers on, which is the default, each call goes to the Nixie timer of the same name, so an actor
/// runs at the same interval as before. With internal timers off, nothing runs on its own: the ticker keeps each
/// registration with its due time on the node clock, and the owner posts the due messages with
/// <see cref="PostDue"/>. A simulation uses that to put every tick into its step order.
/// </para>
/// <para>
/// An actor finds the ticker of its node through its actor system (<see cref="For"/>). An actor system that has no
/// ticker attached gets a ticker with internal timers on, so an actor that a test spawns on a bare actor system
/// keeps its Nixie timers.
/// </para>
/// </summary>
public sealed class NodeTicker
{
    private static readonly ConditionalWeakTable<ActorSystem, NodeTicker> Attached = new();

    private readonly ActorSystem actorSystem;

    private readonly NodeClock clock;

    private readonly Lock gate = new();

    /// <summary>The registrations, in the order they were made. Guarded by <see cref="gate"/>.</summary>
    private readonly List<Registration> registrations = [];

    private long nextSequence;

    private NodeTicker(ActorSystem actorSystem, NodeClock clock, bool enableInternalTimers)
    {
        this.actorSystem = actorSystem;
        this.clock = clock;
        EnableInternalTimers = enableInternalTimers;
    }

    /// <summary>
    /// True when the Nixie timers send the messages. False when only <see cref="PostDue"/> sends them.
    /// </summary>
    public bool EnableInternalTimers { get; }

    /// <summary>
    /// Builds the ticker of a node and attaches it to the node's actor system. Call it before the first actor
    /// is spawned: an actor that starts a timer before the call gets a ticker with internal timers on.
    /// </summary>
    /// <exception cref="InvalidOperationException">The actor system already has a ticker.</exception>
    public static NodeTicker Attach(ActorSystem actorSystem, NodeClock clock, bool enableInternalTimers)
    {
        NodeTicker ticker = new(actorSystem, clock, enableInternalTimers);

        if (!Attached.TryAdd(actorSystem, ticker))
            throw new InvalidOperationException("The actor system already has a node ticker.");

        return ticker;
    }

    /// <summary>
    /// The ticker attached to <paramref name="actorSystem"/>, or a new ticker with internal timers on when
    /// none is attached.
    /// </summary>
    public static NodeTicker For(ActorSystem actorSystem) =>
        Attached.GetValue(actorSystem, static system => new NodeTicker(system, NodeClock.System, enableInternalTimers: true));

    /// <summary>
    /// Sends <paramref name="request"/> to <paramref name="actorRef"/> after <paramref name="initialDelay"/>,
    /// then every <paramref name="interval"/>. A second call with the same actor and name replaces the first.
    /// </summary>
    public void StartPeriodic<TActor, TRequest>(
        IActorRef<TActor, TRequest> actorRef, string name, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActor<TRequest> where TRequest : class
    {
        if (EnableInternalTimers)
        {
            actorSystem.StartPeriodicTimer(actorRef, name, request, initialDelay, interval);
            return;
        }

        Register(actorRef, name, () => actorRef.Send(request), initialDelay, interval);
    }

    /// <inheritdoc cref="StartPeriodic{TActor,TRequest}"/>
    public void StartPeriodic<TActor, TRequest, TResponse>(
        IActorRef<TActor, TRequest, TResponse> actorRef, string name, TRequest request, TimeSpan initialDelay, TimeSpan interval)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        if (EnableInternalTimers)
        {
            actorSystem.StartPeriodicTimer(actorRef, name, request, initialDelay, interval);
            return;
        }

        Register(actorRef, name, () => actorRef.Send(request), initialDelay, interval);
    }

    /// <summary>
    /// Sends <paramref name="request"/> to <paramref name="actorRef"/> once, after <paramref name="delay"/>.
    /// </summary>
    public void ScheduleOnce<TActor, TRequest>(IActorRef<TActor, TRequest> actorRef, string name, TRequest request, TimeSpan delay)
        where TActor : IActor<TRequest> where TRequest : class
    {
        if (EnableInternalTimers)
        {
            actorSystem.ScheduleOnce(actorRef, request, delay);
            return;
        }

        Register(owner: null, name, () => actorRef.Send(request), delay, Timeout.InfiniteTimeSpan);
    }

    /// <inheritdoc cref="ScheduleOnce{TActor,TRequest}"/>
    public void ScheduleOnce<TActor, TRequest, TResponse>(
        IActorRef<TActor, TRequest, TResponse> actorRef, string name, TRequest request, TimeSpan delay)
        where TActor : IActor<TRequest, TResponse> where TRequest : class where TResponse : class?
    {
        if (EnableInternalTimers)
        {
            actorSystem.ScheduleOnce(actorRef, request, delay);
            return;
        }

        Register(owner: null, name, () => actorRef.Send(request), delay, Timeout.InfiniteTimeSpan);
    }

    /// <summary>
    /// Sends every message whose due time on the node clock is reached, in order of due time, then name, then
    /// registration order. A periodic message is sent once for each call, also when more than one interval
    /// passed. Its next due time is the first time after now on the grid of its intervals, so it keeps its phase
    /// and skips the intervals that passed with no call. A one-shot message is removed when it is sent. Does
    /// nothing when internal timers are on.
    /// </summary>
    /// <param name="onPosted">Called with the name of each message before it is sent, in send order.</param>
    /// <returns>The number of messages sent.</returns>
    public int PostDue(Action<string>? onPosted = null)
    {
        if (EnableInternalTimers)
            return 0;

        long now = clock.TickCount64;
        List<Registration> due;

        lock (gate)
        {
            due = [];

            foreach (Registration registration in registrations)
            {
                if (registration.DueAt <= now)
                    due.Add(registration);
            }

            if (due.Count == 0)
                return 0;

            due.Sort(static (left, right) =>
            {
                int byDue = left.DueAt.CompareTo(right.DueAt);
                if (byDue != 0)
                    return byDue;

                int byName = string.CompareOrdinal(left.Name, right.Name);
                return byName != 0 ? byName : left.Sequence.CompareTo(right.Sequence);
            });

            foreach (Registration registration in due)
            {
                if (registration.IntervalMilliseconds < 0)
                    registrations.Remove(registration);
                else
                {
                    long interval = registration.IntervalMilliseconds;
                    long next = registration.DueAt + interval;

                    if (next <= now)
                        next += ((now - next) / interval + 1) * interval;

                    registration.DueAt = next;
                }
            }
        }

        // Sent outside the lock: a receiver can schedule again from its handler.
        foreach (Registration registration in due)
        {
            onPosted?.Invoke(registration.Name);
            registration.Post();
        }

        return due.Count;
    }

    /// <summary>
    /// The earliest due time on the node clock, in milliseconds, or null when nothing is registered or internal
    /// timers are on.
    /// </summary>
    public long? NextDueMilliseconds
    {
        get
        {
            if (EnableInternalTimers)
                return null;

            lock (gate)
            {
                long? next = null;

                foreach (Registration registration in registrations)
                {
                    if (next is null || registration.DueAt < next)
                        next = registration.DueAt;
                }

                return next;
            }
        }
    }

    /// <summary>The names of the registered messages, in registration order.</summary>
    public IReadOnlyList<string> RegisteredNames
    {
        get
        {
            lock (gate)
            {
                string[] names = new string[registrations.Count];

                for (int i = 0; i < registrations.Count; i++)
                    names[i] = registrations[i].Name;

                return names;
            }
        }
    }

    private void Register(object? owner, string name, Action post, TimeSpan delay, TimeSpan interval)
    {
        long dueAt = clock.TickCount64 + Math.Max(0, (long)delay.TotalMilliseconds);
        long intervalMilliseconds = interval == Timeout.InfiniteTimeSpan ? -1 : Math.Max(1, (long)interval.TotalMilliseconds);

        lock (gate)
        {
            if (owner is not null)
            {
                for (int i = 0; i < registrations.Count; i++)
                {
                    if (ReferenceEquals(registrations[i].Owner, owner) && string.Equals(registrations[i].Name, name, StringComparison.Ordinal))
                    {
                        registrations.RemoveAt(i);
                        break;
                    }
                }
            }

            registrations.Add(new Registration(owner, name, post, dueAt, intervalMilliseconds, nextSequence++));
        }
    }

    private sealed class Registration(object? owner, string name, Action post, long dueAt, long intervalMilliseconds, long sequence)
    {
        public object? Owner { get; } = owner;

        public string Name { get; } = name;

        public Action Post { get; } = post;

        public long DueAt { get; set; } = dueAt;

        /// <summary>The interval in milliseconds, or -1 for a one-shot message.</summary>
        public long IntervalMilliseconds { get; } = intervalMilliseconds;

        public long Sequence { get; } = sequence;
    }
}
