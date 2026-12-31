using Kahuna.Server.Time;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>
/// A small pool of reusable <see cref="CancellationTokenSource"/> instances for the script executor and for
/// the time limit of a lock release pass.
///
/// <para>Every script allocated two of them: one for the admission wait and one for the execution
/// deadline. The first is armed only when the caller asked to queue, so below the admission ceiling it
/// was allocated, never used, and thrown away. The second always carries a timer registration.</para>
///
/// <para>A source can be reused because <see cref="CancellationTokenSource.TryReset"/> clears its state
/// and unschedules any pending cancellation. A source that was cancelled cannot be reset, so a script
/// that timed out — and an admission wait that was abandoned — drops its instance instead of returning
/// it. That is the whole failure mode: the pool helps the paths that finish normally, which is most of
/// them, and a failed reset costs nothing but an allocation.</para>
///
/// <para><b>A rented source's token must not outlive the rental.</b> Reuse issues a fresh token, so a
/// token captured by something still running would be reset under it, and a later cancellation of an
/// unrelated script would arrive at the wrong place. The executor awaits every call it hands the token
/// to, and stores it nowhere, which is what makes the reuse safe. A lock release pass stops its wait for a
/// call only after the limit of that call cancelled the source, and a cancelled source is never parked.</para>
/// </summary>
internal static class CancellationSourcePool
{
    /// <summary>
    /// How many idle sources are kept. A rental scans the slots, so this trades the scan against the hit
    /// rate; the number only has to cover the scripts a node runs at the same time, not its whole
    /// throughput, because a source goes back as soon as its script ends.
    /// </summary>
    private const int Capacity = 16;

    private static readonly CancellationTokenSource?[] Slots = new CancellationTokenSource?[Capacity];

    /// <summary>
    /// Takes an idle source, or builds one when none is free. A node with a simulated clock gets a source of
    /// its own clock, so that <see cref="CancellationTokenSource.CancelAfter(TimeSpan)"/> measures that clock;
    /// such a source is disposed at the end of the rental and never parked, because the pool is shared by every
    /// node of the process.
    /// </summary>
    internal static PooledCancellationSource Rent(NodeClock clock)
    {
        if (!clock.IsSystem)
            return new PooledCancellationSource(clock.CreateCancellationTokenSource(), pooled: false);

        for (int i = 0; i < Capacity; i++)
        {
            CancellationTokenSource? source = Interlocked.Exchange(ref Slots[i], null);

            if (source is not null)
                return new PooledCancellationSource(source, pooled: true);
        }

        return new PooledCancellationSource(new CancellationTokenSource(), pooled: true);
    }

    /// <summary>
    /// Resets a source and parks it, or disposes it when it cannot be reset or the pool is full.
    /// </summary>
    internal static void Return(CancellationTokenSource source)
    {
        if (!source.TryReset())
        {
            source.Dispose();
            return;
        }

        for (int i = 0; i < Capacity; i++)
        {
            if (Interlocked.CompareExchange(ref Slots[i], source, null) is null)
                return;
        }

        source.Dispose();
    }
}

/// <summary>
/// A rented <see cref="CancellationTokenSource"/> that goes back to the pool when its scope ends.
///
/// <para>A struct, and used through <c>using</c>, so the return runs on every exit — including an
/// exception — exactly as disposing an owned source did, and without an allocation of its own.</para>
/// </summary>
internal readonly struct PooledCancellationSource : IDisposable
{
    private readonly bool pooled;

    internal CancellationTokenSource Source { get; }

    internal PooledCancellationSource(CancellationTokenSource source, bool pooled)
    {
        Source = source;
        this.pooled = pooled;
    }

    public void Dispose()
    {
        if (pooled)
            CancellationSourcePool.Return(Source);
        else
            Source.Dispose();
    }
}
