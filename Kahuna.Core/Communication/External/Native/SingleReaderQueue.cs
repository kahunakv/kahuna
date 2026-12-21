
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Threading.Tasks.Sources;

namespace Kahuna.Communication.External.Native;

/// <summary>
/// A queue with many writers and one reader. A writer adds an item without a lock and wakes the reader only when
/// the reader waits. The reader takes items with <see cref="TryDequeue"/> until the queue is empty, and then calls
/// <see cref="WaitToReadAsync"/>.
///
/// <para>The reader clears the signal and then looks at the queue. A writer adds its item and then reads or sets the
/// signal. Both sides put a full fence between the two steps, so when the reader does not see an item, the writer
/// of that item sees that the signal is clear and sets it. The reader starts a wait only when the signal is still
/// clear, so no item stays in the queue while the reader waits.</para>
/// </summary>
internal sealed class SingleReaderQueue<T> : IValueTaskSource<bool>
{
    // The reader runs, and no signal came since it cleared the signal.
    private const int Running = 0;

    // An item, the completion or a wake came since the reader cleared the signal.
    private const int Signaled = 1;

    // The reader waits. The caller that changes this state ends the wait.
    private const int Waiting = 2;

    private readonly ConcurrentQueue<T> items = new();

    private ManualResetValueTaskSourceCore<bool> wait = new() { RunContinuationsAsynchronously = true };

    private int state;

    private int completed;

    /// <summary>
    /// Adds an item and wakes the reader when it waits. False after <see cref="Complete"/>, and the item is not added.
    /// An item that a writer adds at the same time as the completion can stay in the queue without a reader.
    /// </summary>
    public bool TryEnqueue(T item)
    {
        if (Volatile.Read(ref completed) != 0)
            return false;

        items.Enqueue(item);
        Signal();

        return true;
    }

    /// <summary>Takes the oldest item. Only the reader calls it.</summary>
    public bool TryDequeue([MaybeNullWhen(false)] out T item) => items.TryDequeue(out item);

    /// <summary>
    /// No item comes after this call. The reader takes the items that are in the queue, and then
    /// <see cref="WaitToReadAsync"/> returns false.
    /// </summary>
    public void Complete()
    {
        Volatile.Write(ref completed, 1);
        Signal();
    }

    /// <summary>
    /// Ends a wait of the reader with no item, so that the reader checks its token. A cancellation callback calls it
    /// after the token is cancelled.
    /// </summary>
    public void Wake() => Signal();

    /// <summary>
    /// Waits for an item. True when the reader must look at the queue, which can be empty after a wake or a
    /// completion. False when the queue completed and is empty. Cancelled when the token is cancelled and the queue
    /// is empty. Only the reader calls it, and only after its last wait ended.
    /// </summary>
    public ValueTask<bool> WaitToReadAsync(CancellationToken cancellationToken)
    {
        // The exchange is a full fence, so the check of the queue cannot move above the clear of the signal.
        Interlocked.Exchange(ref state, Running);

        if (!items.IsEmpty)
            return new(true);

        // Items added before the completion are visible after it is read.
        if (Volatile.Read(ref completed) != 0)
            return new(!items.IsEmpty);

        // The token is read after the clear: a wake that came while the reader ran is lost, but its token is
        // already cancelled.
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<bool>(cancellationToken);

        wait.Reset();

        // A signal that came after the clear makes the reader look again instead of wait.
        if (Interlocked.CompareExchange(ref state, Waiting, Running) != Running)
            return new(true);

        return new(this, wait.Version);
    }

    private void Signal()
    {
        // The fence orders the add before the read of the state. While the signal is set, a writer only reads the
        // state, so the writers do not write the same cache line for each item.
        Interlocked.MemoryBarrier();

        if (Volatile.Read(ref state) == Signaled)
            return;

        // Only the caller that moves the state from Waiting ends the wait, and the state stays Signaled until the
        // reader clears it again.
        if (Interlocked.Exchange(ref state, Signaled) == Waiting)
            wait.SetResult(true);
    }

    bool IValueTaskSource<bool>.GetResult(short token) => wait.GetResult(token);

    ValueTaskSourceStatus IValueTaskSource<bool>.GetStatus(short token) => wait.GetStatus(token);

    void IValueTaskSource<bool>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        wait.OnCompleted(continuation, state, token, flags);
}
