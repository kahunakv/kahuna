using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Nixie;

namespace Kahuna.Server.KeyValues.Writes;

/// <summary>
/// One dedicated thread that fires the aggregator lanes' partition wakes at their deadline, replacing a
/// <see cref="Task.Delay(TimeSpan, TimeProvider)"/> per wake. The timer queue measures a delay with
/// <see cref="Environment.TickCount64"/>. On Linux that clock is <c>CLOCK_MONOTONIC_COARSE</c>, which advances
/// once per kernel tick: 4 ms on a 250 Hz kernel. A delay shorter than a tick fires at the next tick, and the
/// continuation takes a thread-pool hop. A held cycle starts at the wake of the cycle before it, which is on a
/// tick, so a round plus a hold shorter than a tick lasts one whole tick: a 1 ms hold and a 2 ms hold both
/// give a 4 ms cycle. A kernel timed wait on a thread of its own is not bound to the tick and returns
/// 0.07-0.25 ms after its whole-millisecond timeout, so this thread sleeps the whole milliseconds that wait
/// can honor and spins only a sub-millisecond remainder, bounded to well under a millisecond per wake and
/// shared by every partition on the node. Compared with spinning the last 2 ms of each wake on a thread-pool
/// thread, that is the same lateness at a fraction of the CPU.
///
/// <para>Each partition owns one <see cref="Wake"/> handle; arming it again replaces the outstanding
/// deadline (superseded entries are skipped when they surface), so a partition never has two wakes in flight
/// and a queue-age wake armed behind a round is simply overwritten by the hold wake that follows. The fire
/// posts the lane's <c>TimerWake</c> control message carrying the wake id the lane armed, so a lane can tell a
/// live wake from a superseded one.</para>
///
/// <para>Windows does bind a kernel timed wait to its timer tick, 15.6 ms by default, so a 1 ms linger would
/// last a whole tick there. On Windows the thread asks for a 1 ms timer resolution for as long as it runs. The
/// request is for the whole process (for the whole system before Windows 10 version 2004), so the other timed
/// waits of the host process get finer too.</para>
///
/// <para>Windows 11 may also ignore that request: under its default power-throttling policy a process that shows
/// no window stops getting the resolution it asked for a few seconds after it asked, and every wake returns to
/// the 15.6 ms tick. A server runs without a window, so a 1 ms linger then costs about 15 ms per persistent
/// write. While a wake thread runs, the process therefore opts out of the timer-resolution part of power
/// throttling (<c>PROCESS_POWER_THROTTLING_IGNORE_TIMER_RESOLUTION</c>). The opt-out is process-wide and counted
/// across the wake threads of the process: the first one saves the previous state and the last one to stop
/// restores it. A host that has already set that policy itself keeps its own choice.</para>
/// </summary>
internal sealed class PartitionWriteWakeTimer : IDisposable
{
    /// <summary>How late a whole-millisecond kernel wait is expected to return on the hosting runtime. The
    /// sleep is rounded against it so the common case — a deadline a whole number of milliseconds away —
    /// sleeps exactly that many and lands inside the overshoot, with no spin; a fractional remainder spins at
    /// most about half a millisecond plus the overshoot.</summary>
    private const double KernelWaitOvershootMs = 0.25;

    /// <summary>The timer resolution the thread asks Windows for, in milliseconds.</summary>
    private const uint WindowsTimerResolutionMs = 1;

    /// <summary>One partition's wake slot. Owned by the lane that armed it; the deadline and the armed id are
    /// read and written only under the timer's gate.</summary>
    internal sealed class Wake
    {
        internal readonly IActorRef<PartitionWriteAggregatorActor, PartitionWriteMessage, PartitionWriteAck> Lane;

        internal readonly int PartitionId;

        /// <summary>Id of the outstanding entry, or 0 when none is armed. An entry whose id no longer matches
        /// was superseded by a later arm and is dropped when it surfaces.</summary>
        internal long ArmedId;

        /// <summary>Whether the outstanding entry is a flush (linger or hold) wake or a queue-age wake; carried
        /// to the lateness metric only.</summary>
        internal bool Flush;

        public Wake(IActorRef<PartitionWriteAggregatorActor, PartitionWriteMessage, PartitionWriteAck> lane, int partitionId)
        {
            Lane = lane;
            PartitionId = partitionId;
        }
    }

    private readonly object gate = new();

    private readonly PriorityQueue<(Wake Wake, long Id), long> queue = new();

    private readonly TimeProvider clock;

    private readonly long stampsPerMs;

    // Started by the first arm, so an aggregator whose lanes never use the timer owns no thread.
    private Thread? thread;

    /// <summary>True once a wake was armed and the timer thread exists. Test and observability only.</summary>
    internal bool Started
    {
        get
        {
            lock (gate)
                return thread is not null;
        }
    }

    private bool stopped;

    // Bumped on every arm so a spin on the current head notices an earlier deadline and re-evaluates.
    private int generation;

    public PartitionWriteWakeTimer(TimeProvider clock)
    {
        this.clock = clock;
        stampsPerMs = Math.Max(1, clock.TimestampFrequency / 1000);
    }

    /// <summary>Arms <paramref name="wake"/> for the clock timestamp <paramref name="due"/>, replacing any
    /// outstanding deadline of the same partition. <paramref name="wakeId"/> is echoed on the fired message.</summary>
    [UnsupportedOSPlatform("browser")]
    public void Arm(Wake wake, long due, long wakeId, bool flush)
    {
        lock (gate)
        {
            if (stopped)
                return;

            wake.ArmedId = wakeId;
            wake.Flush = flush;
            queue.Enqueue((wake, wakeId), due);
            generation++;

            if (thread is null)
            {
                thread = new Thread(RunWithFineTimerResolution) { IsBackground = true, Name = "kv-write-wake-timer" };
                thread.Start();
            }

            // Only a new head changes what the thread should be waiting for.
            if (queue.Peek().Id == wakeId && queue.Peek().Wake == wake)
                Monitor.Pulse(gate);
        }
    }

    /// <summary>Stops the thread; entries still queued never fire. Idempotent.</summary>
    public void Stop()
    {
        Thread? running;
        lock (gate)
        {
            if (stopped)
                return;

            stopped = true;
            running = thread;
            Monitor.PulseAll(gate);
        }

        running?.Join(TimeSpan.FromSeconds(1));
    }

    public void Dispose() => Stop();

    /// <summary>The thread's entry point. The request and its release are on the one thread, so they stay paired
    /// however the thread ends.</summary>
    [UnsupportedOSPlatform("browser")]
    private void RunWithFineTimerResolution()
    {
        bool windows = OperatingSystem.IsWindows();

        if (windows)
            HoldTimerResolutionThrottlingOff();

        bool requested = windows && TryRequestTimerResolution();

        try
        {
            Run();
        }
        finally
        {
            if (requested)
                _ = TimeEndPeriod(WindowsTimerResolutionMs);

            if (windows)
                ReleaseTimerResolutionThrottling();
        }
    }

    /// <summary>False when Windows refuses the resolution or has no <c>winmm.dll</c>: the wakes still fire, but at
    /// the next timer tick.</summary>
    private static bool TryRequestTimerResolution()
    {
        try
        {
            return TimeBeginPeriod(WindowsTimerResolutionMs) == 0;
        }
        catch (Exception ex) when (ex is DllNotFoundException or EntryPointNotFoundException)
        {
            return false;
        }
    }

    [DllImport("winmm.dll", EntryPoint = "timeBeginPeriod")]
    private static extern uint TimeBeginPeriod(uint periodMs);

    [DllImport("winmm.dll", EntryPoint = "timeEndPeriod")]
    private static extern uint TimeEndPeriod(uint periodMs);

    // ── Timer-resolution power throttling (Windows 11) ─────────────────────────────────────────────────────────
    //
    // The policy is a property of the process, while a process can run several wake threads (several embedded
    // nodes, or the test host). The wake threads hold it between them: the first saves the state the process had
    // and opts out, and the last to stop puts that state back.

    private const int ProcessPowerThrottling = 4;

    private const uint ProcessPowerThrottlingCurrentVersion = 1;

    private const uint ProcessPowerThrottlingIgnoreTimerResolution = 0x4;

    [StructLayout(LayoutKind.Sequential)]
    private struct ProcessPowerThrottlingState
    {
        public uint Version;
        public uint ControlMask;
        public uint StateMask;
    }

    private static readonly object throttlingGate = new();

    private static int throttlingHolders;

    // Whether the first holder changed the policy, and what the process had before it did. Read and written only
    // under throttlingGate.
    private static bool throttlingChanged;

    private static ProcessPowerThrottlingState throttlingBefore;

    /// <summary>Asks Windows to honor the process's timer-resolution request while it shows no window. Every call
    /// is paired with one <see cref="ReleaseTimerResolutionThrottling"/>. A Windows that does not know the policy
    /// refuses it, and the wakes behave as before.</summary>
    private static void HoldTimerResolutionThrottlingOff()
    {
        lock (throttlingGate)
        {
            if (throttlingHolders++ > 0)
                return;

            throttlingChanged = TryOptOutOfTimerResolutionThrottling(out throttlingBefore);
        }
    }

    private static void ReleaseTimerResolutionThrottling()
    {
        lock (throttlingGate)
        {
            if (--throttlingHolders > 0 || !throttlingChanged)
                return;

            throttlingChanged = false;

            try
            {
                ProcessPowerThrottlingState before = throttlingBefore;
                _ = SetProcessInformation(GetCurrentProcess(), ProcessPowerThrottling, ref before, (uint)Marshal.SizeOf<ProcessPowerThrottlingState>());
            }
            catch (Exception ex) when (ex is DllNotFoundException or EntryPointNotFoundException)
            {
                // Nothing to restore with.
            }
        }
    }

    /// <summary>True when the policy was changed, with the state the process had before in
    /// <paramref name="before"/>. False when the host has already set the timer-resolution policy itself, in either
    /// direction, or when Windows refuses the call.</summary>
    private static bool TryOptOutOfTimerResolutionThrottling(out ProcessPowerThrottlingState before)
    {
        before = new ProcessPowerThrottlingState { Version = ProcessPowerThrottlingCurrentVersion };

        try
        {
            IntPtr process = GetCurrentProcess();
            uint size = (uint)Marshal.SizeOf<ProcessPowerThrottlingState>();

            if (!GetProcessInformation(process, ProcessPowerThrottling, ref before, size))
                return false;

            if ((before.ControlMask & ProcessPowerThrottlingIgnoreTimerResolution) != 0)
                return false;

            // Only the timer-resolution bit changes; any other policy the host chose, such as the execution-speed
            // throttling of EcoQoS, stays as it was.
            ProcessPowerThrottlingState optedOut = new()
            {
                Version = ProcessPowerThrottlingCurrentVersion,
                ControlMask = before.ControlMask | ProcessPowerThrottlingIgnoreTimerResolution,
                StateMask = before.StateMask & ~ProcessPowerThrottlingIgnoreTimerResolution
            };

            return SetProcessInformation(process, ProcessPowerThrottling, ref optedOut, size);
        }
        catch (Exception ex) when (ex is DllNotFoundException or EntryPointNotFoundException)
        {
            return false;
        }
    }

    /// <summary>Reads the process's timer-resolution throttling policy from Windows: true when the process has
    /// opted out, so Windows honors its timer-resolution request while it shows no window. Null when Windows does
    /// not answer. Test and observability only.</summary>
    internal static bool? ProcessHonorsTimerResolution()
    {
        if (!OperatingSystem.IsWindows())
            return null;

        try
        {
            ProcessPowerThrottlingState current = new() { Version = ProcessPowerThrottlingCurrentVersion };

            if (!GetProcessInformation(GetCurrentProcess(), ProcessPowerThrottling, ref current, (uint)Marshal.SizeOf<ProcessPowerThrottlingState>()))
                return null;

            return (current.ControlMask & ProcessPowerThrottlingIgnoreTimerResolution) != 0
                   && (current.StateMask & ProcessPowerThrottlingIgnoreTimerResolution) == 0;
        }
        catch (Exception ex) when (ex is DllNotFoundException or EntryPointNotFoundException)
        {
            return null;
        }
    }

    [DllImport("kernel32.dll")]
    private static extern IntPtr GetCurrentProcess();

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GetProcessInformation(IntPtr process, int informationClass, ref ProcessPowerThrottlingState information, uint size);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool SetProcessInformation(IntPtr process, int informationClass, ref ProcessPowerThrottlingState information, uint size);

    [UnsupportedOSPlatform("browser")]
    private void Run()
    {
        while (true)
        {
            Wake? fire = null;
            long fireId = 0;
            long due = 0;
            long spinUntil = 0;
            int seen = 0;

            lock (gate)
            {
                while (true)
                {
                    if (stopped)
                        return;

                    if (!queue.TryPeek(out (Wake Wake, long Id) head, out due))
                    {
                        Monitor.Wait(gate);
                        continue;
                    }

                    // Superseded by a later arm of the same partition.
                    if (head.Wake.ArmedId != head.Id)
                    {
                        queue.Dequeue();
                        continue;
                    }

                    long remaining = due - clock.GetTimestamp();
                    if (remaining <= 0)
                    {
                        queue.Dequeue();
                        head.Wake.ArmedId = 0;
                        fire = head.Wake;
                        fireId = head.Id;
                        break;
                    }

                    int sleepMs = (int)Math.Min(int.MaxValue, Math.Round(remaining / (double)stampsPerMs - KernelWaitOvershootMs, MidpointRounding.AwayFromZero));
                    if (sleepMs >= 1)
                    {
                        // An earlier arm pulses the gate and this re-evaluates the head.
                        Monitor.Wait(gate, sleepMs);
                        continue;
                    }

                    // Sub-millisecond remainder: spin outside the gate so lanes can still arm meanwhile. The
                    // generation is read under the gate, so an arm that lands after the gate is released
                    // changes it and ends the spin.
                    spinUntil = due;
                    seen = generation;
                    break;
                }
            }

            if (fire is not null)
            {
                long fired = clock.GetTimestamp();
                PartitionWriteAggregatorMetrics.WakeFired((fired - due) / (double)stampsPerMs, precise: true, fire.Flush);
                fire.Lane.Send(PartitionWriteMessage.TimerWake(fire.PartitionId, Stopwatch.GetTimestamp(), fireId));
                continue;
            }

            while (clock.GetTimestamp() < spinUntil && Volatile.Read(ref generation) == seen && !Volatile.Read(ref stopped))
                Thread.SpinWait(32);
        }
    }
}
