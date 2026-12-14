using Kahuna.Server.Tests.Simulation;
using Kommander;
using Kommander.Data;
using Kommander.Simulation.WAL;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The fence of a crashed incarnation: a log change that started before the fence ends before the fence returns,
/// and the dead incarnation changes nothing in the log after that.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestIncarnationWal
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    private static List<(int, List<RaftLog>)> Entry(long id) =>
        [(1, [new RaftLog { Id = id, Term = 1, Type = RaftLogType.Committed, Time = new HLCTimestamp(0, id, 0) }])];

    [Fact]
    public async Task Fence_WaitsForAWriteThatStarted_AndTheDeadIncarnationChangesNothingAfterTheCrash()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        SimulatedWAL wal = new(NullLogger<IRaft>.Instance, () => 0);
        IncarnationWal incarnation = new(wal);

        using ManualResetEventSlim entered = new();
        using ManualResetEventSlim release = new();
        int held = 0;

        // The first change passes the fence check and stops before it reaches the log, as a descheduled thread does.
        incarnation.BeforeChange = () =>
        {
            if (Interlocked.Exchange(ref held, 1) == 0)
            {
                entered.Set();
                release.Wait(Patience);
            }
        };

        Task<RaftOperationStatus> write = Task.Run(() => incarnation.Write(Entry(1), sync: true), ct);
        Assert.True(entered.Wait(Patience, ct));

        Task fence = Task.Run(incarnation.Fence, ct);
        await Task.Delay(200, ct);
        Assert.False(fence.IsCompleted, "The fence returned while a write of the incarnation was still running.");

        release.Set();
        Assert.Equal(RaftOperationStatus.Success, await write.WaitAsync(Patience, ct));
        await fence.WaitAsync(Patience, ct);
        Assert.True(incarnation.IsFenced);

        // The write ended before the fence, synced, so the crash image holds it.
        wal.Crash();
        Assert.Equal(1, wal.GetMaxLog(1));

        // From the fence on, every change of the dead incarnation fails and leaves the log as it is.
        Assert.Equal(RaftOperationStatus.Errored, incarnation.Write(Entry(2), sync: true));
        Assert.False(incarnation.SetMetaData("key", "value"));
        Assert.False(incarnation.PersistHardState(1, 5, "n9"));
        Assert.False(incarnation.PersistHlcFloor(1, 99));
        Assert.Equal(RaftOperationStatus.Errored, incarnation.TruncateLogsAfter(1, 0));
        Assert.Equal((RaftOperationStatus.Errored, 1L), incarnation.TruncateLogsAfterAndGetMax(1, 0));
        Assert.Equal(RaftOperationStatus.Errored, incarnation.CompactLogsOlderThan(1, 1, 10).Status);

        wal.Crash();
        Assert.Equal(1, wal.GetMaxLog(1));
        Assert.Null(wal.GetMetaData("key"));
    }
}
