
using CommandLine;

namespace Kahuna.Server.Tests;

/// <summary>
/// --thread-pool-min-threads reaches the thread pool of the process: 0 keeps the runtime minimum, a positive
/// value sets the worker minimum, and a value the runtime cannot take stops the start with a message.
/// <para>
/// The minimum is process-wide. The test that sets it puts the old value back, and no other test class changes it.
/// </para>
/// </summary>
public sealed class TestServerThreadPool
{
    [Fact]
    public void TheOptionDefaultsToZeroAndTakesAValue()
    {
        Assert.Equal(0, Parse().ThreadPoolMinThreads);
        Assert.Equal(64, Parse("--thread-pool-min-threads", "64").ThreadPoolMinThreads);
    }

    [Fact]
    public void ZeroKeepsTheRuntimeMinimum()
    {
        ThreadPool.GetMinThreads(out int workerBefore, out int ioBefore);

        ServerThreadPool.ApplyMinimum(0);

        ThreadPool.GetMinThreads(out int workerAfter, out int ioAfter);
        Assert.Equal(workerBefore, workerAfter);
        Assert.Equal(ioBefore, ioAfter);
    }

    [Fact]
    public void APositiveValueSetsTheWorkerMinimumAndKeepsTheIoMinimum()
    {
        ThreadPool.GetMinThreads(out int workerBefore, out int ioBefore);

        try
        {
            ServerThreadPool.ApplyMinimum(workerBefore + 1);

            ThreadPool.GetMinThreads(out int workerAfter, out int ioAfter);
            Assert.Equal(workerBefore + 1, workerAfter);
            Assert.Equal(ioBefore, ioAfter);
        }
        finally
        {
            Assert.True(ThreadPool.SetMinThreads(workerBefore, ioBefore));
        }
    }

    [Fact]
    public void ANegativeValueIsRefusedAndTheMinimumDoesNotChange()
    {
        ThreadPool.GetMinThreads(out int workerBefore, out _);

        KahunaServerException refusal = Assert.Throws<KahunaServerException>(() => ServerThreadPool.ApplyMinimum(-1));

        Assert.Contains("--thread-pool-min-threads must not be negative", refusal.Message, StringComparison.Ordinal);
        ThreadPool.GetMinThreads(out int workerAfter, out _);
        Assert.Equal(workerBefore, workerAfter);
    }

    [Fact]
    public void AValueAboveTheMaximumIsRefusedWithTheMaximumInTheMessage()
    {
        ThreadPool.GetMinThreads(out int workerBefore, out _);
        ThreadPool.GetMaxThreads(out int maxWorker, out _);

        KahunaServerException refusal = Assert.Throws<KahunaServerException>(() => ServerThreadPool.ApplyMinimum(maxWorker + 1));

        Assert.Contains($"The runtime refused --thread-pool-min-threads {maxWorker + 1}", refusal.Message, StringComparison.Ordinal);
        Assert.Contains($"maximum of {maxWorker}", refusal.Message, StringComparison.Ordinal);
        ThreadPool.GetMinThreads(out int workerAfter, out _);
        Assert.Equal(workerBefore, workerAfter);
    }

    private static KahunaCommandLineOptions Parse(params string[] args)
    {
        ParserResult<KahunaCommandLineOptions> result = Parser.Default.ParseArguments<KahunaCommandLineOptions>(args);

        Assert.Equal(ParserResultType.Parsed, result.Tag);
        return result.Value;
    }
}
