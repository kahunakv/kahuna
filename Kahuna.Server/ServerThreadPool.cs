
namespace Kahuna.Server;

/// <summary>
/// Applies --thread-pool-min-threads to the thread pool of the server process.
/// <para>
/// Below its minimum the pool starts a worker thread at once when work waits and no worker is free. Above it
/// the pool adds threads slowly, from its own measure of throughput. With a minimum far above the core count,
/// each burst of requests adds threads that then stay idle or use CPU in their spin wait, so the default keeps
/// the runtime minimum, which is the core count.
/// </para>
/// </summary>
public static class ServerThreadPool
{
    /// <summary>
    /// Sets the minimum worker thread count of the process. 0 keeps the runtime minimum. The minimum of I/O
    /// completion threads does not change: socket completions run on worker threads.
    /// </summary>
    /// <exception cref="KahunaServerException">The value is negative, or the runtime refuses it.</exception>
    public static void ApplyMinimum(int minWorkerThreads)
    {
        if (minWorkerThreads < 0)
            throw new KahunaServerException(
                $"--thread-pool-min-threads must not be negative (0 keeps the runtime minimum), got {minWorkerThreads}.");

        if (minWorkerThreads == 0)
            return;

        ThreadPool.GetMinThreads(out int currentWorkerThreads, out int minIoThreads);

        if (ThreadPool.SetMinThreads(minWorkerThreads, minIoThreads))
            return;

        ThreadPool.GetMaxThreads(out int maxWorkerThreads, out _);

        throw new KahunaServerException(
            $"The runtime refused --thread-pool-min-threads {minWorkerThreads}. It refuses a value above the thread pool " +
            $"maximum of {maxWorkerThreads}, and every other value when a runtime setting fixes the minimum " +
            $"(System.Threading.ThreadPool.MinThreads or DOTNET_ThreadPool_ForceMinWorkerThreads). " +
            $"The minimum is now {currentWorkerThreads}.");
    }
}
