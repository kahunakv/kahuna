
using Kahuna.Client;
using Kahuna.Client.Communication;
using Kahuna.Client.Communication.Native;
using Kahuna.Shared.Locks;
using Kommander.Time;

namespace Kahuna.Client.Tests;

public class TestLocks
{
    /// <summary>
    /// Per-test-case ceiling. The lock client retries MustRetry indefinitely and relies on the
    /// caller's CancellationToken to give up, so without this a stuck cluster partition hangs the
    /// test forever (and --blame-hang then aborts the whole run). The timeout cancels
    /// TestContext.Current.CancellationToken, which every client call here observes, turning a
    /// wedged server into a single failed test with a message instead of a silent run abort.
    /// </summary>
    private const int TestTimeout = 60_000;

    private const string url = "https://localhost:8082";

    private readonly string[] urls = ["https://localhost:8082", "https://localhost:8084", "https://localhost:8086"];
    
    private int total;

    private static string GetRandomLockName()
    {
        return Guid.NewGuid().ToString("N")[..10];
    }
    
    [Theory(Timeout = TestTimeout), CombinatorialData]
    public async Task TestValidateAcquireSingleLock(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest, KahunaCommunicationType.Native)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType, 
        [CombinatorialValues(LockDurability.Ephemeral, LockDurability.Persistent)] LockDurability durability,
        [CombinatorialValues(true, false)] bool upgradeUrls
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType, upgradeUrls);
        
        string lockName = GetRandomLockName();

        await using KahunaLock kLock = await client.GetOrCreateLock(lockName, 1000, durability: durability, cancellationToken: TestContext.Current.CancellationToken);

        Assert.True(kLock.IsAcquired);
        Assert.Equal(0, kLock.FencingToken);
    }
    
    [Theory(Timeout = TestTimeout), CombinatorialData]
    public async Task TestLockAcquisitionAndExpiresWithMilliseconds(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest, KahunaCommunicationType.Native)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType, 
        [CombinatorialValues(LockDurability.Ephemeral, LockDurability.Persistent)] LockDurability durability,
        [CombinatorialValues(true, false)] bool upgradeUrls
    ) 
    {
        KahunaClient client = GetClientByType(communicationType, clientType, upgradeUrls);
        
        string lockName = GetRandomLockName();

        // Attempt to acquire the same lock twice:
        KahunaLock kLock1 = await client.GetOrCreateLock(lockName, 10000, durability: durability, cancellationToken: TestContext.Current.CancellationToken);
        KahunaLock kLock2 = await client.GetOrCreateLock(lockName, 10000, durability: durability, cancellationToken: TestContext.Current.CancellationToken);

        Assert.True(kLock1.IsAcquired);
        Assert.Equal(0, kLock1.FencingToken);
        
        Assert.False(kLock2.IsAcquired);

        // Dispose the first lock so that the lock becomes available:
        await kLock1.DisposeAsync();
        await kLock2.DisposeAsync();

        // Now try acquiring the lock again:
        await using KahunaLock kLock3 = await client.GetOrCreateLock(lockName, 1000, durability: durability, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(kLock3.IsAcquired);
        Assert.Equal(1, kLock3.FencingToken);
    }
    
    [Theory(Timeout = TestTimeout), CombinatorialData]
    public async Task TestValidateAcquireLockExpiresWithTimeSpan(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest, KahunaCommunicationType.Native)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType, 
        [CombinatorialValues(LockDurability.Ephemeral, LockDurability.Persistent)] LockDurability durability,
        [CombinatorialValues(true, false)] bool upgradeUrls
    ) 
    {
        KahunaClient client = GetClientByType(communicationType, clientType, upgradeUrls);
        
        string lockName = GetRandomLockName();

        KahunaLock kLock = await client.GetOrCreateLock(lockName, TimeSpan.FromSeconds(1), durability: durability, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(kLock.IsAcquired);
        Assert.Equal(0, kLock.FencingToken);

        await kLock.DisposeAsync();

        await using KahunaLock kLock2 = await client.GetOrCreateLock(lockName, TimeSpan.FromSeconds(1), durability: durability, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(kLock2.IsAcquired);
        Assert.Equal(1, kLock2.FencingToken);
    }
    
    [Theory(Timeout = TestTimeout), CombinatorialData]
    public async Task TestValidateAcquireLockExpires4(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest, KahunaCommunicationType.Native)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType, 
        [CombinatorialValues(LockDurability.Ephemeral, LockDurability.Persistent)] LockDurability durability,
        [CombinatorialValues(true, false)] bool upgradeUrls
    ) 
    {
        KahunaClient client = GetClientByType(communicationType, clientType, upgradeUrls);
        
        string lockName = GetRandomLockName();

        KahunaLock kLock = await client.GetOrCreateLock(
            lockName, 
            expiryTime: 1000, 
            waitTime: 1000, 
            retryTime: 500,
            durability: durability, 
            TestContext.Current.CancellationToken
        );
        
        Assert.True(kLock.IsAcquired);
        Assert.Equal(0, kLock.FencingToken);

        await kLock.DisposeAsync();

        await using KahunaLock kLock2 = await client.GetOrCreateLock(lockName, TimeSpan.FromSeconds(1), durability: durability, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(kLock2.IsAcquired);
        Assert.Equal(1, kLock2.FencingToken);
    }
    
    [Theory(Timeout = TestTimeout), CombinatorialData]
    public async Task TestValidateAcquireLockExpiresRace(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest, KahunaCommunicationType.Native)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType, 
        [CombinatorialValues(LockDurability.Ephemeral, LockDurability.Persistent)] LockDurability durability,
        [CombinatorialValues(true, false)] bool upgradeUrls
    ) 
    {
        KahunaClient client = GetClientByType(communicationType, clientType, upgradeUrls);
        
        List<Task> tasks = new(10);

        for (int i = 0; i < 10; i++)
            tasks.Add(AcquireLockConcurrently(client, durability, TestContext.Current.CancellationToken));

        await Task.WhenAll(tasks);
    }

    private static async Task AcquireLockConcurrently(KahunaClient client, LockDurability durability, CancellationToken cancellationToken)
    {
        string lockName = GetRandomLockName();

        KahunaLock kLock = await client.GetOrCreateLock(
            lockName,
            expiry: TimeSpan.FromSeconds(5),
            wait: TimeSpan.FromSeconds(5),
            retry: TimeSpan.FromMilliseconds(500),
            durability: durability,
            cancellationToken: cancellationToken
        );

        Assert.True(kLock.IsAcquired);
        Assert.Equal(0, kLock.FencingToken);

        await kLock.DisposeAsync();

        await using KahunaLock kLock2 = await client.GetOrCreateLock(lockName, TimeSpan.FromSeconds(5), durability: durability, cancellationToken: cancellationToken);
        Assert.True(kLock2.IsAcquired);
        Assert.Equal(1, kLock2.FencingToken);
    }
    
    [Theory(Timeout = TestTimeout), CombinatorialData]
    public async Task TestValidateAcquireSameLockExpiresRace(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest, KahunaCommunicationType.Native)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType, 
        [CombinatorialValues(LockDurability.Ephemeral, LockDurability.Persistent)] LockDurability durability,
        [CombinatorialValues(true, false)] bool upgradeUrls
    ) 
    {
        KahunaClient client = GetClientByType(communicationType, clientType, upgradeUrls);
        
        string lockName = GetRandomLockName();
        
        List<Task> tasks = new(10);

        for (int i = 0; i < 10; i++)
            tasks.Add(AcquireSameLockConcurrently(lockName, client, durability, TestContext.Current.CancellationToken));

        await Task.WhenAll(tasks);

        Assert.Equal(10, total);
    }

    private async Task AcquireSameLockConcurrently(string lockName, KahunaClient client, LockDurability durability, CancellationToken cancellationToken)
    {
        using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        
        cts.CancelAfter(TimeSpan.FromSeconds(10));
        
        await using KahunaLock kLock = await client.GetOrCreateLock(
            lockName, 
            expiry: TimeSpan.FromSeconds(10), 
            wait: TimeSpan.FromSeconds(11),
            retry: TimeSpan.FromMilliseconds(500),
            durability: durability,
            cancellationToken: cts.Token
        );
        
        if (!kLock.IsAcquired)
            return;

        Interlocked.Increment(ref total);
    }
    
    [Theory(Timeout = TestTimeout), CombinatorialData]
    public async Task TestValidateAcquireAndExtendLock(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest, KahunaCommunicationType.Native)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType, 
        [CombinatorialValues(LockDurability.Ephemeral, LockDurability.Persistent)] LockDurability durability,
        [CombinatorialValues(true, false)] bool upgradeUrls
    ) 
    {
        KahunaClient client = GetClientByType(communicationType, clientType, upgradeUrls);
        
        string lockName = GetRandomLockName();

        await using KahunaLock kLock = await client.GetOrCreateLock(lockName, 10000, durability: durability, cancellationToken: TestContext.Current.CancellationToken);

        Assert.True(kLock.IsAcquired);
        Assert.Equal(0, kLock.FencingToken);
        
        (bool extended, long fencingToken) = await kLock.TryExtend(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        Assert.True(extended);
        Assert.Equal(kLock.FencingToken, fencingToken);

        KahunaLockInfo? lockInfo = await client.GetLockInfo(lockName, durability, cancellationToken: TestContext.Current.CancellationToken);
        Assert.NotNull(lockInfo);
        
        Assert.Equal(lockInfo.Owner, kLock.Owner);
        HLCTimestamp expires = lockInfo.Expires;
        
        (extended, fencingToken) = await kLock.TryExtend(TimeSpan.FromSeconds(20), TestContext.Current.CancellationToken);
        Assert.True(extended);
        Assert.Equal(kLock.FencingToken, fencingToken);
        
        lockInfo = await client.GetLockInfo(lockName, durability, cancellationToken: TestContext.Current.CancellationToken);
        Assert.NotNull(lockInfo);
        
        Assert.Equal(lockInfo.Owner, kLock.Owner);
        Assert.True(lockInfo.Expires - expires > TimeSpan.Zero);
        
        //Assert.Equal(lockInfo.Expires > DateTime.UtcNow, true);
    }
    
    [Theory(Timeout = TestTimeout), CombinatorialData]
    public async Task TestAcquireLockAndGetInfo(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest, KahunaCommunicationType.Native)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType, 
        [CombinatorialValues(LockDurability.Ephemeral, LockDurability.Persistent)] LockDurability durability,
        [CombinatorialValues(true, false)] bool upgradeUrls
    ) 
    {
        KahunaClient client = GetClientByType(communicationType, clientType, upgradeUrls);
        
        string lockName = GetRandomLockName();

        await using KahunaLock kLock = await client.GetOrCreateLock(lockName, 10000, durability: durability, cancellationToken: TestContext.Current.CancellationToken);

        Assert.True(kLock.IsAcquired);
        Assert.Equal(0, kLock.FencingToken);
        
        (bool extended, long fencingToken) = await kLock.TryExtend(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        Assert.True(extended);
        Assert.Equal(kLock.FencingToken, fencingToken);

        KahunaLockInfo? lockInfo = await kLock.GetInfo(TestContext.Current.CancellationToken);
        Assert.NotNull(lockInfo);
        
        Assert.Equal(lockInfo.Owner, kLock.Owner);
        HLCTimestamp expires = lockInfo.Expires;
        
        (extended, fencingToken) = await kLock.TryExtend(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        Assert.True(extended);
        Assert.Equal(kLock.FencingToken, fencingToken);
        
        lockInfo = await kLock.GetInfo(TestContext.Current.CancellationToken);
        Assert.NotNull(lockInfo);
        
        Assert.Equal(lockInfo.Owner, kLock.Owner);
        // Both extensions ask for the same time and can occur in the same millisecond. The counter of the timestamp
        // then puts them in order, and a difference in milliseconds is zero.
        Assert.True(lockInfo.Expires > expires, $"the second extension must move the expiry: {expires} -> {lockInfo.Expires}");
        
        //Assert.Equal(lockInfo.Expires > DateTime.UtcNow, true);
    }
    
    private KahunaClient GetClientByType(KahunaCommunicationType communicationType, KahunaClientType clientType, bool _)
    {
        return clientType switch
        {
            KahunaClientType.SingleEndpoint => new(url, null, GetCommunicationByType(communicationType),null),
            KahunaClientType.PoolOfEndpoints => new(urls, null, GetCommunicationByType(communicationType)),
            _ => throw new ArgumentOutOfRangeException(nameof(clientType), clientType, null)
        };
    }

    private static IKahunaCommunication GetCommunicationByType(KahunaCommunicationType communicationType)
    {
        return communicationType switch
        {
            KahunaCommunicationType.Grpc => new GrpcCommunication(new() { AllowInsecureCertificateValidation = true }, null),
            KahunaCommunicationType.Rest => new RestCommunication(null, new() { AllowInsecureCertificateValidation = true }),
            KahunaCommunicationType.Native => new NativeCommunication(new() { AllowInsecureCertificateValidation = true }, null) { RequireNativeEndpoint = true },
            _ => throw new ArgumentOutOfRangeException(nameof(communicationType), communicationType, null)
        };
    }
}
