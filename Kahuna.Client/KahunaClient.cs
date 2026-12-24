
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.ExceptionServices;
using System.Text;
using Grpc.Core;
using Kahuna.Client.Communication;
using Kahuna.Client.Communication.Native;
using Kahuna.Client.Routing;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.Routing;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;
using Kahuna.Shared.Sequences;
using Kommander.Diagnostics;
using Kommander.Time;
using Microsoft.Extensions.Logging;

// ReSharper disable ConvertToAutoProperty
// ReSharper disable ConvertToAutoPropertyWhenPossible

namespace Kahuna.Client;

/// <summary>
/// Represents a client for interacting with the Kahuna locking and key-value system.
///
/// <para>Dispose the client when it is no longer used. It closes the connections of a transport the client created,
/// such as the native connections of <see cref="KahunaTransport.Native"/>. A transport passed to the constructor
/// belongs to the caller, and the client does not dispose it.</para>
/// </summary>
public class KahunaClient : IDisposable
{
    private readonly string[] urls;

    // The transport the client created and disposes; null when the caller passed one.
    private readonly IDisposable? ownedTransport;

    private int disposed;

    /// <summary>
    /// Creates a 32-byte ASCII lock-owner token from a new GUID without allocating an intermediate string.
    /// </summary>
    internal static byte[] NewLockOwner()
    {
        byte[] owner = new byte[32];
        Span<char> chars = stackalloc char[32];
        Guid.NewGuid().TryFormat(chars, out _, "N");
        Encoding.ASCII.GetBytes(chars, owner);
        return owner;
    }

    private readonly ILogger<KahunaClient>? logger;

    private readonly IKahunaCommunication communication;

    /// <summary>The same transport and endpoint state, with no wait between attempts.</summary>
    private readonly IKahunaCommunication briefCommunication;

    /// <summary>
    /// Learns and reuses destinations. Null in <see cref="KahunaRoutingMode.RoundRobin"/> — the
    /// default — so an operation on that mode reaches its transport through exactly the code it
    /// always did, with no route lookup and no per-operation state.
    /// </summary>
    private readonly ClientRouteResolver? router;

    /// <summary>Reads routing metadata from a node. Null when a caller-supplied transport does not implement it.</summary>
    private readonly IKahunaRoutingTransport? routingTransport;

    private int currentServer;

    /// <summary>How many times a transaction may lose against another one before the client gives up.</summary>
    private const int MaxTransactionConflicts = 10;
    
    internal IKahunaCommunication Communication => communication;

    /// <summary>
    /// Runs a script with no wait for an election: a caller with its own retry limit and failure policy, such as a rate
    /// limiter, must learn of a refusal at once. A request that did not reach a node still goes to another endpoint.
    /// </summary>
    internal Task<KahunaKeyValueTransactionResult> ExecuteScriptWithoutWait(byte[] script, string? hash, List<KeyValueParameter>? parameters, CancellationToken cancellationToken) =>
        briefCommunication.TryExecuteKeyValueTransactionScript(GetRoundRobinUrl(), script, hash, parameters, cancellationToken);
    
    internal KahunaOptions Options { private set; get; }

    /// <summary>The routing cache, for tests and diagnostics. Null unless routing is enabled.</summary>
    internal ClientRouteResolver? Router => router;

    private KahunaRoutingMode effectiveRouting;

    /// <summary>
    /// The mode actually in force, with <see cref="KahunaRoutingMode.Auto"/> already resolved. What
    /// a caller should read when it wants to know how this client routes.
    /// </summary>
    public KahunaRoutingMode EffectiveRouting => effectiveRouting;

    /// <summary>
    /// Resolves <see cref="KahunaRoutingMode.Auto"/> against the number of endpoints the client was
    /// given. An explicit mode is returned unchanged.
    ///
    /// <para>
    /// A single-endpoint client is left on rotation because it could not act on most hints anyway: a
    /// hint names whichever node owns the resource, and only configured endpoints are dialled, so
    /// hints naming the other nodes are refused. It would keep a cache it could rarely use.
    /// </para>
    /// </summary>
    private static KahunaRoutingMode ResolveRoutingMode(KahunaRoutingMode configured, int endpointCount) =>
        configured != KahunaRoutingMode.Auto
            ? configured
            : endpointCount > 1
                ? KahunaRoutingMode.Learned
                : KahunaRoutingMode.RoundRobin;

    /// <summary>
    /// The endpoint to send an operation on <paramref name="resource"/> to: the destination this
    /// client has learned or resolved for it, and otherwise the next endpoint in rotation.
    /// <para>
    /// A learned destination is an efficiency choice, never an authority claim. Whichever node
    /// receives the request resolves the resource itself, so a stale answer here costs an inter-node
    /// forward and cannot change the outcome.
    /// </para>
    /// </summary>
    private string GetUrlFor(KahunaRoutingDomain domain, string resource)
    {
        ClientRouteResolver? resolver = router;

        if (resolver is null)
            return GetRoundRobinUrl();

        return resolver.Select(domain, resource) ?? GetRoundRobinUrl();
    }

    /// <summary>
    /// The endpoint a lock handle should use for a follow-up operation on its own resource.
    ///
    /// <para>
    /// A handle that recorded where it was served keeps that affinity when
    /// <see cref="KahunaOptions.UpgradeUrls"/> asked for it — that is its documented intent and it
    /// takes precedence over a learned route. The affinity still passes the endpoint policy and the
    /// failure cooldown, so a handle cannot dial an address the operator never configured, and stops
    /// aiming at a node that has just stopped answering. Anything unusable falls through to the
    /// ordinary routed path.
    /// </para>
    /// </summary>
    internal string GetLockUrl(string resource, string? servedFrom)
    {
        if (!Options.UpgradeUrls || string.IsNullOrEmpty(servedFrom))
            return GetUrlFor(KahunaRoutingDomain.Lock, resource);

        ClientRouteResolver? resolver = router;

        if (resolver is null)
            return servedFrom;

        return resolver.TryUseAffinity(servedFrom) ?? GetUrlFor(KahunaRoutingDomain.Lock, resource);
    }

    /// <summary>
    /// Builds the route resolver for this client, or null when routing is off. Also hands the
    /// resolver to the transport, which is where response hints are read and transport failures are
    /// seen. A transport from outside this assembly implements neither hook, so it keeps working
    /// unchanged and its client stays on endpoint rotation.
    /// </summary>
    private ClientRouteResolver? BuildRouter(IKahunaCommunication transport)
    {
        effectiveRouting = ResolveRoutingMode(Options.Routing, urls.Length);

        if (effectiveRouting == KahunaRoutingMode.RoundRobin)
            return null;

        ClientRouteResolver resolver = new(
            effectiveRouting,
            new RouteCache(Options.RouteCacheCapacity, Options.RouteHintLifetime),
            new RoutingEndpointPolicy(urls, Options.RoutingEndpointMap, Options.AllowUnlistedRoutingEndpoints),
            routingTransport,
            GetRoundRobinUrl,
            Options.RoutingMetadataLifetime,
            Options.RoutingEndpointCooldown,
            logger);

        if (transport is IKahunaRouteSinkReceiver receiver)
            receiver.RouteSink = resolver;

        return resolver;
    }
    
    private static IKahunaCommunication CreateTransport(KahunaOptions options, ILogger? logger) =>
        options.Transport == KahunaTransport.Native
            ? new NativeCommunication(options, logger)
            : new GrpcCommunication(options, logger);

    /// <summary>
    /// Constructor
    /// </summary>
    /// <param name="url">Kahuna's server endpoint</param>
    /// <param name="logger">Logger</param>
    /// <param name="communication">An instance of one of the built-in communicators or a custom one</param>
    /// <param name="options">Client options</param>
    public KahunaClient(string url, ILogger<KahunaClient>? logger = null, IKahunaCommunication? communication = null, KahunaOptions? options = null)
    {
        this.urls = [url];
        this.logger = logger;
        this.Options = options ?? new();
        IKahunaCommunication transport = communication ?? CreateTransport(Options, logger);
        this.ownedTransport = communication is null ? transport as IDisposable : null;
        ClientEndpoints endpoints = new(this.urls, Options.RoutingEndpointCooldown);
        this.communication = new InstrumentedKahunaCommunication(new RetryingKahunaCommunication(transport, endpoints, Options.RetryTimeout));
        this.briefCommunication = new InstrumentedKahunaCommunication(new RetryingKahunaCommunication(transport, endpoints, TimeSpan.Zero));
        this.routingTransport = transport as IKahunaRoutingTransport;
        this.router = BuildRouter(transport);
    }
    
    /// <summary>
    /// Constructor
    /// </summary>
    /// <param name="url">Kahuna's server endpoints</param>
    /// <param name="logger">Logger</param>
    /// <param name="communication">An instance of one of the built-in communicators or a custom one</param>
    /// <param name="options">Wheter the client must try to upgrade the ref objects to point directly to leaders</param>
    public KahunaClient(string[] urls, ILogger<KahunaClient>? logger = null, IKahunaCommunication? communication = null, KahunaOptions? options = null)
    {
        this.urls = urls;
        this.logger = logger;
        this.Options = options ?? new();
        IKahunaCommunication transport = communication ?? CreateTransport(Options, logger);
        this.ownedTransport = communication is null ? transport as IDisposable : null;
        ClientEndpoints endpoints = new(this.urls, Options.RoutingEndpointCooldown);
        this.communication = new InstrumentedKahunaCommunication(new RetryingKahunaCommunication(transport, endpoints, Options.RetryTimeout));
        this.briefCommunication = new InstrumentedKahunaCommunication(new RetryingKahunaCommunication(transport, endpoints, TimeSpan.Zero));
        this.routingTransport = transport as IKahunaRoutingTransport;
        this.router = BuildRouter(transport);
    }

    /// <summary>Closes the connections of the transport the client created. A second call does nothing.</summary>
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>Releases the transport the client created when <paramref name="disposing"/> is true.</summary>
    protected virtual void Dispose(bool disposing)
    {
        if (!disposing || Interlocked.Exchange(ref disposed, 1) != 0)
            return;

        ownedTransport?.Dispose();
    }

    /// <summary>
    /// Attempts to acquire a lock on a specified resource.
    /// </summary>
    /// <param name="resource">The name of the resource to lock.</param>
    /// <param name="owner">The identifier representing the entity attempting to acquire the lock.</param>
    /// <param name="expiryTime">The duration for which the lock is held before it expires.</param>
    /// <param name="durability">The durability level of the lock.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task representing the asynchronous operation. The result is a tuple containing the lock acquisition result, fencing token, and the server URL from which the lock was served.</returns>
    private async Task<(KahunaLockAcquireResult, long, string?)> TryAcquireLock(string resource, byte[] owner, TimeSpan expiryTime, LockDurability durability, CancellationToken cancellationToken = default)
    {
        return await communication.TryAcquireLock(
            GetUrlFor(KahunaRoutingDomain.Lock, resource), 
            resource, 
            owner, 
            (int)expiryTime.TotalMilliseconds, 
            durability, 
            cancellationToken
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Attempts to acquire a lock on a resource by periodically retrying within a specified wait time.
    /// </summary>
    /// <param name="resource">The resource identifier to acquire the lock for.</param>
    /// <param name="expiryTime">The time span after which the lock will expire if not manually released.</param>
    /// <param name="wait">The maximum duration to attempt acquiring the lock.</param>
    /// <param name="retry">The interval between each acquisition attempt within the wait duration.</param>
    /// <param name="durability">The durability level of the lock (e.g., Ephemeral, Persistent, or ReplicationConsistent).</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>Returns an instance of <see cref="KahunaLock"/> representing the acquired lock, or a failed lock instance if acquisition was unsuccessful within the specified wait time.</returns>
    private async Task<KahunaLock> PeriodicallyTryAcquireLock(
        string resource,
        TimeSpan expiryTime,
        TimeSpan wait,
        TimeSpan retry,
        LockDurability durability,
        CancellationToken cancellationToken = default
    )
    {
        byte[] owner = NewLockOwner();
        
        ValueStopwatch stopWatch = ValueStopwatch.StartNew();
        
        long fencingToken = -1;
        string? servedFrom = null;
        KahunaLockAcquireResult result = KahunaLockAcquireResult.Error;

        while (stopWatch.GetElapsedTime() < wait)
        {
            try
            {
                (result, fencingToken, servedFrom) = await TryAcquireLock(resource, owner, expiryTime, durability, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (cancellationToken.IsCancellationRequested && IsCancellationException(ex))
            {
                throw new OperationCanceledException("Operation cancelled", ex, cancellationToken);
            }

            if (result != KahunaLockAcquireResult.Success)
            {
                await Task.Delay((int)Math.Max(100, retry.TotalMilliseconds + Random.Shared.Next(-50, 50)), cancellationToken).ConfigureAwait(false);
                continue;
            }

            return new(this, resource, result, owner, durability, fencingToken, servedFrom);
        }

        return new(this, resource, result, null, durability, fencingToken, servedFrom);
    }

    /// <summary>
    /// Attempts to acquire a single-use lock for a specified resource with a defined expiry time and durability.
    /// </summary>
    /// <param name="resource">The name of the resource to lock.</param>
    /// <param name="expiryTime">The expiry time for the lock, in milliseconds.</param>
    /// <param name="durability">The durability level of the lock.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A <see cref="KahunaLock"/> instance representing the acquired lock.</returns>
    private async Task<KahunaLock> SingleTimeTryAcquireLock(string resource, int expiryTime, LockDurability durability, CancellationToken cancellationToken = default)
    {
        byte[] owner = NewLockOwner();

        (KahunaLockAcquireResult result, long fencingToken, string? servedFrom) = await TryAcquireLock(
            resource, 
            owner, 
            TimeSpan.FromMilliseconds(expiryTime), 
            durability, 
            cancellationToken
        ).ConfigureAwait(false);

        return new(this, resource, result, owner, durability, fencingToken, servedFrom);
    }

    /// <summary>
    /// Attempts to acquire a single-use lock on the specified resource.
    /// </summary>
    /// <param name="resource">The resource identifier to be locked.</param>
    /// <param name="expiryTime">The duration for which the lock is valid before it expires.</param>
    /// <param name="durability">The durability type of the lock (e.g., ephemeral, persistent).</param>
    /// <param name="cancellationToken">A token to observe while waiting for the lock acquisition to complete.</param>
    /// <returns>Returns a <see cref="KahunaLock"/> object representing the acquired lock, including lock details and metadata.</returns>
    private async Task<KahunaLock> SingleTimeTryAcquireLock(string resource, TimeSpan expiryTime, LockDurability durability, CancellationToken cancellationToken = default)
    {
        byte[] owner = NewLockOwner();

        (KahunaLockAcquireResult result, long fencingToken, string? servedFrom) = await TryAcquireLock(resource, owner, expiryTime, durability, cancellationToken).ConfigureAwait(false);

        return new(this, resource, result, owner, durability, fencingToken, servedFrom);
    }

    /// <summary>
    /// Acquires or creates a lock for the specified resource with the given parameters.    
    /// If the lock can't be acquired immediately, it will try to acquire it periodically.
    /// </summary>
    /// <param name="resource">The unique identifier for the resource the lock is being applied to.</param>
    /// <param name="expiryTime">The lock duration in milliseconds before it expires. Default is 30000 ms.</param>
    /// <param name="waitTime">The maximum time in milliseconds to wait to acquire the lock if unavailable. Default is 0 ms.</param>
    /// <param name="retryTime">The time in milliseconds to wait before retrying to acquire the lock. Default is 0 ms.</param>
    /// <param name="durability">Specifies whether the lock is ephemeral or persistent. Default is persistent.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task representing the asynchronous operation. The task result contains the acquired <see cref="KahunaLock"/>.</returns>
    public async Task<KahunaLock> GetOrCreateLock(
        string resource, 
        int expiryTime = 30000, 
        int waitTime = 0, 
        int retryTime = 0, 
        LockDurability durability = LockDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        TimeSpan expiry = TimeSpan.FromMilliseconds(expiryTime);
        TimeSpan wait = TimeSpan.FromMilliseconds(waitTime);
        TimeSpan retry = TimeSpan.FromMilliseconds(retryTime);

        return await GetOrCreateLock(resource, expiry, wait, retry, durability, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Gets or creates a lock on a resource with a given expiry time.
    /// If the lock can't be acquired immediately, it will try to acquire it periodically 
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="expiry"></param>
    /// <param name="wait"></param>
    /// <param name="retry"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    /// <exception cref="KahunaException"></exception>
    public async Task<KahunaLock> GetOrCreateLock(string resource, TimeSpan expiry, TimeSpan wait, TimeSpan retry, LockDurability durability = LockDurability.Persistent, CancellationToken cancellationToken = default)
    {        
        if (wait == TimeSpan.Zero)
            return await SingleTimeTryAcquireLock(resource, expiry, durability, cancellationToken).ConfigureAwait(false);
        
        if (retry == TimeSpan.Zero)
            throw new KahunaException("Retry cannot be zero", LockResponseType.InvalidInput);
        
        return await PeriodicallyTryAcquireLock(resource, expiry, wait, retry, durability, cancellationToken).ConfigureAwait(false);
    }

    private static bool IsCancellationException(Exception exception)
    {
        for (Exception? current = exception; current is not null; current = current.InnerException)
        {
            if (current is OperationCanceledException)
                return true;

            if (current is RpcException { StatusCode: StatusCode.Cancelled })
                return true;
        }

        return false;
    }
    
    /// <summary>
    /// Gets or creates a lock on a resource with a given expiry time.
    /// Gives up immediately if the lock is not available 
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="expiry"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public async Task<KahunaLock> GetOrCreateLock(string resource, int expiry, LockDurability durability = LockDurability.Persistent, CancellationToken cancellationToken = default)
    {
        return await SingleTimeTryAcquireLock(resource, expiry, durability, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Gets or creates a lock on a resource with a given expiry time.
    /// Gives up immediately if the lock is not available 
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="expiry"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public async Task<KahunaLock> GetOrCreateLock(string resource, TimeSpan expiry, LockDurability durability = LockDurability.Persistent, CancellationToken cancellationToken = default)
    {
        return await SingleTimeTryAcquireLock(resource, expiry, durability, cancellationToken).ConfigureAwait(false);
    }
    
    /// <summary>
    /// Tried to extend the lock by the specified duration
    /// Returns true if the lock was successfully extended, false otherwise 
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="owner"></param>
    /// <param name="duration"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public Task<(bool, long)> TryExtendLock(string resource, byte[] owner, TimeSpan duration, LockDurability durability = LockDurability.Persistent, CancellationToken cancellationToken = default)
    {
        try
        {
            return communication.TryExtendLock(GetUrlFor(KahunaRoutingDomain.Lock, resource), resource, owner, (int)duration.TotalMilliseconds, durability, cancellationToken);
        }
        catch (Exception exception)
        {
            return FromSynchronousFailure<(bool, long)>(exception);
        }
    }
    
    /// <summary>
    /// Tried to extend the lock by the specified duration
    /// Returns true if the lock was successfully extended, false otherwise 
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="owner"></param>
    /// <param name="durationMs"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public Task<(bool, long)> TryExtendLock(string resource, byte[] owner, int durationMs, LockDurability durability = LockDurability.Persistent, CancellationToken cancellationToken = default)
    {
        try
        {
            return communication.TryExtendLock(GetUrlFor(KahunaRoutingDomain.Lock, resource), resource, owner, durationMs, durability, cancellationToken);
        }
        catch (Exception exception)
        {
            return FromSynchronousFailure<(bool, long)>(exception);
        }
    }
    
    /// <summary>
    /// Tried to extend the lock by the specified duration
    /// Returns true if the lock was successfully extended, false otherwise 
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="owner"></param>
    /// <param name="durationMs"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public Task<(bool, long)> TryExtendLock(string resource, string owner, int durationMs, LockDurability durability = LockDurability.Persistent, CancellationToken cancellationToken = default)
    {
        try
        {
            return communication.TryExtendLock(GetUrlFor(KahunaRoutingDomain.Lock, resource), resource, Encoding.UTF8.GetBytes(owner), durationMs, durability, cancellationToken);
        }
        catch (Exception exception)
        {
            return FromSynchronousFailure<(bool, long)>(exception);
        }
    }
    
    /// <summary>
    /// Tried to extend the lock by the specified duration
    /// Returns true if the lock was successfully extended, false otherwise 
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="owner"></param>
    /// <param name="durationMs"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public Task<(bool, long)> TryExtendLock(string resource, string owner, TimeSpan duration, LockDurability durability = LockDurability.Persistent, CancellationToken cancellationToken = default)
    {
        try
        {
            return communication.TryExtendLock(GetUrlFor(KahunaRoutingDomain.Lock, resource), resource, Encoding.UTF8.GetBytes(owner), (int)duration.TotalMilliseconds, durability, cancellationToken);
        }
        catch (Exception exception)
        {
            return FromSynchronousFailure<(bool, long)>(exception);
        }
    }
    
    /// <summary>
    /// Unlocks a lock on a resource if the owner is the current lock owner
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="owner"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public Task<bool> Unlock(string resource, byte[] owner, LockDurability durability = LockDurability.Persistent, CancellationToken cancellationToken = default)
    {
        try
        {
            return communication.TryUnlock(GetUrlFor(KahunaRoutingDomain.Lock, resource), resource, owner, durability, cancellationToken);
        }
        catch (Exception exception)
        {
            return FromSynchronousFailure<bool>(exception);
        }
    }
    
    /// <summary>
    /// Unlocks a lock on a resource if the owner is the current lock owner
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="owner"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public Task<bool> Unlock(string resource, string owner, LockDurability durability = LockDurability.Persistent, CancellationToken cancellationToken = default)
    {
        try
        {
            return communication.TryUnlock(GetUrlFor(KahunaRoutingDomain.Lock, resource), resource, Encoding.UTF8.GetBytes(owner), durability, cancellationToken);
        }
        catch (Exception exception)
        {
            return FromSynchronousFailure<bool>(exception);
        }
    }
    
    /// <summary>
    /// Obtains information about an existing lock
    /// </summary>
    /// <param name="resource"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public Task<KahunaLockInfo?> GetLockInfo(string resource, LockDurability durability = LockDurability.Persistent, CancellationToken cancellationToken = default)
    {
        try
        {
            return communication.GetLock(GetUrlFor(KahunaRoutingDomain.Lock, resource), resource, durability, cancellationToken);
        }
        catch (Exception exception)
        {
            return FromSynchronousFailure<KahunaLockInfo?>(exception);
        }
    }
    
    /// <summary>
    /// Set key to hold the string value. If key already holds a value, it is overwritten
    /// </summary>
    /// <param name="key"></param>
    /// <param name="value"></param>
    /// <param name="expiryTime"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public async Task<KahunaKeyValue> SetKeyValue(string key, byte[]? value, int expiryTime = 0, KeyValueFlags flags = KeyValueFlags.Set, KeyValueDurability durability = KeyValueDurability.Persistent, CancellationToken cancellationToken = default)
    {
        (bool success, long revision, int timeElapsedMs) = await communication.TrySetKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key),
            HLCTimestamp.Zero,
            key, 
            value, 
            expiryTime, 
            flags, 
            durability, 
            cancellationToken
        ).ConfigureAwait(false);
        
        return new(this, key, success, value, revision, durability, timeElapsedMs);
    }

    /// <summary>
    /// Sets a key to the given value without archiving a historical revision entry.
    /// The revision counter still increments and conditional-set semantics are preserved,
    /// but by-revision and snapshot reads for this write return NotFound.
    /// Intended for ephemeral / cache keys where revision history is wasted overhead.
    /// </summary>
    /// <param name="key"></param>
    /// <param name="value"></param>
    /// <param name="expiryTime"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public Task<KahunaKeyValue> SetKeyValueNoRevision(string key, byte[]? value, int expiryTime = 0, KeyValueDurability durability = KeyValueDurability.Persistent, CancellationToken cancellationToken = default)
        => SetKeyValue(key, value, expiryTime, KeyValueFlags.SetNoRevision, durability, cancellationToken);

    /// <summary>
    /// Sets multiple key-value pairs in the Kahuna system.
    /// </summary>
    /// <param name="requestItems">The collection of key-value pairs to be set in the system.</param>
    /// <param name="cancellationToken">Token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public async Task<List<KahunaKeyValue>> SetManyKeyValues(IEnumerable<KahunaSetKeyValueRequestItem> requestItems, CancellationToken cancellationToken = default)
    {
        (List<KahunaSetKeyValueResponseItem> items, int timeElapsed) responses = await communication.TrySetManyKeyValues(
            GetRoundRobinUrl(),
            requestItems,
            cancellationToken
        ).ConfigureAwait(false);
        
        List<KahunaKeyValue> responseKeyValues = new(responses.items.Count);

        foreach (KahunaSetKeyValueResponseItem response in responses.items)
        {
            responseKeyValues.Add(new(
                this, 
                response.Key ?? "", 
                response.Type == KeyValueResponseType.Set, 
                response.Revision, 
                response.Durability, 
                responses.timeElapsed
            ));
        }

        return responseKeyValues;
    }

    /// <summary>
    /// Deletes multiple key-value entries in the Kahuna system.
    /// </summary>
    /// <param name="requestItems">The collection of delete requests to execute.</param>
    /// <param name="cancellationToken">Token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public async Task<List<KahunaKeyValue>> DeleteManyKeyValues(IEnumerable<KahunaDeleteKeyValueRequestItem> requestItems, CancellationToken cancellationToken = default)
    {
        (List<KahunaDeleteKeyValueResponseItem> items, int timeElapsed) responses = await communication.TryDeleteManyKeyValues(
            GetRoundRobinUrl(),
            requestItems,
            cancellationToken
        ).ConfigureAwait(false);

        List<KahunaKeyValue> responseKeyValues = new(responses.items.Count);

        foreach (KahunaDeleteKeyValueResponseItem response in responses.items)
        {
            responseKeyValues.Add(new(
                this,
                response.Key ?? "",
                response.Type == KeyValueResponseType.Deleted,
                response.Revision,
                response.Durability,
                responses.timeElapsed
            ));
        }

        return responseKeyValues;
    }

    /// <summary>
    /// Deletes multiple keys in the Kahuna system with the same durability.
    /// </summary>
    /// <param name="keys">The keys to delete.</param>
    /// <param name="durability">The durability level to apply to every request.</param>
    /// <param name="cancellationToken">Token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public Task<List<KahunaKeyValue>> DeleteManyKeyValues(
        IEnumerable<string> keys,
        KeyValueDurability durability = KeyValueDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        List<KahunaDeleteKeyValueRequestItem> requestItems = new(keys.TryGetNonEnumeratedCount(out int count) ? count : 4);

        foreach (string key in keys)
        {
            requestItems.Add(new()
            {
                TransactionId = HLCTimestamp.Zero,
                Key = key,
                Durability = durability
            });
        }

        return DeleteManyKeyValues(requestItems, cancellationToken);
    }
    
    /// <summary>
    /// Set key to hold the string value. If key already holds a value, it is overwritten
    /// </summary>
    /// <param name="key"></param>
    /// <param name="value"></param>
    /// <param name="expiryTime"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public async Task<KahunaKeyValue> SetKeyValue(
        string key, 
        string value, 
        int expiryTime = 0, 
        KeyValueFlags flags = KeyValueFlags.Set, 
        KeyValueDurability durability = KeyValueDurability.Persistent, 
        CancellationToken cancellationToken = default
    )
    {
        byte[] valueBytes = Encoding.UTF8.GetBytes(value);
        
        (bool success, long revision, int timeElapsedMs) = await communication.TrySetKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key), 
            HLCTimestamp.Zero,
            key, 
            valueBytes, 
            expiryTime, 
            flags, 
            durability, 
            cancellationToken
        ).ConfigureAwait(false);
        
        return new(this, key, success, valueBytes, revision, durability, timeElapsedMs);
    }

    /// <summary>
    /// Sets a key-value pair in the Kahuna key/value store with the specified parameters.
    /// If key already holds a value, it is overwritten.
    /// </summary>
    /// <param name="key">The key to set in the database.</param>
    /// <param name="value">The value to associate with the specified key.</param>
    /// <param name="expiryTime">The expiration time for the key-value pair.</param>
    /// <param name="flags">Optional flags for setting the key-value pair. Default is <c>KeyValueFlags.Set</c>.</param>
    /// <param name="durability">Specifies the durability level of the key-value pair. Default is <c>KeyValueDurability.Persistent</c>.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>Returns an instance of <c>KahunaKeyValue</c> containing details about the operation.</returns>
    public async Task<KahunaKeyValue> SetKeyValue(
        string key, 
        string value, 
        TimeSpan expiryTime, 
        KeyValueFlags flags = KeyValueFlags.Set, 
        KeyValueDurability durability = KeyValueDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        byte[] valueBytes = Encoding.UTF8.GetBytes(value);
        
        (bool success, long revision, int timeElapsedMs) = await communication.TrySetKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key), 
            HLCTimestamp.Zero,
            key, 
            valueBytes, 
            (int)expiryTime.TotalMilliseconds, 
            flags, 
            durability, 
            cancellationToken
        ).ConfigureAwait(false);
        
        return new(this, key, success, valueBytes, revision, durability, timeElapsedMs);
    }
    
    /// <summary>
    /// Sets a key-value pair in the storage with optional expiration and durability settings.
    /// If key already holds a value, it is overwritten.
    /// </summary>
    /// <param name="key">The key to be stored.</param>
    /// <param name="value">The value to be associated with the key. Can be null.</param>
    /// <param name="expiry">The expiration time for the key-value pair. Set to zero for no expiration.</param>
    /// <param name="flags">Flags indicating conditions for setting the key. Default is 'Set'.</param>
    /// <param name="durability">Specifies the durability of the key-value pair. Default is 'Persistent'.</param>
    /// <param name="cancellationToken">A token to cancel the operation if required.</param>
    /// <returns>A task representing the asynchronous operation. The task result contains the key-value pair information after the operation.</returns>
    public async Task<KahunaKeyValue> SetKeyValue(
        string key, 
        byte[]? value, 
        TimeSpan expiry, 
        KeyValueFlags flags = KeyValueFlags.Set, 
        KeyValueDurability durability = KeyValueDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        return await SetKeyValue(key, value, (int)expiry.TotalMilliseconds, flags, durability, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Compare-Value-And-Swap (CVAS) operation. 
    /// Attempts to compare a specified value with the current value associated with a key
    /// and, if they match, sets the key to a new value with an optional expiry time and durability setting.
    /// </summary>
    /// <param name="key">The key to be accessed or updated.</param>
    /// <param name="value">The new value to set if the comparison succeeds.</param>
    /// <param name="compareValue">The value to compare against the current value associated with the key.</param>
    /// <param name="expiryTime">The expiration time (in milliseconds) for the key-value pair. Default is 30000 milliseconds.</param>
    /// <param name="durability">Specifies whether the key-value pair is ephemeral or persistent. Default is persistent.</param>
    /// <param name="cancellationToken">Token used to propagate notification that operations should be canceled.</param>
    /// <returns>
    /// An instance of <see cref="KahunaKeyValue"/> that provides details about the operation,
    /// including whether it succeeded, the updated value, revision, and timing information.
    /// </returns>
    public async Task<KahunaKeyValue> TryCompareValueAndSetKeyValue(
        string key, 
        byte[] value, 
        byte[] compareValue, 
        int expiryTime = 30000, 
        KeyValueDurability durability = KeyValueDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        (bool success, long revision, int timeElapsedMs) = await communication.TryCompareValueAndSetKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key), 
            HLCTimestamp.Zero,
            key, 
            value, 
            compareValue, 
            expiryTime, 
            durability, 
            cancellationToken
        ).ConfigureAwait(false);
        
        return new(this, key, success, value, revision, durability, timeElapsedMs);
    }
    
    /// <summary>
    /// Compare-Value-and-Swap (CVAS) operation. 
    /// Attempts to compare a specified value with the current value associated with a key
    /// and, if they match, sets the key to a new value with an optional expiry time and durability setting.
    /// </summary>
    /// <param name="key">The key to be accessed or updated.</param>
    /// <param name="value">The new value to set if the comparison succeeds.</param>
    /// <param name="compareValue">The value to compare against the current value associated with the key.</param>
    /// <param name="expiryTime">The expiration time (in milliseconds) for the key-value pair. Default is 30000 milliseconds.</param>
    /// <param name="durability">Specifies whether the key-value pair is ephemeral or persistent. Default is persistent.</param>
    /// <param name="cancellationToken">Token used to propagate notification that operations should be canceled.</param>
    /// <returns>
    /// An instance of <see cref="KahunaKeyValue"/> that provides details about the operation,
    /// including whether it succeeded, the updated value, revision, and timing information.
    /// </returns>
    /// <summary>       
    public async Task<KahunaKeyValue> TryCompareValueAndSetKeyValue(
        string key, 
        string value, 
        string compareValue, 
        int expiryTime = 0, 
        KeyValueDurability durability = KeyValueDurability.Persistent, 
        CancellationToken cancellationToken = default
    )
    {
        byte[] valueBytes = Encoding.UTF8.GetBytes(value);
        
        (bool success, long revision, int timeElapsedMs) = await communication.TryCompareValueAndSetKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key), 
            HLCTimestamp.Zero,
            key, 
            valueBytes, 
            Encoding.UTF8.GetBytes(compareValue), 
            expiryTime, 
            durability,
            cancellationToken
        ).ConfigureAwait(false);
        
        return new(this, key, success, valueBytes, revision, durability, timeElapsedMs);
    }

    /// <summary>
    /// Compare-Revision-And-Swap (CRAS) operation. 
    /// Attempts to compare the current revision of a key and set its value if the revision matches the provided value.
    /// </summary>
    /// <param name="key">The key for which the operation is to be performed.</param>
    /// <param name="value">The value to set if the revision comparison succeeds.</param>
    /// <param name="compareRevision">The revision to compare against the current revision of the key.</param>
    /// <param name="expiryTime">The expiration time in milliseconds for the key-value pair. Defaults to 0, which implies no expiration.</param>
    /// <param name="durability">Specifies the durability type for the key. Either Persistent or Ephemeral.</param>
    /// <param name="cancellationToken">Token to observe while waiting for the task to complete. This allows the operation to be canceled.</param>
    /// <returns>A task that resolves to a <see cref="KahunaKeyValue"/> object representing the result of the operation.</returns>
    public async Task<KahunaKeyValue> TryCompareRevisionAndSetKeyValue(
        string key, 
        byte[]? value, 
        long compareRevision, 
        int expiryTime = 0, 
        KeyValueDurability durability = KeyValueDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        (bool success, long revision, int timeElapsedMs) = await communication.TryCompareRevisionAndSetKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key), 
            HLCTimestamp.Zero,
            key, 
            value, 
            compareRevision, 
            expiryTime, 
            durability,
            cancellationToken
        ).ConfigureAwait(false);
        
        return new(this, key, success, value, revision, durability, timeElapsedMs);
    }

    /// <summary>
    /// Compare-Revision-and-Swap (CRAS) operation
    /// Attempts to compare the current revision of a key with a specified revision and set a new value if they match.
    /// </summary>
    /// <param name="key">The key to be updated.</param>
    /// <param name="value">The new value to be set.</param>
    /// <param name="compareRevision">The revision value to compare against.</param>
    /// <param name="expiryTime">The time-to-live in seconds for the key-value pair. Defaults to 0 for no expiration.</param>
    /// <param name="durability">The durability level of the key-value pair (Persistent or Ephemeral). Defaults to Persistent.</param>
    /// <param name="cancellationToken">The token to monitor for cancellation requests.</param>
    /// <returns>A <see cref="KahunaKeyValue"/> instance containing information about the operation result, including success status, revision, and elapsed time.</returns>
    public async Task<KahunaKeyValue> TryCompareRevisionAndSetKeyValue(
        string key, 
        string value, 
        long compareRevision, 
        int expiryTime = 0, 
        KeyValueDurability durability = KeyValueDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        byte[] valueBytes = Encoding.UTF8.GetBytes(value);
        
        (bool success, long revision, int timeElapsedMs) = await communication.TryCompareRevisionAndSetKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key),
            HLCTimestamp.Zero,
            key, 
            valueBytes, 
            compareRevision, 
            expiryTime, 
            durability,
            cancellationToken
        ).ConfigureAwait(false);
        
        return new(this, key, success, valueBytes, revision, durability, timeElapsedMs);
    }

    /// <summary>
    /// Retrieves a key-value pair from the server. If the key does not exist null is returned
    /// </summary>
    /// <param name="key">The key to identify the requested value.</param>
    /// <param name="durability">The specified durability level of the key-value pair, default is persistent.</param>
    /// <param name="cancellationToken">A token to propagate notifications that the operation should be canceled.</param>
    /// <returns>A task that represents the asynchronous operation, which returns a <see cref="KahunaKeyValue"/> containing the key-value information.</returns>
    public async Task<KahunaKeyValue> GetKeyValue(string key, KeyValueDurability durability = KeyValueDurability.Persistent, long snapshotMs = 0, CancellationToken cancellationToken = default)
    {
        HLCTimestamp readTimestamp = snapshotMs == 0 ? HLCTimestamp.Zero : new HLCTimestamp(0, snapshotMs, uint.MaxValue);

        (bool success, byte[]? value, long revision, HLCTimestamp lastModified, int timeElapsedMs) = await communication.TryGetKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key),
            HLCTimestamp.Zero,
            key,
            -1,
            readTimestamp,
            durability,
            cancellationToken
        ).ConfigureAwait(false);

        return new(this, key, success, value, revision, durability, timeElapsedMs, lastModified.L);
    }

    /// <summary>
    /// Checks whether a key exists in the key-value store with the specified durability and returns the associated metadata.
    /// </summary>
    /// <param name="key">The key to check for existence.</param>
    /// <param name="durability">The durability level to check the key against. Defaults to <see cref="KeyValueDurability.Persistent"/>.</param>
    /// <param name="cancellationToken">A token to signal request cancellation.</param>
    /// <returns>A <see cref="KahunaKeyValue"/> object containing the key's metadata, including success status and revision number.</returns>
    public async Task<KahunaKeyValue> ExistsKeyValue(
        string key,
        KeyValueDurability durability = KeyValueDurability.Persistent,
        long snapshotMs = 0,
        CancellationToken cancellationToken = default)
    {
        HLCTimestamp readTimestamp = snapshotMs == 0 ? HLCTimestamp.Zero : new HLCTimestamp(0, snapshotMs, uint.MaxValue);

        (bool success, long revision, int timeElapsedMs) = await communication.TryExistsKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key),
            HLCTimestamp.Zero,
            key,
            -1,
            readTimestamp,
            durability,
            cancellationToken
        ).ConfigureAwait(false);

        return new(this, key, success, revision, durability, timeElapsedMs);
    }

    /// <summary>
    /// Retrieves a key-value pair with a specified revision and durability settings. Get the value of a key at a specific revision.
    /// If the key's revision does not exist success is false and null is returned
    /// </summary>
    /// <param name="key">The key of the key-value pair to retrieve.</param>
    /// <param name="revision">The specific revision of the key-value pair to retrieve.</param>
    /// <param name="durability">The durability level of the key-value store operation. By default, it is set to Persistent.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous operation. The result contains the retrieved key-value pair.</returns>
    public async Task<KahunaKeyValue> GetKeyValueRevision(string key, long revision, KeyValueDurability durability = KeyValueDurability.Persistent, CancellationToken cancellationToken = default)
    {
        (bool success, byte[]? value, long returnRevision, HLCTimestamp lastModified, int timeElapsedMs) = await communication.TryGetKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key),
            HLCTimestamp.Zero,
            key,
            revision,
            HLCTimestamp.Zero,
            durability,
            cancellationToken
        ).ConfigureAwait(false);

        return new(this, key, success, value, returnRevision, durability, timeElapsedMs, lastModified.L);
    }

    /// <summary>
    /// Deletes a key-value pair from the storage system using the specified key and durability level.
    /// </summary>
    /// <param name="key">The key identifying the key-value pair to be deleted.</param>
    /// <param name="durability">The durability level of the operation, either persistent or ephemeral (optional, defaults to persistent).</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests (optional).</param>
    /// <returns>A <see cref="KahunaKeyValue"/> object containing the result of the delete operation.</returns>
    public async Task<KahunaKeyValue> DeleteKeyValue(string key, KeyValueDurability durability = KeyValueDurability.Persistent, CancellationToken cancellationToken = default)
    {
        (bool success, long revision, int timeElapsedMs) = await communication.TryDeleteKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key), 
            HLCTimestamp.Zero,
            key, 
            durability, 
            cancellationToken
        ).ConfigureAwait(false);
        
        return new(this, key, success, revision, durability, timeElapsedMs);
    }

    /// <summary>
    /// Extends the expiration time of an existing key-value pair in the storage system.
    /// </summary>
    /// <param name="key">The key of the key-value pair to be extended.</param>
    /// <param name="expiresMs">The new expiration time in milliseconds.</param>
    /// <param name="durability">The desired durability setting for the key-value pair, such as persistent or ephemeral.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A <see cref="KahunaKeyValue"/> object representing the result of the extension operation, including success status, revision, and other metadata.</returns>
    public async Task<KahunaKeyValue> ExtendKeyValue(
        string key,
        int expiresMs,
        KeyValueDurability durability = KeyValueDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        (bool success, long revision, int timeElapsedMs) = await communication.TryExtendKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key), 
            HLCTimestamp.Zero,
            key, 
            expiresMs, 
            durability, 
            cancellationToken
        ).ConfigureAwait(false);
        
        return new(this, key, success, revision, durability, timeElapsedMs);
    }

    /// <summary>
    /// Extends the expiration time of an existing key-value entry in the database.
    /// </summary>
    /// <param name="key">The key of the key-value entry to extend.</param>
    /// <param name="expiresMs">The new expiration duration for the key-value entry.</param>
    /// <param name="durability">The level of durability for the key-value entry. Default is Persistent.</param>
    /// <param name="cancellationToken">Token used to propagate notification that the operation should be canceled.</param>
    /// <returns>A task that represents the asynchronous operation. The task result contains the updated key-value entry.</returns>
    public async Task<KahunaKeyValue> ExtendKeyValue(
        string key,
        TimeSpan expiresMs,
        KeyValueDurability durability = KeyValueDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        (bool success, long revision, int timeElapsedMs) = await communication.TryExtendKeyValue(
            GetUrlFor(KahunaRoutingDomain.KeyValue, key), 
            HLCTimestamp.Zero,
            key, 
            (int)expiresMs.TotalMilliseconds, 
            durability, 
            cancellationToken
        ).ConfigureAwait(false);
        
        return new(this, key, success, revision, durability, timeElapsedMs);
    }
    
    /// <summary>
    /// Get keys with a specific prefix
    /// </summary>
    /// <param name="prefixKey"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<List<KahunaKeyValue>> GetByBucket(
        string prefixKey,
        KeyValueDurability durability,
        long snapshotMs = 0,
        CancellationToken cancellationToken = default)
    {
        HLCTimestamp readTimestamp = snapshotMs == 0 ? HLCTimestamp.Zero : new HLCTimestamp(0, snapshotMs, uint.MaxValue);

        // Non-transactional scan: no transaction identity, so no read dependency is registered.
        List<KeyValueGetByBucketItem> kv = await communication.GetByBucket(
            GetRoundRobinUrl(), HLCTimestamp.Zero, prefixKey, readTimestamp, durability, cancellationToken).ConfigureAwait(false);

        List<KahunaKeyValue> result = new(kv.Count);

        foreach (KeyValueGetByBucketItem item in kv)
            result.Add(new(this, item.Key ?? "", true, item.Value, item.Revision, durability, 0, item.LastModified.L));

        return result;
    }

    /// <summary>
    /// Scan all nodes for keys with a specific prefix
    /// </summary>
    /// <param name="prefixKey">The prefix to match against stored keys.</param>
    /// <param name="durability">Specifies the durability level for the operation.</param>
    /// <param name="cancellationToken">Token to observe while waiting for the task to complete.</param>
    /// <param name="snapshotMs">Unix-epoch-ms snapshot timestamp; zero means latest.</param>
    /// <returns>A tuple containing a success flag and a list of matching keys.</returns>
    public async Task<List<KahunaKeyValue>> ScanAllByPrefix(
        string prefixKey,
        KeyValueDurability durability,
        long snapshotMs = 0,
        CancellationToken cancellationToken = default)
    {
        HLCTimestamp readTimestamp = snapshotMs == 0 ? HLCTimestamp.Zero : new HLCTimestamp(0, snapshotMs, uint.MaxValue);

        List<KeyValueGetByBucketItem> kv = await communication.ScanAllByPrefix(
            GetRoundRobinUrl(), prefixKey, readTimestamp, durability, cancellationToken).ConfigureAwait(false);

        List<KahunaKeyValue> result = new(kv.Count);

        foreach (KeyValueGetByBucketItem item in kv)
            result.Add(new(this, item.Key ?? "", true, item.Value, item.Revision, durability, 0, item.LastModified.L));

        return result;
    }

    /// <summary>
    /// Retrieves multiple key-value entries in a single round-trip.
    /// Each item in <paramref name="requestItems"/> specifies a key, optional revision, and durability.
    /// Items not found are returned with <see cref="KahunaKeyValue.Success"/> set to false.
    /// </summary>
    public async Task<List<KahunaKeyValue>> GetManyKeyValues(
        IEnumerable<KahunaGetManyKeyValuesRequestItem> requestItems,
        CancellationToken cancellationToken = default)
    {
        (List<KahunaGetManyKeyValuesResponseItem> items, int timeElapsedMs) = await communication.TryGetManyKeyValues(
            GetRoundRobinUrl(), HLCTimestamp.Zero, requestItems, cancellationToken
        ).ConfigureAwait(false);

        List<KahunaKeyValue> result = new(items.Count);
        foreach (KahunaGetManyKeyValuesResponseItem item in items)
        {
            result.Add(new(
                this,
                item.Key ?? "",
                item.Type == KeyValueResponseType.Get,
                item.Value,
                item.Revision,
                item.Durability,
                timeElapsedMs,
                item.LastModified.L
            ));
        }
        return result;
    }

    /// <summary>
    /// Checks existence of multiple keys in a single round-trip.
    /// Returns one <see cref="KahunaKeyValue"/> per input key;
    /// <see cref="KahunaKeyValue.Success"/> is true when the key exists, false otherwise.
    /// </summary>
    public async Task<List<KahunaKeyValue>> ExistsManyKeyValues(
        IEnumerable<KahunaGetManyKeyValuesRequestItem> requestItems,
        CancellationToken cancellationToken = default)
    {
        (List<KahunaGetManyKeyValuesResponseItem> items, int timeElapsedMs) = await communication.TryExistsManyKeyValues(
            GetRoundRobinUrl(), HLCTimestamp.Zero, requestItems, cancellationToken
        ).ConfigureAwait(false);

        List<KahunaKeyValue> result = new(items.Count);
        foreach (KahunaGetManyKeyValuesResponseItem item in items)
        {
            result.Add(new(
                this,
                item.Key ?? "",
                item.Type == KeyValueResponseType.Exists,
                item.Value,
                item.Revision,
                item.Durability,
                timeElapsedMs,
                item.LastModified.L
            ));
        }
        return result;
    }

    /// <summary>
    /// Returns up to <paramref name="limit"/> key-value entries within a range of a prefix scan,
    /// optionally as of a historical snapshot. Bounds are inclusive or exclusive as specified.
    /// </summary>
    public async Task<List<KahunaKeyValue>> GetByRange(
        string prefix,
        string? startKey = null, bool startInclusive = true,
        string? endKey = null, bool endInclusive = false,
        int limit = 100,
        KeyValueDurability durability = KeyValueDurability.Persistent,
        long snapshotMs = 0,
        CancellationToken cancellationToken = default)
    {
        HLCTimestamp readTimestamp = snapshotMs == 0 ? HLCTimestamp.Zero : new HLCTimestamp(0, snapshotMs, uint.MaxValue);

        KeyValueGetByRangePageResult result = await communication.GetByRange(
            GetRoundRobinUrl(), HLCTimestamp.Zero, prefix,
            startKey, startInclusive, endKey, endInclusive,
            limit, readTimestamp, durability, cancellationToken
        ).ConfigureAwait(false);

        List<KahunaKeyValue> list = new(result.Items.Count);
        foreach (KeyValueGetByBucketItem item in result.Items)
            list.Add(new(this, item.Key ?? "", true, item.Value, item.Revision, durability, 0, item.LastModified.L));

        return list;
    }

    /// <summary>
    /// Streams all key-value entries within a range of a prefix scan as an async sequence,
    /// fetching results in server-side pages of <paramref name="pageSize"/> items each.
    /// When <paramref name="snapshotMs"/> is non-zero the scan is pinned to that Unix-epoch-ms snapshot.
    /// </summary>
    public async IAsyncEnumerable<KahunaKeyValue> ScanByRange(
        string prefix,
        string? startKey = null, bool startInclusive = true,
        string? endKey = null, bool endInclusive = false,
        int pageSize = 100,
        KeyValueDurability durability = KeyValueDurability.Persistent,
        long snapshotMs = 0,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        HLCTimestamp readTimestamp = snapshotMs == 0 ? HLCTimestamp.Zero : new HLCTimestamp(0, snapshotMs, uint.MaxValue);

        await foreach (KeyValueGetByBucketItem item in communication.ScanByRange(
            GetRoundRobinUrl(), HLCTimestamp.Zero, prefix,
            startKey, startInclusive, endKey, endInclusive,
            pageSize, readTimestamp, durability, cancellationToken).ConfigureAwait(false))
        {
            yield return new(this, item.Key ?? "", true, item.Value, item.Revision, durability, 0, item.LastModified.L);
        }
    }

    // A watch whose opening keeps racing a leader change or a range-map change gives up after this many tries.
    private const int WatchOpenAttempts = 8;

    // The endpoint policy for the replica endpoints a node names when it does not host part of a watch's scope.
    private RoutingEndpointPolicy? watchEndpoints;

    /// <summary>
    /// Opens a watch on the keys of <see cref="KeyValueWatchRequest.Scope"/>: a frame for every committed mutation
    /// of a key in the scope from now on. When the returned task completes, the watch is registered on every
    /// partition the scope covers. See <see cref="KahunaWatch"/> for the delivery contract and the endings.
    ///
    /// <para>Any replica serves a watch. When the node asked does not host every partition of the scope, the client
    /// opens the watch on the replicas that node names, one node per group of partitions. A replica endpoint is
    /// dialled only when it resolves to a configured endpoint, through <see cref="KahunaOptions.RoutingEndpointMap"/>,
    /// or when <see cref="KahunaOptions.AllowUnlistedRoutingEndpoints"/> is on.</para>
    ///
    /// <para>Throws <see cref="KahunaException"/> with <see cref="KeyValueResponseType.WatchUnsupportedOnEphemeral"/>
    /// for ephemeral keys (permanent: an ephemeral write is never replicated, so no event exists to report), with
    /// <see cref="KeyValueResponseType.DoesNotExist"/> when no reachable replica hosts part of the scope, and with
    /// <see cref="KeyValueResponseType.MustRetry"/> when the opening kept failing transiently.</para>
    /// </summary>
    public Task<KahunaWatch> WatchKeyValues(KeyValueWatchRequest request, CancellationToken cancellationToken = default) =>
        WatchKeyValues(request, autoResume: false, cancellationToken);

    /// <summary>
    /// Opens a watch like <see cref="WatchKeyValues(KeyValueWatchRequest, CancellationToken)"/>. With
    /// <paramref name="autoResume"/>, a node stream that loses continuity is reopened from the last progress
    /// watermarks of its partitions, and the node replays what was missed (see <see cref="KahunaWatch"/>). A resume
    /// needs the commit admission window on the cluster; without it the nodes send no watermark and the watch ends as
    /// it would with no resume.
    /// </summary>
    public async Task<KahunaWatch> WatchKeyValues(KeyValueWatchRequest request, bool autoResume, CancellationToken cancellationToken = default)
    {
        if (request.Durability != KeyValueDurability.Persistent)
            throw new KahunaException("A watch needs persistent keys: ephemeral writes are not replicated.", KeyValueResponseType.WatchUnsupportedOnEphemeral);

        KeyValueResponseType last = KeyValueResponseType.MustRetry;

        for (int attempt = 0; attempt < WatchOpenAttempts; attempt++)
        {
            string url = GetRoundRobinUrl();
            KahunaWatchOpening opening = await communication.OpenWatch(url, request, cancellationToken).ConfigureAwait(false);

            if (opening.Stream is not null)
                return new(request.Scope, [new KahunaWatchPart(url, opening.Stream, opening.Partitions)], opening.Partitions, [url], ResumerFor(request, autoResume));

            last = opening.Type;

            if (opening.Type == KeyValueResponseType.DoesNotExist && opening.Routes.Count > 0)
            {
                KahunaWatch? placed = await OpenOnReplicas(url, request, opening.Routes, autoResume, cancellationToken).ConfigureAwait(false);
                if (placed is not null)
                    return placed;
            }
            else if (opening.Type is not (KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication))
            {
                throw new KahunaException($"The watch on '{request.Scope.Value}' was refused: {opening.Type}.", opening.Type);
            }

            await Task.Delay(Math.Min(1000, 50 << attempt) + Random.Shared.Next(0, 25), cancellationToken).ConfigureAwait(false);
        }

        throw new KahunaException($"The watch on '{request.Scope.Value}' could not be opened: {last}.", KeyValueResponseType.MustRetry);
    }

    /// <summary>
    /// Opens the watch on the replicas the routes name: the partitions the first node hosts stay on it, and the
    /// others go to the fewest nodes that host them all, picked greedily. Returns null when a node refused its part
    /// transiently (the range map or the placement moved), after closing every part already open.
    /// </summary>
    private async Task<KahunaWatch?> OpenOnReplicas(string firstUrl, KeyValueWatchRequest request, IReadOnlyList<KeyValueWatchRoute> routes, bool autoResume, CancellationToken cancellationToken)
    {
        watchEndpoints ??= new(urls, Options.RoutingEndpointMap, Options.AllowUnlistedRoutingEndpoints);

        Dictionary<string, List<int>> plan = new(StringComparer.Ordinal);
        List<(int PartitionId, List<string> Candidates)> unplaced = [];

        foreach (KeyValueWatchRoute route in routes)
        {
            if (route.HostedHere)
            {
                AddToPlan(plan, firstUrl, route.PartitionId);
                continue;
            }

            List<string> candidates = [];
            foreach (string endpoint in route.Endpoints)
            {
                if (watchEndpoints.Resolve(endpoint) is { } resolved && !candidates.Contains(resolved))
                    candidates.Add(resolved);
            }

            if (candidates.Count == 0)
                throw new KahunaException($"No reachable replica hosts partition {route.PartitionId} of the watch on '{request.Scope.Value}'.", KeyValueResponseType.DoesNotExist);

            unplaced.Add((route.PartitionId, candidates));
        }

        while (unplaced.Count > 0)
        {
            // The endpoint that hosts the most unplaced partitions; ties go to the one listed first.
            string best = unplaced[0].Candidates[0];
            int bestCount = 0;

            foreach ((_, List<string> candidates) in unplaced)
            {
                foreach (string candidate in candidates)
                {
                    int count = 0;
                    foreach ((_, List<string> other) in unplaced)
                    {
                        if (other.Contains(candidate))
                            count++;
                    }

                    if (count > bestCount)
                    {
                        best = candidate;
                        bestCount = count;
                    }
                }
            }

            for (int i = unplaced.Count - 1; i >= 0; i--)
            {
                if (unplaced[i].Candidates.Contains(best))
                {
                    AddToPlan(plan, best, unplaced[i].PartitionId);
                    unplaced.RemoveAt(i);
                }
            }
        }

        List<KahunaWatchPart> streams = new(plan.Count);
        SortedSet<int> partitions = [];

        try
        {
            foreach ((string url, List<int> part) in plan)
            {
                KahunaWatchOpening opening = await communication.OpenWatch(url, request with { Partitions = part }, cancellationToken).ConfigureAwait(false);

                if (opening.Stream is null)
                {
                    if (opening.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication or KeyValueResponseType.DoesNotExist)
                    {
                        await CloseAll(streams).ConfigureAwait(false);
                        return null;
                    }

                    throw new KahunaException($"The watch on '{request.Scope.Value}' was refused by {url}: {opening.Type}.", opening.Type);
                }

                streams.Add(new KahunaWatchPart(url, opening.Stream, opening.Partitions));
                partitions.UnionWith(opening.Partitions);
            }
        }
        catch
        {
            await CloseAll(streams).ConfigureAwait(false);
            throw;
        }

        return new(request.Scope, streams, [.. partitions], [.. plan.Keys], ResumerFor(request, autoResume));

        static void AddToPlan(Dictionary<string, List<int>> plan, string url, int partitionId)
        {
            if (!plan.TryGetValue(url, out List<int>? part))
                plan[url] = part = [];

            part.Add(partitionId);
        }

        static async Task CloseAll(List<KahunaWatchPart> streams)
        {
            foreach (KahunaWatchPart part in streams)
                await part.Stream.DisposeAsync().ConfigureAwait(false);
        }
    }

    private KahunaWatchResumer? ResumerFor(KeyValueWatchRequest request, bool autoResume) =>
        autoResume ? (part, cursors, ct) => ResumeWatchPart(request, part, cursors, ct) : null;

    /// <summary>
    /// Reopens one node stream of a watch from <paramref name="cursors"/>, limited to its partitions: on its node
    /// first, then on any node, and on a replica the refusing node names when it does not host them. A permanent
    /// refusal ends the watch with it; a resume that keeps failing transiently ends the watch with the frame that
    /// ended the stream.
    /// </summary>
    private async Task<(KahunaWatchPart? Part, KeyValueWatchFrame? Failure)> ResumeWatchPart(
        KeyValueWatchRequest request, KahunaWatchPart part, IReadOnlyDictionary<int, HLCTimestamp> cursors, CancellationToken cancellationToken)
    {
        KeyValueWatchRequest resume = request with { Partitions = part.Partitions, ResumeFrom = HLCTimestamp.Zero, ResumePartitions = cursors };
        string url = part.Url;

        for (int attempt = 0; attempt < WatchOpenAttempts; attempt++)
        {
            KahunaWatchOpening opening;

            try
            {
                opening = await communication.OpenWatch(url, resume, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested)
            {
                // The node that served the stream may be the one that went away.
                opening = KahunaWatchOpening.Refused(KeyValueResponseType.MustRetry);
            }

            if (opening.Stream is not null)
                return (new KahunaWatchPart(url, opening.Stream, opening.Partitions), null);

            if (opening.Type == KeyValueResponseType.DoesNotExist && opening.Routes.Count > 0 && ReplicaOfAll(opening.Routes, part.Partitions) is { } replica)
                url = replica;
            else if (opening.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication or KeyValueResponseType.DoesNotExist)
                url = GetRoundRobinUrl();
            else
                return (null, KeyValueWatchFrame.ForRefused(-1, opening.Type));

            await Task.Delay(Math.Min(1000, 50 << attempt) + Random.Shared.Next(0, 25), cancellationToken).ConfigureAwait(false);
        }

        return (null, null);
    }

    // A reachable endpoint the routes name for every one of the partitions, or null.
    private string? ReplicaOfAll(IReadOnlyList<KeyValueWatchRoute> routes, IReadOnlyList<int> partitions)
    {
        watchEndpoints ??= new(urls, Options.RoutingEndpointMap, Options.AllowUnlistedRoutingEndpoints);

        HashSet<string>? common = null;

        foreach (int partitionId in partitions)
        {
            HashSet<string> candidates = new(StringComparer.Ordinal);

            foreach (KeyValueWatchRoute route in routes)
            {
                if (route.PartitionId != partitionId)
                    continue;

                foreach (string endpoint in route.Endpoints)
                {
                    if (watchEndpoints.Resolve(endpoint) is { } resolved)
                        candidates.Add(resolved);
                }
            }

            if (common is null)
                common = candidates;
            else
                common.IntersectWith(candidates);
        }

        return common is { Count: > 0 } ? common.First() : null;
    }

    /// <summary>
    /// Registers a key space for range-based sharding: the space becomes key-range routed on the
    /// answering node, and its whole-space descriptor is seeded on the cluster.
    /// <para>
    /// <b>Send this to every node.</b> The routing-mode half is node-local and unreplicated, so a
    /// cluster where only one node was told will route the space by key range there and hash it
    /// everywhere else. Only the seed descriptor is replicated — and because the seed is forwarded
    /// to the partition that owns the range map, any node can accept the call.
    /// </para>
    /// <para>
    /// The response distinguishes "this call seeded it" from "someone already had" and from "the
    /// seed is not visible here yet"; a refusal is reported, not thrown.
    /// </para>
    /// </summary>
    /// <param name="nodeUrl">A specific node to ask; round-robin when omitted.</param>
    public Task<KahunaRegisterKeyRangeResponse> RegisterKeyRange(
        string keySpace, string? nodeUrl = null, CancellationToken cancellationToken = default) =>
        communication.RegisterKeyRange(
            string.IsNullOrEmpty(nodeUrl) ? GetRoundRobinUrl() : nodeUrl, keySpace, cancellationToken);

    /// <summary>
    /// Removes a key space's range descriptors, undoing <see cref="RegisterKeyRange"/>. Idempotent.
    /// A split holding its quiesce window open refuses transiently; the response says so.
    /// </summary>
    /// <param name="nodeUrl">A specific node to ask; round-robin when omitted.</param>
    public Task<KahunaRemoveKeyRangeResponse> RemoveKeyRange(
        string keySpace, string? nodeUrl = null, CancellationToken cancellationToken = default) =>
        communication.RemoveKeyRange(
            string.IsNullOrEmpty(nodeUrl) ? GetRoundRobinUrl() : nodeUrl, keySpace, cancellationToken);

    /// <summary>
    /// Returns the range-descriptor map the answering node has applied: per key space, the ordered
    /// ranges with their bounds, owning partition and generation, plus how that node routes the
    /// space. A null bound means ±infinity within the space, and bounds are ordinal — comparing them
    /// culture-aware will read gaps that are not there.
    /// </summary>
    /// <param name="keySpace">Narrows the answer to one key space; every space when omitted.</param>
    /// <param name="nodeUrl">A specific node to ask; round-robin when omitted.</param>
    public Task<KahunaRangeMapResponse> GetRanges(
        string? keySpace = null, string? nodeUrl = null, CancellationToken cancellationToken = default) =>
        communication.GetRanges(
            string.IsNullOrEmpty(nodeUrl) ? GetRoundRobinUrl() : nodeUrl, keySpace, cancellationToken);

    /// <summary>
    /// Splits the range covering <paramref name="splitKey"/> at exactly that key: an operator escape
    /// hatch and a test hook, not a rebalancing feature — the auto-splitter still owns routine
    /// boundaries. Leader-only for the partition that owns the range map; a refusal is carried in
    /// the response so the caller can retry against another node.
    /// <para>
    /// Check <c>Determinate</c> before acting on a failure: an outcome from the later stages of the
    /// split leaves the map genuinely unresolved, and re-reading <see cref="GetRanges"/> is the only
    /// way to learn what happened.
    /// </para>
    /// </summary>
    /// <param name="nodeUrl">A specific node to ask; round-robin when omitted.</param>
    public Task<KahunaSplitRangeResponse> SplitRange(
        string keySpace, string splitKey, string? nodeUrl = null, CancellationToken cancellationToken = default) =>
        communication.SplitRange(
            string.IsNullOrEmpty(nodeUrl) ? GetRoundRobinUrl() : nodeUrl, keySpace, splitKey, cancellationToken);

    /// <summary>
    /// Runs the merge pass on demand, folding adjacent ranges that have fallen below the configured
    /// minimum — the same work the periodic checker does, without waiting for its cadence.
    /// Leader-only: a node that does not lead the range map refuses rather than reporting zero
    /// merges, so a count is only ever returned by a node that actually looked.
    /// </summary>
    /// <param name="nodeUrl">A specific node to ask; round-robin when omitted.</param>
    public Task<KahunaMergeRangesResponse> MergeRanges(
        string? nodeUrl = null, CancellationToken cancellationToken = default) =>
        communication.MergeRanges(string.IsNullOrEmpty(nodeUrl) ? GetRoundRobinUrl() : nodeUrl, cancellationToken);

    /// <summary>
    /// Returns the current cluster membership roster: version, members, and this node's role.
    /// Honours the client's transport selection (gRPC or REST).
    /// </summary>
    public Task<KahunaClusterMembershipResponse> GetClusterMembership(CancellationToken cancellationToken = default) =>
        communication.GetClusterMembership(GetRoundRobinUrl(), cancellationToken);

    /// <summary>
    /// Returns the per-partition replica placement table: replica endpoints and roles, effective
    /// replication factor, and which partitions the answering node hosts locally. The map is
    /// committed cluster-wide; only the answering node's local perspective (hosted flags) varies.
    /// </summary>
    /// <param name="nodeUrl">A specific node to ask; round-robin when omitted.</param>
    public Task<KahunaClusterPlacementResponse> GetClusterPlacement(string? nodeUrl = null, CancellationToken cancellationToken = default) =>
        communication.GetClusterPlacement(string.IsNullOrEmpty(nodeUrl) ? GetRoundRobinUrl() : nodeUrl, cancellationToken);

    /// <summary>
    /// Returns the routing metadata a node publishes: the node it believes leads each data
    /// partition, the hash rule, and the ranges of each key space. The answer is advisory and shows
    /// the view of the answering node. An empty leader endpoint means that node knows no leader for
    /// the partition. The call only reads: it does not change how this client routes.
    /// </summary>
    /// <param name="keySpace">Narrows the key spaces in the answer to one; every space when omitted.</param>
    /// <param name="nodeUrl">A specific node to ask; round-robin when omitted.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <exception cref="NotSupportedException">The transport passed to the constructor does not implement
    /// <see cref="IKahunaRoutingTransport"/>.</exception>
    public Task<KahunaRoutingMetadataResponse> GetRoutingMetadata(
        string? keySpace = null, string? nodeUrl = null, CancellationToken cancellationToken = default)
    {
        if (routingTransport is null)
            throw new NotSupportedException("The transport of this client cannot read routing metadata.");

        return routingTransport.GetRoutingMetadata(
            string.IsNullOrEmpty(nodeUrl) ? GetRoundRobinUrl() : nodeUrl, keySpace, cancellationToken);
    }

    /// <summary>
    /// Commits a per-partition replication-factor override (0 clears it, inheriting the global
    /// configuration). The change adjusts the placement target only — the rebalancer moves
    /// replicas toward it on later passes. Leader-only: a follower's refusal is carried in the
    /// response (<c>Success = false</c> with the reason), so try another node when refused.
    /// </summary>
    /// <param name="nodeUrl">A specific node to ask; round-robin when omitted.</param>
    public Task<KahunaSetReplicationFactorResponse> SetReplicationFactor(
        int partitionId, int replicationFactor, string? nodeUrl = null, CancellationToken cancellationToken = default) =>
        communication.SetReplicationFactor(
            string.IsNullOrEmpty(nodeUrl) ? GetRoundRobinUrl() : nodeUrl, partitionId, replicationFactor, cancellationToken);

    /// <summary>
    /// Decommissions a node: asks it to commit its own removal from the cluster roster, so the
    /// cluster shrinks by consensus instead of waiting out failure detection. The node keeps serving
    /// until it is stopped — stopping it is the caller's next step, and only after the response says
    /// the removal committed.
    /// <para>
    /// Outcomes are reported, not thrown: a removal that would strand the cluster without a voter
    /// comes back as <c>RefusedInsufficientVoters</c> with <c>Retryable = false</c>. An outcome of
    /// <c>Timeout</c> is genuinely unresolved — re-read the membership roster before deciding.
    /// </para>
    /// </summary>
    /// <param name="nodeUrl">
    /// The endpoint of the node to decommission. Required when the client was built with several
    /// endpoints: this call targets one specific node, so the round-robin pick that serves ordinary
    /// requests would decommission an arbitrary one.
    /// </param>
    /// <param name="cancellationToken"></param>
    public Task<KahunaClusterLeaveResponse> LeaveCluster(string? nodeUrl = null, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(nodeUrl) && urls.Length > 1)
            throw new ArgumentException(
                "LeaveCluster requires the endpoint of the node to decommission when the client is configured with multiple endpoints.",
                nameof(nodeUrl));

        return communication.LeaveCluster(string.IsNullOrEmpty(nodeUrl) ? urls[0] : nodeUrl, cancellationToken);
    }

    /// <summary>
    /// Executes a script on the key-value store
    /// Scripts are executed as all or nothing transactions
    /// if one command fails the entire transaction is aborted
    /// </summary>
    /// <param name="script"></param>
    /// <param name="hash"></param>
    /// <param name="parameters"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public Task<KahunaKeyValueTransactionResult> ExecuteKeyValueTransactionScript(
        string script,
        string? hash = null,
        List<KeyValueParameter>? parameters = null,
        CancellationToken cancellationToken = default
    )
    {
        try
        {
            return communication.TryExecuteKeyValueTransactionScript(
                GetRoundRobinUrl(),
                Encoding.UTF8.GetBytes(script),
                hash,
                parameters,
                cancellationToken
            );
        }
        catch (Exception exception)
        {
            return FromSynchronousFailure<KahunaKeyValueTransactionResult>(exception);
        }
    }

    /// <summary>
    /// Executes a script on the key-value store at the given admission priority.
    /// </summary>
    /// <remarks>
    /// A separate overload rather than an extra optional parameter on the one above: inserting a parameter
    /// ahead of the existing trailing <see cref="CancellationToken"/> would silently break every caller that
    /// passes the token positionally. <paramref name="priority"/> intentionally has no default, which is what
    /// keeps the two overloads unambiguous for existing calls.
    /// </remarks>
    public Task<KahunaKeyValueTransactionResult> ExecuteKeyValueTransactionScript(
        string script,
        string? hash,
        List<KeyValueParameter>? parameters,
        TransactionPriority priority,
        CancellationToken cancellationToken = default
    )
    {
        try
        {
            return communication.TryExecuteKeyValueTransactionScript(
                GetRoundRobinUrl(),
                Encoding.UTF8.GetBytes(script),
                hash,
                parameters,
                cancellationToken,
                priority
            );
        }
        catch (Exception exception)
        {
            return FromSynchronousFailure<KahunaKeyValueTransactionResult>(exception);
        }
    }
    
    /// <summary>
    /// Executes a script on the key-value store
    /// Scripts are executed as all or nothing transactions
    /// if one command fails the entire transaction is aborted 
    /// </summary>
    /// <param name="script"></param>
    /// <param name="hash"></param>
    /// <param name="parameters"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public Task<KahunaKeyValueTransactionResult> ExecuteKeyValueTransactionScript(
        byte[] script,
        string? hash = null,
        List<KeyValueParameter>? parameters = null,
        CancellationToken cancellationToken = default
    )
    {
        try
        {
            return communication.TryExecuteKeyValueTransactionScript(GetRoundRobinUrl(), script, hash, parameters, cancellationToken);
        }
        catch (Exception exception)
        {
            return FromSynchronousFailure<KahunaKeyValueTransactionResult>(exception);
        }
    }

    /// <summary>
    /// Executes a pre-encoded script on the key-value store at the given admission priority. Kept as a
    /// separate overload for the same source-compatibility reason as the string form above.
    /// </summary>
    public Task<KahunaKeyValueTransactionResult> ExecuteKeyValueTransactionScript(
        byte[] script,
        string? hash,
        List<KeyValueParameter>? parameters,
        TransactionPriority priority,
        CancellationToken cancellationToken = default
    )
    {
        try
        {
            return communication.TryExecuteKeyValueTransactionScript(GetRoundRobinUrl(), script, hash, parameters, cancellationToken, priority);
        }
        catch (Exception exception)
        {
            return FromSynchronousFailure<KahunaKeyValueTransactionResult>(exception);
        }
    }

    /// <summary>
    /// Starts a new transaction session with the specified options.
    /// </summary>
    /// <param name="options">The transaction session options to configure the session behavior.</param>
    /// <param name="cancellationToken">A cancellation token to observe while waiting for the task to complete.</param>
    /// <returns>A task that represents the asynchronous operation. The task result contains the initiated transaction session.</returns>
    public async Task<KahunaTransactionSession> StartTransactionSession(KahunaTransactionOptions options, CancellationToken cancellationToken = default)
    {
        string uniqueId = Guid.NewGuid().ToString();

        (string url, HLCTimestamp transactionId) result = await communication.StartTransactionSession(
            GetRoundRobinUrl(),
            uniqueId,
            options,
            cancellationToken
        ).ConfigureAwait(false);
        
        return new(this, result.url, uniqueId, result.transactionId, options.Locking, options.Timeout, options.ReadTimestamp);
    }

    /// <summary>
    /// Runs <paramref name="retryCallback"/> in a transaction, and runs it again from its start when the transaction
    /// lost against another one, when a node asked for a retry, or when a node stopped before the commit was sent. The
    /// callback can run more than once, so keep other side effects out of it. A transport failure of the commit itself
    /// reaches the caller when the client cannot learn the decision.
    /// </summary>
    /// <param name="options"></param>
    /// <param name="retryCallback"></param>
    /// <param name="cancellationToken"></param>
    /// <exception cref="KahunaException"></exception>
    public async Task RetryableTransaction(
        KahunaTransactionOptions options, 
        Func<KahunaTransactionSession, CancellationToken, Task> retryCallback, 
        CancellationToken cancellationToken = default
    )
    {
        int conflicts = 0;
        int attempt = 0;
        ValueStopwatch elapsed = ValueStopwatch.StartNew();

        while (true)
        {
            await using KahunaTransactionSession session = await StartTransactionSession(options, cancellationToken).ConfigureAwait(false);
            ExceptionDispatchInfo failure;

            try
            {
                await retryCallback(session, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (KahunaException ex) when (ex.KeyValueErrorCode is KeyValueResponseType.Aborted or KeyValueResponseType.AlreadyLocked)
            {
                if (++conflicts >= MaxTransactionConflicts)
                    throw new KahunaException("Transaction aborted", KeyValueResponseType.Aborted);

                failure = ExceptionDispatchInfo.Capture(ex);
            }
            catch (KahunaException ex) when (ex.KeyValueErrorCode is KeyValueResponseType.MustRetry && elapsed.GetElapsedTime() < Options.RetryTimeout)
            {
                failure = ExceptionDispatchInfo.Capture(ex);
            }
            catch (Exception ex) when (
                !session.CommitAttempted
                && !cancellationToken.IsCancellationRequested
                && elapsed.GetElapsedTime() < Options.RetryTimeout
                && TransportFailure.Classify(ex) != TransportFailureKind.None)
            {
                failure = ExceptionDispatchInfo.Capture(ex);
            }

            try
            {
                await session.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested)
            {
                // The status of the session tells whether the rollback is confirmed.
            }

            // A commit without a known decision can still be applied, and a second run would then apply the transaction
            // twice. A session that sent no commit can only expire, so its rollback needs no confirmation.
            if (session.CommitAttempted && session.Status is not (KahunaTransactionStatus.Rolledback or KahunaTransactionStatus.Aborted))
                failure.Throw();

            int ceiling = Math.Min(500, 50 << Math.Min(attempt++, 4));
            await Task.Delay(Random.Shared.Next(ceiling / 2, ceiling + 1), cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Loads a Script reference allowing to reuse server caches and plannings 
    /// </summary>
    /// <param name="script"></param>
    /// <returns></returns>
    public KahunaTransactionScript LoadTransactionScript(string script)
    {
        return new(this, script);
    }

    public async Task<KahunaSequence> CreateSequence(
        string name,
        long initialValue = 0,
        long increment = 1,
        long? maxValue = null,
        int? blockSize = null,
        SequenceDurability durability = SequenceDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        (SequenceResponseType response, _, _) = await communication.CreateSequence(
            GetUrlFor(KahunaRoutingDomain.Sequence, name),
            name,
            initialValue,
            increment,
            maxValue,
            blockSize,
            durability,
            cancellationToken
        ).ConfigureAwait(false);

        if (response != SequenceResponseType.Success)
            throw new KahunaException("Failed to create sequence: " + response, response);

        KahunaSequence? sequence = await GetSequence(name, durability, cancellationToken).ConfigureAwait(false);
        if (sequence is null)
            throw new KahunaException("Created sequence could not be read", SequenceResponseType.Error);

        return sequence;
    }

    /// <summary>
    /// Rewrites a sequence's parameters — its current value above all — and starts a new incarnation of
    /// its value stream. This is the <c>setval</c> / <c>ALTER SEQUENCE RESTART</c> operation.
    ///
    /// <para><b>The call takes about one server block lease to return, by design.</b> A node that has
    /// lost the sequence's partition without noticing keeps issuing from the window it already reserved,
    /// and only revalidation stops it. The server withholds success until that can no longer happen, so
    /// a caller who is told the update succeeded can rely on it. For the same interval the sequence
    /// answers allocations with a retryable refusal. Budget a client deadline above the server's
    /// <c>SequencerBlockLease</c> (5 s by default) or a correct update reads as a timeout.</para>
    ///
    /// <para>Lowering the current value makes the sequence hand out values it has handed out before.
    /// That is what the operation is for; uniqueness across two incarnations is the caller's to
    /// decide.</para>
    /// </summary>
    /// <returns>The sequence as it reads after the update.</returns>
    public async Task<KahunaSequence> UpdateSequence(
        string name,
        SequenceUpdate update,
        SequenceDurability durability = SequenceDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        (SequenceResponseType response, _, _) = await communication.UpdateSequence(
            GetUrlFor(KahunaRoutingDomain.Sequence, name),
            name,
            update,
            durability,
            cancellationToken
        ).ConfigureAwait(false);

        if (response != SequenceResponseType.Success)
            throw new KahunaException("Failed to update sequence: " + response, response);

        KahunaSequence? sequence = await GetSequence(name, durability, cancellationToken).ConfigureAwait(false);
        if (sequence is null)
            throw new KahunaException("Updated sequence could not be read", SequenceResponseType.Error);

        return sequence;
    }

    public async Task<KahunaSequence?> GetSequence(
        string name,
        SequenceDurability durability = SequenceDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        (SequenceResponseType response, ReadOnlySequenceEntry? sequence, _) = await communication.GetSequence(
            GetUrlFor(KahunaRoutingDomain.Sequence, name),
            name,
            durability,
            cancellationToken
        ).ConfigureAwait(false);

        if (response == SequenceResponseType.NotFound)
            return null;

        if (response != SequenceResponseType.Success || sequence is null)
            throw new KahunaException("Failed to get sequence: " + response, response);

        return new(sequence);
    }

    public async Task<long> NextSequenceValue(
        string name,
        string? idempotencyKey = null,
        SequenceDurability durability = SequenceDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        // Reserves through the transport directly rather than through ReserveSequenceRange: that
        // method exists to build a KahunaSequenceRange, and this one reads a single field off it and
        // drops it. Calling it would cost both the range object and a second state machine. A shared
        // async helper would not help either — it would move the extra state machine onto the range
        // method instead. Only the failure check is shared, and it needs no task of its own.
        (SequenceResponseType response, SequenceAllocation allocation, _) = await communication.ReserveSequenceRange(
            GetUrlFor(KahunaRoutingDomain.Sequence, name),
            name,
            1,
            idempotencyKey,
            durability,
            cancellationToken
        ).ConfigureAwait(false);

        ThrowIfReservationFailed(response);

        return allocation.Start;
    }

    /// <summary>
    /// Maps a non-success reservation onto the exception both sequence entry points raise, so the two
    /// of them cannot drift apart. It is deliberately synchronous and static: an async helper would
    /// add a state machine to every reservation.
    /// </summary>
    private static void ThrowIfReservationFailed(SequenceResponseType response)
    {
        if (response != SequenceResponseType.Success)
            throw new KahunaException("Failed to reserve sequence range: " + response, response);
    }

    public async Task<KahunaSequenceRange> ReserveSequenceRange(
        string name,
        int count,
        string? idempotencyKey = null,
        SequenceDurability durability = SequenceDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        (SequenceResponseType response, SequenceAllocation allocation, _) = await communication.ReserveSequenceRange(
            GetUrlFor(KahunaRoutingDomain.Sequence, name),
            name,
            count,
            idempotencyKey,
            durability,
            cancellationToken
        ).ConfigureAwait(false);

        ThrowIfReservationFailed(response);

        return new(allocation.Name, allocation.Start, allocation.End, allocation.Count, allocation.Revision);
    }

    public async Task<bool> DeleteSequence(
        string name,
        SequenceDurability durability = SequenceDurability.Persistent,
        CancellationToken cancellationToken = default
    )
    {
        (SequenceResponseType response, _) = await communication.DeleteSequence(
            GetUrlFor(KahunaRoutingDomain.Sequence, name),
            name,
            durability,
            cancellationToken
        ).ConfigureAwait(false);

        if (response == SequenceResponseType.NotFound)
            return false;

        if (response != SequenceResponseType.Success)
            throw new KahunaException("Failed to delete sequence: " + response, response);

        return true;
    }
    
    // ── Backup / PITR ────────────────────────────────────────────────────────────────────────

    /// <summary>Takes a full backup on the node and returns its manifest.</summary>
    public Task<KahunaBackupInfo> TakeFullBackupAsync(CancellationToken cancellationToken = default) =>
        communication.TakeFullBackup(GetRoundRobinUrl(), cancellationToken);

    /// <summary>Takes an incremental backup on top of the given parent.</summary>
    public Task<KahunaBackupInfo> TakeIncrementalBackupAsync(Guid parentBackupId, CancellationToken cancellationToken = default) =>
        communication.TakeIncrementalBackup(GetRoundRobinUrl(), parentBackupId, cancellationToken);

    /// <summary>Takes a coordinated full backup using the cluster-wide safe snapshot timestamp.</summary>
    public Task<KahunaBackupInfo> TakeCoordinatedBackupAsync(CancellationToken cancellationToken = default) =>
        communication.TakeCoordinatedBackup(GetRoundRobinUrl(), cancellationToken);

    /// <summary>Lists all backup manifests in the node's local catalog.</summary>
    public Task<List<KahunaBackupInfo>> ListBackupsAsync(CancellationToken cancellationToken = default) =>
        communication.ListBackups(GetRoundRobinUrl(), cancellationToken);

    /// <summary>Resolves and validates the backup chain ending at the given leaf backup.</summary>
    public Task<List<KahunaBackupInfo>> GetBackupChainAsync(Guid leafBackupId, CancellationToken cancellationToken = default) =>
        communication.GetBackupChain(GetRoundRobinUrl(), leafBackupId, cancellationToken);

    /// <summary>
    /// Offline restore: copies the Full backup's checkpoint to <paramref name="targetDir"/> and
    /// replays incremental WAL segments up to <paramref name="targetTimeMs"/> (ms since Unix epoch;
    /// 0 = chain max). The operator can then start a fresh node with <c>--storage-path=targetDir</c>.
    /// </summary>
    public Task<KahunaRestoreResponse> RestoreAsync(Guid leafBackupId, string targetDir, long targetTimeMs = 0, CancellationToken cancellationToken = default) =>
        communication.Restore(GetRoundRobinUrl(), leafBackupId, targetDir, targetTimeMs, cancellationToken);

    /// <summary>
    /// Reclaims backup disk on the target node: sweeps orphaned/leftover artifacts and enforces the
    /// retention policy. When <paramref name="dryRun"/> is true, returns the inventory of what would be
    /// reclaimed without deleting anything.
    /// </summary>
    public Task<KahunaBackupGcResult> RunBackupGarbageCollectionAsync(bool dryRun = false, CancellationToken cancellationToken = default) =>
        communication.RunBackupGarbageCollection(GetRoundRobinUrl(), dryRun, cancellationToken);

    // ── MVCC snapshot floor ──────────────────────────────────────────────────────────────────

    /// <summary>
    /// Acquires or renews a refcounted snapshot hold protecting all revisions at/after the given timestamp.
    /// Idempotent by (holderId, timestamp): a repeat returns the same holdId and renews the lease.
    /// </summary>
    public Task<(KeyValueResponseType type, string holdId, HLCTimestamp leaseExpiry)> AcquireSnapshotHold(
        string holderId, HLCTimestamp timestamp, int leaseMs, CancellationToken cancellationToken = default) =>
        communication.AcquireSnapshotHold(GetRoundRobinUrl(), holderId, timestamp, leaseMs, cancellationToken);

    /// <summary>
    /// Renews an existing snapshot hold's lease.
    /// </summary>
    public Task<(KeyValueResponseType type, HLCTimestamp leaseExpiry)> RenewSnapshotHold(
        string holdId, int leaseMs, CancellationToken cancellationToken = default) =>
        communication.RenewSnapshotHold(GetRoundRobinUrl(), holdId, leaseMs, cancellationToken);

    /// <summary>
    /// Releases a snapshot hold. The effective floor rises when the lowest hold is released.
    /// </summary>
    public Task<KeyValueResponseType> ReleaseSnapshotHold(
        string holdId, CancellationToken cancellationToken = default) =>
        communication.ReleaseSnapshotHold(GetRoundRobinUrl(), holdId, cancellationToken);

    /// <summary>
    /// Returns the current effective snapshot floor and live hold count.
    /// </summary>
    public Task<(HLCTimestamp effectiveFloor, int liveHolds)> GetSnapshotFloor(
        CancellationToken cancellationToken = default) =>
        communication.GetSnapshotFloor(GetRoundRobinUrl(), cancellationToken);

    // ── History holds ────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Holds the history of each of <paramref name="partitions"/> from <paramref name="timestamp"/> for
    /// <paramref name="holderId"/>: every replica keeps the partition's WAL retained from there, so a watch can resume
    /// from <paramref name="timestamp"/> on any of them. One hold per partition; an acquire that repeats a partition the
    /// holder already holds renews that hold and moves it forward. Advance the holds with
    /// <see cref="RenewHistoryHolds"/> as the consumer commits its progress, so the retained WAL shrinks. A hold makes a
    /// resume likely, not certain.
    /// </summary>
    public Task<HistoryHoldAnswer> AcquireHistoryHolds(
        string holderId, IReadOnlyList<int> partitions, HLCTimestamp timestamp, int leaseMs, CancellationToken cancellationToken = default) =>
        communication.HistoryHold(GetRoundRobinUrl(), new HistoryHoldRequest(HistoryHoldOperation.Acquire, holderId, partitions, timestamp, leaseMs), cancellationToken);

    /// <summary>
    /// Renews the lease of <paramref name="holdIds"/> and, when <paramref name="timestamp"/> is not zero, moves them
    /// forward to it (never back). <see cref="KeyValueResponseType.DoesNotExist"/> means a hold was released or purged,
    /// and its history must be presumed reclaimed.
    /// </summary>
    public Task<HistoryHoldAnswer> RenewHistoryHolds(
        IReadOnlyList<string> holdIds, int leaseMs, HLCTimestamp timestamp = default, CancellationToken cancellationToken = default) =>
        communication.HistoryHold(GetRoundRobinUrl(), new HistoryHoldRequest(HistoryHoldOperation.Renew, Timestamp: timestamp, LeaseMs: leaseMs, HoldIds: holdIds), cancellationToken);

    /// <summary>Releases <paramref name="holdIds"/>.</summary>
    public Task<HistoryHoldAnswer> ReleaseHistoryHolds(IReadOnlyList<string> holdIds, CancellationToken cancellationToken = default) =>
        communication.HistoryHold(GetRoundRobinUrl(), new HistoryHoldRequest(HistoryHoldOperation.Release, HoldIds: holdIds), cancellationToken);

    /// <summary>Lists the registered history holds, of <paramref name="holderId"/> when given.</summary>
    public Task<HistoryHoldAnswer> ListHistoryHolds(string? holderId = null, CancellationToken cancellationToken = default) =>
        communication.HistoryHold(GetRoundRobinUrl(), new HistoryHoldRequest(HistoryHoldOperation.List, holderId), cancellationToken);

    /// <summary>
    /// Chooses the next server in the list of servers in a round-robin fashion
    /// </summary>
    /// <returns></returns>
    /// <summary>
    /// Rebuilds, for a method that hands back its transport task directly, the task an <c>async</c>
    /// wrapper would have returned had the work ahead of that transport call thrown. Without it,
    /// dropping the wrapper would move the throw from the returned task to the call itself, which a
    /// caller that starts an operation and awaits it later would observe.
    /// <para>
    /// The work that can throw is real: encoding a caller's owner or script string rejects null, and
    /// <see cref="IKahunaCommunication"/> is public, so an injected transport may throw before it ever
    /// returns a task.
    /// </para>
    /// <para>
    /// One residual difference: awaiting a cancelled task built here surfaces a
    /// <see cref="TaskCanceledException"/> rather than the original <see cref="OperationCanceledException"/>.
    /// The former derives from the latter and carries the same token, so a catch of the latter is
    /// unaffected. No public API can attach the original instance to a cancelled task.
    /// </para>
    /// </summary>
    private static Task<T> FromSynchronousFailure<T>(Exception exception)
    {
        TaskCompletionSource<T> promise = new();

        if (exception is OperationCanceledException canceled)
            promise.TrySetCanceled(canceled.CancellationToken);
        else
            promise.TrySetException(exception);

        return promise.Task;
    }

    private string GetRoundRobinUrl()
    {
        // Single-endpoint clients skip the interlocked counter: it would only add cross-core
        // cache-line contention on the hot path without affecting the chosen URL.
        if (urls.Length == 1)
            return urls[0];

        int serverPointer = Interlocked.Increment(ref currentServer);
        return urls[Math.Abs(serverPointer) % urls.Length];
    }
}
