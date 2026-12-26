using System.Reflection;
using Kahuna.Server.Configuration;

namespace Kahuna.Server.Tests;

/// <summary>
/// Coverage for the configuration a clustered server runs on.
/// <para>
/// The clustered server used to build its <see cref="KahunaConfiguration"/> from a hand-written copy of the
/// embedded mapping. Every knob added to one copy and not the other parsed, bound, and was then ignored on one
/// node shape: on a cluster the backup settings and the durable-record retention budget, on a standalone node
/// the checkpoint interval and the published-head switch. These cases follow each such flag from the command
/// line to the configuration the managers read, and pin that the server adds nothing to the shared mapping
/// except the settings only a server has.
/// </para>
/// </summary>
public sealed class TestServerConfigurationSurface
{
    /// <summary>The settings a server sets on top of the shared mapping. Every other field must come from it.</summary>
    private static readonly HashSet<string> ServerOnlySettings = new(StringComparer.Ordinal)
    {
        nameof(KahunaConfiguration.HttpsCertificate),
        nameof(KahunaConfiguration.HttpsCertificatePassword),
        nameof(KahunaConfiguration.InterNodeGrpcScheme),
        nameof(KahunaConfiguration.AdvertisedClientEndpoint),
        nameof(KahunaConfiguration.AdvertisedClientScheme),
        nameof(KahunaConfiguration.AdvertisePeerEndpoints),
        nameof(KahunaConfiguration.RoutingHintsEnabled),
        nameof(KahunaConfiguration.WatchSseKeepAliveInterval),
        nameof(KahunaConfiguration.AdvertisedNativeEndpoint),
        nameof(KahunaConfiguration.NativeMaxRequestsInFlight),
        nameof(KahunaConfiguration.NativeIdleTimeoutMs),
    };

    /// <summary>Non-default values throughout, so a missed assignment cannot pass by coincidence.</summary>
    private static KahunaCommandLineOptions NonDefaultOptions() => new()
    {
        StorageRevision = "v1",
        ExtensionOptions = ["acme.mode=fast"],
        DurableRecordRetentionMax = 1_234,
        DurableRecordRetentionMaxBytes = 5_678_901,
        DurableRecordRetentionHeapPressure = 0.5,
        DurableRetainedStateHeapShare = 0.25,
        DurableRecordRetentionFloorSeconds = 45,
        DurableMaintenanceIntervalSeconds = 4,
        PitrBackupDir = "/srv/kahuna/backups",
        PitrBackupScratchDir = "/srv/kahuna/scratch",
        PitrBackupClusterId = "cluster-a",
        PitrBackupMacKeyFile = "/etc/kahuna/mac.key",
        PitrRestoreRoot = "/srv/kahuna/restores",
        PitrAllowUnconfinedRemoteRestore = true,
        BackupRetentionMaxChains = 3,
        BackupRetentionMaxAgeSeconds = 7_200,
        BackupRetentionMaxBytes = 9_999,
        BackupGcIntervalSeconds = 600,
        BackupRestoreThrottleMbps = 7,
        BackupCaptureThrottleMbps = 11,
        BackupApplyBarrierTimeoutSeconds = 21,
        CheckpointIntervalSeconds = 17,
        DisablePublishedHeadReads = true,
        DisableKeyScopedApplyWait = true,
        TrimFlushedRevisions = true,
        PinnedValuePayloads = true,
        PinnedValuePayloadMinBytes = 64,
        RaftGrpcScheme = "http://",
        AdvertisedClientEndpoint = "https://node9:8082",
        AdvertisedClientScheme = "http://",
        DisablePeerEndpointAdvertisement = true,
        DisableRoutingHints = true,
        StorageCompactionRateMbps = 13,
        StorageMaxBackgroundCompactions = 3,
        StorageSharedMemtableBudgetMb = 48,
        StorageSharedCacheMb = 96,
        WatchMaxBufferedBytesPerNode = 123_456_789,
        WatchSseKeepAliveSeconds = 7,
        MaxConcurrentConnections = 321,
        NativePorts = ["8090"],
        NativeMaxRequestsInFlight = 77,
        NativeIdleTimeoutMs = 9_000,
    };

    [Fact]
    public void WatchBufferBudgetAndKeepAlive_ReachTheServerConfiguration_AndNegativesAreRefused()
    {
        KahunaCommandLineOptions opts = NonDefaultOptions();
        KahunaConfiguration server = ServerConfigurationFactory.Create(opts);
        KahunaConfiguration embedded = EmbeddedKahunaNode.CreateKahunaConfiguration(
            EmbeddedOptionsFactory.CreateEmbeddedOptions(opts), singleProcessRaftGroup: false);

        Assert.Equal(123_456_789, server.WatchMaxBufferedBytesPerNode);
        Assert.Equal(123_456_789, embedded.WatchMaxBufferedBytesPerNode);
        Assert.Equal(TimeSpan.FromSeconds(7), server.WatchSseKeepAliveInterval);

        KahunaCommandLineOptions parsed = CommandLine.Parser.Default
            .ParseArguments<KahunaCommandLineOptions>(["--storage-revision", "v1"]).Value;
        Assert.Equal(1024L * 1024 * 1024, ServerConfigurationFactory.Create(parsed).WatchMaxBufferedBytesPerNode);
        Assert.Equal(TimeSpan.FromSeconds(15), ServerConfigurationFactory.Create(parsed).WatchSseKeepAliveInterval);
        Assert.Equal(16_384, parsed.MaxConcurrentConnections);

        opts.WatchMaxBufferedBytesPerNode = -1;
        Assert.Contains("WatchMaxBufferedBytesPerNode", Assert.Throws<KahunaServerException>(() => ServerConfigurationFactory.Create(opts)).Message);

        opts = NonDefaultOptions();
        opts.WatchSseKeepAliveSeconds = -1;
        Assert.Contains("--watch-sse-keepalive-seconds", Assert.Throws<KahunaServerException>(() => ServerConfigurationFactory.Create(opts)).Message);

        opts = NonDefaultOptions();
        opts.MaxConcurrentConnections = -1;
        Assert.Contains("--max-concurrent-connections", Assert.Throws<KahunaServerException>(() => ServerConfigurationFactory.Create(opts)).Message);
    }

    /// <summary>
    /// The write aggregator fires its wakes from the dedicated timer thread on both node shapes unless the flag
    /// turns that off. The timer queue fires a millisecond-scale delay at the next kernel tick on Linux, so no
    /// node shape may get it by default.
    /// </summary>
    [Theory]
    [InlineData(null, true)]
    [InlineData("true", true)]
    [InlineData("false", false)]
    public void PreciseWriteWake_IsOnByDefaultOnBothNodeShapes_AndTakesTheValueGiven(string? value, bool expected)
    {
        string[] args = value is null
            ? ["--storage-revision", "v1"]
            : ["--storage-revision", "v1", "--kv-write-precise-wake", value];

        CommandLine.ParserResult<KahunaCommandLineOptions> result = CommandLine.Parser.Default.ParseArguments<KahunaCommandLineOptions>(args);
        Assert.Equal(CommandLine.ParserResultType.Parsed, result.Tag);

        KahunaConfiguration server = ServerConfigurationFactory.Create(result.Value);
        KahunaConfiguration embedded = EmbeddedKahunaNode.CreateKahunaConfiguration(
            EmbeddedOptionsFactory.CreateEmbeddedOptions(result.Value), singleProcessRaftGroup: false);

        Assert.Equal(expected, server.KeyValueWritePreciseWake);
        Assert.Equal(expected, embedded.KeyValueWritePreciseWake);

        // An embedding host that sets nothing gets the same default.
        Assert.True(new EmbeddedKahunaOptions().KeyValueWritePreciseWake);
    }

    /// <summary>
    /// The flags that select the record shape of a durable commit take a value on both node shapes, and a node
    /// that states nothing runs the defaults of the embedded options. A bare switch could not turn a true default
    /// off, so each flag takes "true" or "false".
    /// </summary>
    [Theory]
    [InlineData(null, null, null, null, null)]
    [InlineData("true", null, null, null, null)]
    [InlineData("false", null, null, null, null)]
    [InlineData(null, "true", null, null, null)]
    [InlineData(null, "false", null, null, null)]
    [InlineData(null, null, "true", null, null)]
    [InlineData(null, null, "false", null, null)]
    [InlineData(null, null, null, "true", null)]
    [InlineData(null, null, null, "false", null)]
    [InlineData(null, null, null, null, "true")]
    [InlineData(null, null, null, null, "false")]
    [InlineData("true", "true", "true", "true", "true")]
    public void CommitShapeFlags_TakeTheValueGiven_AndKeepTheEmbeddedDefaults(string? materializeOnResolve, string? applyTimeValidation, string? mergeSettles, string? bundleEntry, string? stagedCommit)
    {
        List<string> args = ["--storage-revision", "v1"];
        if (materializeOnResolve is not null)
            args.AddRange(["--durable-materialize-on-resolve", materializeOnResolve]);
        if (applyTimeValidation is not null)
            args.AddRange(["--one-phase-apply-time-validation", applyTimeValidation]);
        if (mergeSettles is not null)
            args.AddRange(["--durable-merge-adjacent-settles", mergeSettles]);
        if (bundleEntry is not null)
            args.AddRange(["--durable-one-phase-bundle-entry", bundleEntry]);
        if (stagedCommit is not null)
            args.AddRange(["--durable-staged-commit", stagedCommit]);

        CommandLine.ParserResult<KahunaCommandLineOptions> result = CommandLine.Parser.Default.ParseArguments<KahunaCommandLineOptions>(args);
        Assert.Equal(CommandLine.ParserResultType.Parsed, result.Tag);

        EmbeddedKahunaOptions defaults = new();
        bool expectedMaterialize = materializeOnResolve is null ? defaults.DurableMaterializeOnResolve : bool.Parse(materializeOnResolve);
        bool expectedValidation = applyTimeValidation is null ? defaults.OnePhaseApplyTimeValidation : bool.Parse(applyTimeValidation);
        bool expectedMerge = mergeSettles is null ? defaults.DurableMergeAdjacentSettles : bool.Parse(mergeSettles);
        bool expectedBundle = bundleEntry is null ? defaults.DurableOnePhaseBundleEntry : bool.Parse(bundleEntry);
        bool expectedStaged = stagedCommit is null ? defaults.DurableStagedCommit : bool.Parse(stagedCommit);

        KahunaConfiguration server = ServerConfigurationFactory.Create(result.Value);
        KahunaConfiguration embedded = EmbeddedKahunaNode.CreateKahunaConfiguration(
            EmbeddedOptionsFactory.CreateEmbeddedOptions(result.Value), singleProcessRaftGroup: false);

        Assert.Equal(expectedMaterialize, server.DurableMaterializeOnResolve);
        Assert.Equal(expectedMaterialize, embedded.DurableMaterializeOnResolve);
        Assert.Equal(expectedValidation, server.OnePhaseApplyTimeValidation);
        Assert.Equal(expectedValidation, embedded.OnePhaseApplyTimeValidation);
        Assert.Equal(expectedMerge, server.DurableMergeAdjacentSettles);
        Assert.Equal(expectedMerge, embedded.DurableMergeAdjacentSettles);
        Assert.Equal(expectedBundle, server.DurableOnePhaseBundleEntry);
        Assert.Equal(expectedBundle, embedded.DurableOnePhaseBundleEntry);
        Assert.Equal(expectedStaged, server.DurableStagedCommit);
        Assert.Equal(expectedStaged, embedded.DurableStagedCommit);

        // The configuration of an embedding host that sets nothing has the same defaults.
        KahunaConfiguration plain = new();
        Assert.Equal(plain.DurableMaterializeOnResolve, defaults.DurableMaterializeOnResolve);
        Assert.Equal(plain.OnePhaseApplyTimeValidation, defaults.OnePhaseApplyTimeValidation);
        Assert.Equal(plain.DurableMergeAdjacentSettles, defaults.DurableMergeAdjacentSettles);
        Assert.Equal(plain.DurableOnePhaseBundleEntry, defaults.DurableOnePhaseBundleEntry);
        Assert.Equal(plain.DurableStagedCommit, defaults.DurableStagedCommit);

        // The staged commit needs every node on a build that applies it, so a node takes it only when it is asked to.
        Assert.False(defaults.DurableStagedCommit);

        // The settle installs the committed values unless a node states otherwise.
        Assert.True(defaults.DurableMaterializeOnResolve);
    }

    [Fact]
    public void FlagsTheClusterUsedToIgnore_ReachTheServerConfiguration()
    {
        KahunaConfiguration configuration = ServerConfigurationFactory.Create(NonDefaultOptions());

        Assert.Equal(1_234, configuration.DurableRecordRetentionMax);
        Assert.Equal(5_678_901, configuration.DurableRecordRetentionMaxBytes);
        Assert.Equal(0.5, configuration.DurableRecordRetentionHeapPressure);
        Assert.Equal(0.25, configuration.DurableRetainedStateHeapShare);
        Assert.Equal(TimeSpan.FromSeconds(45), configuration.DurableRecordRetentionFloor);
        Assert.Equal(TimeSpan.FromSeconds(4), configuration.DurableMaintenanceInterval);

        Assert.Equal("/srv/kahuna/backups", configuration.BackupDir);
        Assert.Equal("local", configuration.BackupTarget);
        Assert.Equal("/srv/kahuna/scratch", configuration.BackupScratchDir);
        Assert.Equal("cluster-a", configuration.BackupClusterId);
        Assert.Equal("/etc/kahuna/mac.key", configuration.BackupMacKeyFile);
        Assert.Equal("/srv/kahuna/restores", configuration.RestoreRoot);
        Assert.True(configuration.AllowUnconfinedRemoteRestore);
        Assert.Equal(3, configuration.BackupRetentionMaxChains);
        Assert.Equal(TimeSpan.FromSeconds(7_200), configuration.BackupRetentionMaxAge);
        Assert.Equal(9_999, configuration.BackupRetentionMaxBytes);
        Assert.Equal(TimeSpan.FromSeconds(600), configuration.BackupGcInterval);
        Assert.Equal(7_000_000, configuration.BackupRestoreThrottleBytesPerSec);
        Assert.Equal(11_000_000, configuration.BackupCaptureThrottleBytesPerSec);
        Assert.Equal(TimeSpan.FromSeconds(21), configuration.BackupApplyBarrierTimeout);
    }

    [Fact]
    public void StorageCompactionSettings_ReachBothNodeShapes_AndDefaultToTheBackendsOwn()
    {
        KahunaCommandLineOptions opts = NonDefaultOptions();
        KahunaConfiguration server = ServerConfigurationFactory.Create(opts);
        KahunaConfiguration embedded = EmbeddedKahunaNode.CreateKahunaConfiguration(
            EmbeddedOptionsFactory.CreateEmbeddedOptions(opts), singleProcessRaftGroup: false);

        foreach (KahunaConfiguration configuration in new[] { server, embedded })
        {
            Assert.Equal(13_000_000, configuration.StorageCompactionRateBytesPerSec);
            Assert.Equal(3, configuration.StorageMaxBackgroundCompactions);
        }

        KahunaConfiguration defaults = new();
        Assert.Equal(0, defaults.StorageCompactionRateBytesPerSec);
        Assert.Equal(0, defaults.StorageMaxBackgroundCompactions);
    }

    [Theory]
    [InlineData(-1, 0, "--storage-compaction-rate-mbps")]
    [InlineData(0, -2, "--storage-max-background-compactions")]
    public void NegativeStorageCompactionSettings_AreRefused(int rateMbps, int compactions, string flag)
    {
        KahunaCommandLineOptions opts = NonDefaultOptions();
        opts.StorageCompactionRateMbps = rateMbps;
        opts.StorageMaxBackgroundCompactions = compactions;

        KahunaServerException ex = Assert.Throws<KahunaServerException>(() => ServerConfigurationFactory.Create(opts));
        Assert.Contains(flag, ex.Message);
    }

    [Fact]
    public void TheSharedMemory_ReachesBothNodeShapes_AndDefaultsToNone()
    {
        KahunaCommandLineOptions opts = NonDefaultOptions();
        KahunaConfiguration server = ServerConfigurationFactory.Create(opts);
        KahunaConfiguration embedded = EmbeddedKahunaNode.CreateKahunaConfiguration(
            EmbeddedOptionsFactory.CreateEmbeddedOptions(opts), singleProcessRaftGroup: false);

        foreach (KahunaConfiguration configuration in new[] { server, embedded })
        {
            Assert.Equal(48L * 1024 * 1024, configuration.StorageSharedMemtableBudgetBytes);
            Assert.Equal(96L * 1024 * 1024, configuration.StorageSharedCacheBytes);
            Assert.Equal(48L * 1024 * 1024, configuration.SharedMemory!.MemtableBudgetBytes);
            Assert.Equal(96L * 1024 * 1024, configuration.SharedMemory.CacheBytes);

            // The WAL and the store of a node read it from one configuration; both must get the same object.
            Assert.Same(configuration.SharedMemory, configuration.SharedMemory);
        }

        KahunaCommandLineOptions parsed = CommandLine.Parser.Default
            .ParseArguments<KahunaCommandLineOptions>(["--storage-revision", "v1"]).Value;
        Assert.Equal(0, ServerConfigurationFactory.Create(parsed).StorageSharedMemtableBudgetBytes);
        Assert.Equal(0, ServerConfigurationFactory.Create(parsed).StorageSharedCacheBytes);
        Assert.Null(ServerConfigurationFactory.Create(parsed).SharedMemory);

        // Either size alone makes a shared memory.
        Assert.Equal(64L * 1024 * 1024, new KahunaConfiguration { StorageSharedCacheBytes = 64L * 1024 * 1024 }.SharedMemory!.CacheBytes);
        Assert.Equal(0, new KahunaConfiguration { StorageSharedCacheBytes = 64L * 1024 * 1024 }.SharedMemory!.MemtableBudgetBytes);
        Assert.Null(EmbeddedKahunaNode.CreateKahunaConfiguration(new EmbeddedKahunaOptions(), singleProcessRaftGroup: true).SharedMemory);
    }

    [Fact]
    public void ExtensionOptions_ReachBothNodeShapes_AndDefaultToNone()
    {
        KahunaCommandLineOptions parsed = CommandLine.Parser.Default.ParseArguments<KahunaCommandLineOptions>(
            ["--storage-revision", "v1", "--extension-option", "solarium.environment=io_uring", "acme.url=https://h/?a=b"]).Value;
        KahunaConfiguration server = ServerConfigurationFactory.Create(parsed);
        KahunaConfiguration embedded = EmbeddedKahunaNode.CreateKahunaConfiguration(
            EmbeddedOptionsFactory.CreateEmbeddedOptions(parsed), singleProcessRaftGroup: false);

        foreach (KahunaConfiguration configuration in new[] { server, embedded })
        {
            Assert.Equal(2, configuration.ExtensionOptions.Count);
            Assert.Equal("io_uring", configuration.ExtensionOptions["solarium.environment"]);

            // The value is everything after the first '='.
            Assert.Equal("https://h/?a=b", configuration.ExtensionOptions["acme.url"]);
        }

        KahunaCommandLineOptions none = CommandLine.Parser.Default
            .ParseArguments<KahunaCommandLineOptions>(["--storage-revision", "v1"]).Value;
        Assert.Empty(ServerConfigurationFactory.Create(none).ExtensionOptions);
        Assert.Empty(EmbeddedKahunaNode.CreateKahunaConfiguration(new EmbeddedKahunaOptions(), singleProcessRaftGroup: true).ExtensionOptions);
    }

    [Theory]
    [InlineData(new[] { "solarium.environment" }, "must be key=value")]
    [InlineData(new[] { "=io_uring" }, "must be key=value")]
    [InlineData(new[] { "solarium.environment=io_uring", "solarium.environment=default" }, "more than once")]
    public void AnExtensionOptionWithoutKeyAndValue_OrAKeyGivenTwice_IsRefused(string[] values, string expected)
    {
        KahunaCommandLineOptions opts = NonDefaultOptions();
        opts.ExtensionOptions = values;

        KahunaServerException ex = Assert.Throws<KahunaServerException>(() => ServerConfigurationFactory.Create(opts));
        Assert.Contains("--extension-option", ex.Message);
        Assert.Contains(expected, ex.Message);
    }

    [Fact]
    public void TheExtensionOptionFlag_ParsesSeveralValuesAfterOneFlag_AndRefusesASecondFlag()
    {
        CommandLine.ParserResult<KahunaCommandLineOptions> several = CommandLine.Parser.Default.ParseArguments<KahunaCommandLineOptions>(
            ["--extension-option", "a.x=1", "b.y=2"]);
        Assert.Equal(["a.x=1", "b.y=2"], several.Value.ExtensionOptions!);

        CommandLine.ParserResult<KahunaCommandLineOptions> repeated = CommandLine.Parser.Default.ParseArguments<KahunaCommandLineOptions>(
            ["--extension-option", "a.x=1", "--extension-option", "b.y=2"]);
        Assert.Equal(CommandLine.ParserResultType.NotParsed, repeated.Tag);
    }

    [Theory]
    [InlineData(new[] { "--rocksdb-shared-memtable-budget-mb", "64" }, 64)]
    [InlineData(new[] { "--rocksdb-shared-memtable-budget-mb", "64", "--storage-shared-memtable-budget-mb", "32" }, 32)]
    [InlineData(new[] { "--storage-shared-memtable-budget-mb", "32" }, 32)]
    public void TheFormerRocksDbMemtableBudgetFlag_SetsTheSharedBudget_UnlessTheNewOneIsSet(string[] args, int expectedMb)
    {
        KahunaCommandLineOptions parsed = CommandLine.Parser.Default
            .ParseArguments<KahunaCommandLineOptions>(["--storage-revision", "v1", .. args]).Value;

        Assert.Equal(expectedMb * 1024L * 1024, ServerConfigurationFactory.Create(parsed).StorageSharedMemtableBudgetBytes);
    }

    [Theory]
    [InlineData(new[] { "--rocksdb-shared-memory-budget-mb", "512" }, 512)]
    [InlineData(new[] { "--rocksdb-shared-memory-budget-mb", "512", "--storage-shared-cache-mb", "320" }, 320)]
    [InlineData(new[] { "--storage-shared-cache-mb", "320" }, 320)]
    public void TheFormerRocksDbCacheFlag_SetsTheSharedCache_UnlessTheNewOneIsSet(string[] args, int expectedMb)
    {
        KahunaCommandLineOptions parsed = CommandLine.Parser.Default
            .ParseArguments<KahunaCommandLineOptions>(["--storage-revision", "v1", .. args]).Value;

        Assert.Equal(expectedMb * 1024L * 1024, ServerConfigurationFactory.Create(parsed).StorageSharedCacheBytes);
    }

    [Theory]
    [InlineData(-1, 0, "--storage-shared-memtable-budget-mb")]
    [InlineData(0, -1, "--storage-shared-cache-mb")]
    [InlineData(128, 64, "at most")]
    public void ANegativeSharedMemory_OrABudgetPastTheCache_IsRefused(int budgetMb, int cacheMb, string expected)
    {
        KahunaCommandLineOptions opts = NonDefaultOptions();
        opts.StorageSharedMemtableBudgetMb = budgetMb;
        opts.StorageSharedCacheMb = cacheMb;

        KahunaServerException ex = Assert.Throws<KahunaServerException>(() => ServerConfigurationFactory.Create(opts));
        Assert.Contains(expected, ex.Message);
    }

    /// <summary>
    /// The shared RocksDB cache charges its write-buffer manager's memtables into it, so it takes its size and
    /// its memtable budget from the shared memory and refuses to start without both.
    /// </summary>
    [Fact]
    public void RocksDbSharedMemory_TakesTheSharedCacheAndMemtableBudget_AndRefusesToStartWithoutThem()
    {
        EmbeddedKahunaOptions options = new()
        {
            Storage = "rocksdb",
            WalStorage = "rocksdb",
            RocksDbSharedMemoryEnabled = true,
            StorageSharedCacheMb = 64,
        };

        KahunaServerException ex = Assert.Throws<KahunaServerException>(() => EmbeddedKahunaNode.CreateSharedResources(options));
        Assert.Contains("--storage-shared-memtable-budget-mb", ex.Message);

        options.StorageSharedCacheMb = 0;
        options.StorageSharedMemtableBudgetMb = 16;
        ex = Assert.Throws<KahunaServerException>(() => EmbeddedKahunaNode.CreateSharedResources(options));
        Assert.Contains("--storage-shared-cache-mb", ex.Message);

        options.StorageSharedCacheMb = 64;
        using (Kommander.WAL.RocksDbSharedResources resources = EmbeddedKahunaNode.CreateSharedResources(options)!)
        {
            Assert.Equal(16UL * 1024 * 1024, (ulong)RocksDbSharp.Native.Instance.rocksdb_write_buffer_manager_buffer_size(resources.WriteBufferManagerHandle));
            Assert.Equal(64UL * 1024 * 1024, (ulong)RocksDbSharp.Native.Instance.rocksdb_cache_get_capacity(resources.BlockCache.Handle));
        }

        // Sharing needs both databases on RocksDB; otherwise there is no bundle, budget or not.
        options.WalStorage = "memory";
        Assert.Null(EmbeddedKahunaNode.CreateSharedResources(options));
    }

    [Fact]
    public void ServerOnlySettings_ReachTheServerConfiguration()
    {
        KahunaConfiguration configuration = ServerConfigurationFactory.Create(NonDefaultOptions());

        Assert.Equal("http://", configuration.InterNodeGrpcScheme);
        Assert.Equal("https://node9:8082", configuration.AdvertisedClientEndpoint);
        Assert.Equal("http://", configuration.AdvertisedClientScheme);
        Assert.False(configuration.AdvertisePeerEndpoints);
        Assert.False(configuration.RoutingHintsEnabled);
        Assert.False(configuration.SingleProcessRaftGroup);
        Assert.Equal("tls://node9:8090", configuration.AdvertisedNativeEndpoint);
        Assert.Equal(77, configuration.NativeMaxRequestsInFlight);
        Assert.Equal(9_000, configuration.NativeIdleTimeoutMs);
    }

    [Fact]
    public void TheAdvertisedNativeEndpoint_TakesTheSchemeOfTheListener_AndDefaultsToTheFirstNativePort()
    {
        KahunaCommandLineOptions opts = NonDefaultOptions();
        opts.NativePorts = [];
        opts.NativeCleartextPorts = ["8091", "8092"];
        Assert.Equal("tcp://node9:8091", ServerConfigurationFactory.Create(opts).AdvertisedNativeEndpoint);

        opts.AdvertisedClientEndpoint = "";
        opts.RaftHost = "raft-host";
        Assert.Equal("tcp://raft-host:8091", ServerConfigurationFactory.Create(opts).AdvertisedNativeEndpoint);

        opts.AdvertisedNativeEndpoint = "proxy:9000";
        Assert.Equal("tcp://proxy:9000", ServerConfigurationFactory.Create(opts).AdvertisedNativeEndpoint);

        opts.NativePorts = ["8090"];
        Assert.Equal("tls://proxy:9000", ServerConfigurationFactory.Create(opts).AdvertisedNativeEndpoint);

        opts.AdvertisedNativeEndpoint = "tcp://proxy:9000";
        Assert.Equal("tcp://proxy:9000", ServerConfigurationFactory.Create(opts).AdvertisedNativeEndpoint);

        opts.AdvertisedNativeEndpoint = "https://proxy:9000";
        Assert.Contains("--advertised-native-endpoint", Assert.Throws<KahunaServerException>(() => ServerConfigurationFactory.Create(opts)).Message);

        opts = NonDefaultOptions();
        opts.NativePorts = [];
        Assert.Equal("", ServerConfigurationFactory.Create(opts).AdvertisedNativeEndpoint);
    }

    [Fact]
    public void TheAdvertisedNativeEndpoint_NamesOnlyAListenerTheNodeBinds()
    {
        KahunaCommandLineOptions opts = NonDefaultOptions();
        opts.HttpsCertificate = "node.pfx";
        opts.NativePorts = [];
        opts.NativeCleartextPorts = ["8091"];

        // Beside a certificate, a cleartext listener is bound only with the plaintext opt-in.
        opts.AllowPlaintextListener = false;
        Assert.Equal("", NativeEndpointAdvertisement.Resolve(opts));

        opts.AllowPlaintextListener = true;
        Assert.Equal("tcp://node9:8091", NativeEndpointAdvertisement.Resolve(opts));

        // The TLS listener comes first when both are bound, and it is the only one bound without the opt-in.
        opts.NativePorts = ["8090"];
        Assert.Equal("tls://node9:8090", NativeEndpointAdvertisement.Resolve(opts));

        opts.AllowPlaintextListener = false;
        Assert.Equal("tls://node9:8090", NativeEndpointAdvertisement.Resolve(opts));

        // A value the operator gave can name a proxy, so it is kept even when no local listener matches it.
        opts.NativePorts = [];
        opts.AdvertisedNativeEndpoint = "tcp://proxy:9000";
        Assert.Equal("tcp://proxy:9000", NativeEndpointAdvertisement.Resolve(opts));
    }

    [Fact]
    public void NativeListenerLimits_AreRefusedBelowTheirMinimum()
    {
        KahunaCommandLineOptions opts = NonDefaultOptions();
        opts.NativeMaxRequestsInFlight = 0;
        Assert.Contains("--native-max-requests-in-flight", Assert.Throws<KahunaServerException>(() => ServerConfigurationFactory.Create(opts)).Message);

        opts = NonDefaultOptions();
        opts.NativeIdleTimeoutMs = -1;
        Assert.Contains("--native-idle-timeout-ms", Assert.Throws<KahunaServerException>(() => ServerConfigurationFactory.Create(opts)).Message);

        KahunaCommandLineOptions parsed = CommandLine.Parser.Default
            .ParseArguments<KahunaCommandLineOptions>(["--storage-revision", "v1"]).Value;
        Assert.Equal(4096, parsed.NativeMaxRequestsInFlight);
        Assert.Equal(300_000, parsed.NativeIdleTimeoutMs);
        Assert.Equal("", ServerConfigurationFactory.Create(parsed).AdvertisedNativeEndpoint);
    }

    [Fact]
    public void FlagsTheStandaloneNodeUsedToIgnore_ReachBothNodeShapes()
    {
        EmbeddedKahunaOptions embedded = EmbeddedOptionsFactory.CreateEmbeddedOptions(NonDefaultOptions());
        KahunaConfiguration standalone = EmbeddedKahunaNode.CreateKahunaConfiguration(embedded, singleProcessRaftGroup: true);
        KahunaConfiguration server = ServerConfigurationFactory.Create(NonDefaultOptions());

        Assert.Equal(TimeSpan.FromSeconds(17), standalone.CheckpointInterval);
        Assert.False(standalone.PublishedHeadReads);
        Assert.False(standalone.KeyScopedApplyWait);
        Assert.Equal(TimeSpan.FromSeconds(17), server.CheckpointInterval);
        Assert.False(server.PublishedHeadReads);
        Assert.False(server.KeyScopedApplyWait);
    }

    [Fact]
    public void RetainedPayloadFlags_ReachBothNodeShapes_AndDefaultOff()
    {
        EmbeddedKahunaOptions embedded = EmbeddedOptionsFactory.CreateEmbeddedOptions(NonDefaultOptions());
        KahunaConfiguration standalone = EmbeddedKahunaNode.CreateKahunaConfiguration(embedded, singleProcessRaftGroup: true);
        KahunaConfiguration server = ServerConfigurationFactory.Create(NonDefaultOptions());

        foreach (KahunaConfiguration configuration in new[] { standalone, server })
        {
            Assert.True(configuration.TrimFlushedRevisions);
            Assert.True(configuration.PinnedValuePayloads);
            Assert.Equal(64, configuration.PinnedValuePayloadMinBytes);
        }

        KahunaCommandLineOptions parsed = CommandLine.Parser.Default
            .ParseArguments<KahunaCommandLineOptions>(["--storage-revision", "v1"]).Value;
        KahunaConfiguration defaults = ServerConfigurationFactory.Create(parsed);
        Assert.False(defaults.TrimFlushedRevisions);
        Assert.False(defaults.PinnedValuePayloads);
        Assert.Equal(KahunaConfiguration.DefaultPinnedValuePayloadMinBytes, defaults.PinnedValuePayloadMinBytes);

        KahunaConfiguration embeddedDefaults = EmbeddedKahunaNode.CreateKahunaConfiguration(new EmbeddedKahunaOptions(), singleProcessRaftGroup: true);
        Assert.False(embeddedDefaults.TrimFlushedRevisions);
        Assert.False(embeddedDefaults.PinnedValuePayloads);
        Assert.Equal(KahunaConfiguration.DefaultPinnedValuePayloadMinBytes, embeddedDefaults.PinnedValuePayloadMinBytes);
    }

    [Fact]
    public void RevisionsToCache_IsTheInMemoryRevisionArchive_OnBothNodeShapes()
    {
        KahunaCommandLineOptions opts = NonDefaultOptions();
        opts.RevisionsToKeepCached = 9;

        KahunaConfiguration standalone = EmbeddedKahunaNode.CreateKahunaConfiguration(
            EmbeddedOptionsFactory.CreateEmbeddedOptions(opts), singleProcessRaftGroup: true);
        KahunaConfiguration server = ServerConfigurationFactory.Create(opts);

        Assert.Equal(9, standalone.RevisionRetention);
        Assert.Equal(9, server.RevisionRetention);
    }

    [Fact]
    public void RevisionsToCache_DefaultsToFourOnEveryNodeShape()
    {
        KahunaCommandLineOptions parsed = CommandLine.Parser.Default
            .ParseArguments<KahunaCommandLineOptions>(["--storage-revision", "v1"]).Value;

        Assert.Equal(4, parsed.RevisionsToKeepCached);
        Assert.Equal(4, ServerConfigurationFactory.Create(parsed).RevisionRetention);

        // An embedding host that never sets the option gets the same value as the server.
        Assert.Equal(4, EmbeddedKahunaNode.CreateKahunaConfiguration(new EmbeddedKahunaOptions(), singleProcessRaftGroup: true).RevisionRetention);
        Assert.Equal(4, new KahunaConfiguration().RevisionRetention);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-3)]
    public void RevisionsToCache_BelowOne_IsRefused(int value)
    {
        KahunaCommandLineOptions opts = NonDefaultOptions();
        opts.RevisionsToKeepCached = value;

        KahunaServerException ex = Assert.Throws<KahunaServerException>(() => ServerConfigurationFactory.Create(opts));
        Assert.Contains("--revisions-to-cache", ex.Message);
    }

    /// <summary>
    /// The server configuration is the shared mapping plus the server-only settings, and nothing else: a
    /// server-side override of a shared field would bring back a knob that one node shape ignores.
    /// </summary>
    [Fact]
    public void ServerConfiguration_IsTheEmbeddedMapping_ExceptTheServerOnlySettings()
    {
        KahunaCommandLineOptions opts = NonDefaultOptions();
        KahunaConfiguration server = ServerConfigurationFactory.Create(opts);
        KahunaConfiguration embedded = EmbeddedKahunaNode.CreateKahunaConfiguration(
            EmbeddedOptionsFactory.CreateEmbeddedOptions(opts), singleProcessRaftGroup: false);

        List<string> differences = [];
        foreach (PropertyInfo property in typeof(KahunaConfiguration).GetProperties(BindingFlags.Public | BindingFlags.Instance))
        {
            if (!property.CanRead || property.GetIndexParameters().Length > 0 || ServerOnlySettings.Contains(property.Name))
                continue;

            // Each build gets its own registry instance; the content is checked by the function tests.
            if (property.PropertyType == typeof(Kahuna.Extensibility.KahunaFunctionRegistry))
                continue;

            // Each build gets its own shared memory object; compare its sizes.
            if (property.PropertyType == typeof(Kahuna.Server.Persistence.Providers.SharedStorageMemory))
            {
                if (server.SharedMemory?.MemtableBudgetBytes != embedded.SharedMemory?.MemtableBudgetBytes
                    || server.SharedMemory?.CacheBytes != embedded.SharedMemory?.CacheBytes)
                    differences.Add($"{property.Name}: the shared memory sizes differ");

                continue;
            }

            // Each build gets its own map of extension options; compare the entries.
            if (property.PropertyType == typeof(IReadOnlyDictionary<string, string>))
            {
                IReadOnlyDictionary<string, string> serverOptions = (IReadOnlyDictionary<string, string>)property.GetValue(server)!;
                IReadOnlyDictionary<string, string> embeddedOptions = (IReadOnlyDictionary<string, string>)property.GetValue(embedded)!;
                if (serverOptions.Count != embeddedOptions.Count
                    || serverOptions.Any(option => !embeddedOptions.TryGetValue(option.Key, out string? value) || value != option.Value))
                    differences.Add($"{property.Name}: the entries differ");

                continue;
            }

            // The same for the storage engines: compare what is registered, not the instance.
            if (property.PropertyType == typeof(Kahuna.Server.Persistence.Providers.StorageProviders))
            {
                if (!server.StorageProviders.BackendTypes.SequenceEqual(embedded.StorageProviders.BackendTypes)
                    || !server.StorageProviders.WalTypes.SequenceEqual(embedded.StorageProviders.WalTypes))
                    differences.Add($"{property.Name}: the registered storage types differ");

                continue;
            }

            if (!Equals(property.GetValue(server), property.GetValue(embedded)))
                differences.Add($"{property.Name}: server={property.GetValue(server)} embedded={property.GetValue(embedded)}");
        }

        Assert.True(differences.Count == 0, string.Join(Environment.NewLine, differences));
    }
}
