using CommandLine;
using Kommander;

namespace Kahuna.Server.Tests;

public sealed class TestKommanderConfigurationSurface
{
    private static readonly Dictionary<string, string> RaftToCliOptionProperties = new()
    {
        [nameof(RaftConfiguration.NodeName)] = nameof(KahunaCommandLineOptions.RaftNodeName),
        [nameof(RaftConfiguration.NodeId)] = nameof(KahunaCommandLineOptions.RaftNodeId),
        [nameof(RaftConfiguration.Host)] = nameof(KahunaCommandLineOptions.RaftHost),
        [nameof(RaftConfiguration.Port)] = nameof(KahunaCommandLineOptions.RaftPort),
        [nameof(RaftConfiguration.InitialPartitions)] = nameof(KahunaCommandLineOptions.InitialClusterPartitions),
        [nameof(RaftConfiguration.MaxPartitions)] = nameof(KahunaCommandLineOptions.RaftMaxPartitions),
        [nameof(RaftConfiguration.HttpScheme)] = nameof(KahunaCommandLineOptions.RaftHttpScheme),
        [nameof(RaftConfiguration.HttpAuthBearerToken)] = nameof(KahunaCommandLineOptions.RaftHttpAuthBearerToken),
        [nameof(RaftConfiguration.HttpTimeout)] = nameof(KahunaCommandLineOptions.RaftHttpTimeout),
        [nameof(RaftConfiguration.HttpVersion)] = nameof(KahunaCommandLineOptions.RaftHttpVersion),
        [nameof(RaftConfiguration.HeartbeatInterval)] = nameof(KahunaCommandLineOptions.RaftHeartbeatInterval),
        [nameof(RaftConfiguration.RecentHeartbeat)] = nameof(KahunaCommandLineOptions.RaftRecentHeartbeat),
        [nameof(RaftConfiguration.VotingTimeout)] = nameof(KahunaCommandLineOptions.RaftVotingTimeout),
        [nameof(RaftConfiguration.CheckLeaderInterval)] = nameof(KahunaCommandLineOptions.RaftCheckLeaderInterval),
        [nameof(RaftConfiguration.LeadershipBarrierTimeout)] = nameof(KahunaCommandLineOptions.RaftLeadershipBarrierTimeout),
        [nameof(RaftConfiguration.LeadershipConfirmationTimeout)] = nameof(KahunaCommandLineOptions.RaftLeadershipConfirmationTimeout),
        [nameof(RaftConfiguration.ProposalTimeout)] = nameof(KahunaCommandLineOptions.RaftProposalTimeout),
        [nameof(RaftConfiguration.WalStallStepDownTimeout)] = nameof(KahunaCommandLineOptions.RaftWalStallStepDownTimeout),
        [nameof(RaftConfiguration.WalStallWarnThreshold)] = nameof(KahunaCommandLineOptions.RaftWalStallWarnThreshold),
        [nameof(RaftConfiguration.EnableCheckQuorum)] = nameof(KahunaCommandLineOptions.RaftEnableCheckQuorum),
        [nameof(RaftConfiguration.CheckQuorumIntervalMultiplier)] = nameof(KahunaCommandLineOptions.RaftCheckQuorumIntervalMultiplier),
        [nameof(RaftConfiguration.TimerInitialDelay)] = nameof(KahunaCommandLineOptions.RaftTimerInitialDelay),
        [nameof(RaftConfiguration.UpdateNodesInterval)] = nameof(KahunaCommandLineOptions.RaftUpdateNodesInterval),
        [nameof(RaftConfiguration.StartElectionTimeout)] = nameof(KahunaCommandLineOptions.RaftStartElectionTimeout),
        [nameof(RaftConfiguration.EndElectionTimeout)] = nameof(KahunaCommandLineOptions.RaftEndElectionTimeout),
        [nameof(RaftConfiguration.StartElectionTimeoutIncrement)] = nameof(KahunaCommandLineOptions.RaftStartElectionTimeoutIncrement),
        [nameof(RaftConfiguration.EndElectionTimeoutIncrement)] = nameof(KahunaCommandLineOptions.RaftEndElectionTimeoutIncrement),
        [nameof(RaftConfiguration.SlowRaftStateMachineLog)] = nameof(KahunaCommandLineOptions.RaftSlowStateMachineLog),
        [nameof(RaftConfiguration.SlowRaftWALMachineLog)] = nameof(KahunaCommandLineOptions.RaftSlowWalMachineLog),
        [nameof(RaftConfiguration.InvariantChecks)] = nameof(KahunaCommandLineOptions.RaftInvariantChecks),
        [nameof(RaftConfiguration.ReadIOThreads)] = nameof(KahunaCommandLineOptions.ReadIOThreads),
        [nameof(RaftConfiguration.WriteIOThreads)] = nameof(KahunaCommandLineOptions.WriteIOThreads),
        [nameof(RaftConfiguration.CompactEveryOperations)] = nameof(KahunaCommandLineOptions.RaftCompactEveryOperations),
        [nameof(RaftConfiguration.CompactNumberEntries)] = nameof(KahunaCommandLineOptions.RaftCompactNumberEntries),
        [nameof(RaftConfiguration.MaxEntriesPerCompaction)] = nameof(KahunaCommandLineOptions.RaftMaxEntriesPerCompaction),
        [nameof(RaftConfiguration.ElectionTimeoutSeed)] = nameof(KahunaCommandLineOptions.RaftElectionTimeoutSeed),
        [nameof(RaftConfiguration.MaxQueuedClientProposalsPerPartition)] = nameof(KahunaCommandLineOptions.RaftMaxQueuedClientProposals),
        [nameof(RaftConfiguration.MaxWalQueueDepthPerPartition)] = nameof(KahunaCommandLineOptions.RaftMaxWalQueueDepthPerPartition),
        [nameof(RaftConfiguration.MaxGlobalWalQueueDepth)] = nameof(KahunaCommandLineOptions.RaftMaxGlobalWalQueueDepth),
        [nameof(RaftConfiguration.MaxWalBatchSize)] = nameof(KahunaCommandLineOptions.RaftMaxWalBatchSize),
        [nameof(RaftConfiguration.MaxWalGroupBatchPartitions)] = nameof(KahunaCommandLineOptions.RaftMaxWalGroupBatchPartitions),
        [nameof(RaftConfiguration.SqliteWalShardCount)] = nameof(KahunaCommandLineOptions.RaftSqliteWalShardCount),
        [nameof(RaftConfiguration.MaxDrainQuantumControl)] = nameof(KahunaCommandLineOptions.RaftMaxDrainQuantumControl),
        [nameof(RaftConfiguration.MaxDrainQuantumReplication)] = nameof(KahunaCommandLineOptions.RaftMaxDrainQuantumReplication),
        [nameof(RaftConfiguration.MaxDrainQuantumClient)] = nameof(KahunaCommandLineOptions.RaftMaxDrainQuantumClient),
        [nameof(RaftConfiguration.MaxDrainQuantumMaintenance)] = nameof(KahunaCommandLineOptions.RaftMaxDrainQuantumMaintenance),
        [nameof(RaftConfiguration.TransportSecurity)] = nameof(KahunaCommandLineOptions.NodeAuthMode),
        [nameof(RaftConfiguration.GrpcScheme)] = nameof(KahunaCommandLineOptions.RaftGrpcScheme),
        [nameof(RaftConfiguration.MaxPreAuthRequestBodyBytes)] = nameof(KahunaCommandLineOptions.RaftMaxPreAuthRequestBodyBytes),
        [nameof(RaftConfiguration.BackfillEnabled)] = nameof(KahunaCommandLineOptions.RaftBackfillEnabled),
        [nameof(RaftConfiguration.BackfillThreshold)] = nameof(KahunaCommandLineOptions.RaftBackfillThreshold),
        [nameof(RaftConfiguration.MaxBackfillEntriesPerRound)] = nameof(KahunaCommandLineOptions.RaftMaxBackfillEntriesPerRound),
        [nameof(RaftConfiguration.FollowerSaturationBackoff)] = nameof(KahunaCommandLineOptions.RaftFollowerSaturationBackoff),
        [nameof(RaftConfiguration.BackfillNoProgressPauseCap)] = nameof(KahunaCommandLineOptions.RaftBackfillNoProgressPauseCap),
        [nameof(RaftConfiguration.BackfillSeededCatchUpGraceCap)] = nameof(KahunaCommandLineOptions.RaftBackfillSeededCatchUpGraceCap),
        [nameof(RaftConfiguration.BackfillNoProgressAnchorFallbackShips)] = nameof(KahunaCommandLineOptions.RaftBackfillNoProgressAnchorFallbackShips),
        [nameof(RaftConfiguration.BackfillNoProgressMinAge)] = nameof(KahunaCommandLineOptions.RaftBackfillNoProgressMinAge),
        [nameof(RaftConfiguration.LearnerPromotionLag)] = nameof(KahunaCommandLineOptions.RaftLearnerPromotionLag),
        [nameof(RaftConfiguration.LearnerPromotionStableWindow)] = nameof(KahunaCommandLineOptions.RaftLearnerPromotionStableWindow),
        [nameof(RaftConfiguration.LearnerPromotionStallWarningAfter)] = nameof(KahunaCommandLineOptions.RaftLearnerPromotionStallWarningAfter),
        [nameof(RaftConfiguration.GossipInterval)] = nameof(KahunaCommandLineOptions.RaftGossipInterval),
        [nameof(RaftConfiguration.GossipFanout)] = nameof(KahunaCommandLineOptions.RaftGossipFanout),
        [nameof(RaftConfiguration.PingTimeout)] = nameof(KahunaCommandLineOptions.RaftPingTimeout),
        [nameof(RaftConfiguration.IndirectPingFanout)] = nameof(KahunaCommandLineOptions.RaftIndirectPingFanout),
        [nameof(RaftConfiguration.SuspicionTimeout)] = nameof(KahunaCommandLineOptions.RaftSuspicionTimeout),
        [nameof(RaftConfiguration.DeadMemberEvictionGrace)] = nameof(KahunaCommandLineOptions.RaftDeadMemberEvictionGrace),
        [nameof(RaftConfiguration.SelfRepairPeerDownGrace)] = nameof(KahunaCommandLineOptions.RaftSelfRepairPeerDownGrace),
        [nameof(RaftConfiguration.PingInterval)] = nameof(KahunaCommandLineOptions.RaftPingInterval),
        [nameof(RaftConfiguration.MaxClockOffset)] = nameof(KahunaCommandLineOptions.RaftMaxClockOffset),
        [nameof(RaftConfiguration.ClockOffsetWarnThreshold)] = nameof(KahunaCommandLineOptions.RaftClockOffsetWarnThreshold),
        [nameof(RaftConfiguration.GrpcChannelsPerNode)] = nameof(KahunaCommandLineOptions.RaftGrpcChannelsPerNode),
        [nameof(RaftConfiguration.GrpcEnableMultipleHttp2Connections)] = nameof(KahunaCommandLineOptions.RaftGrpcEnableMultipleHttp2Connections),
        [nameof(RaftConfiguration.GrpcEnableSnapshotCompression)] = nameof(KahunaCommandLineOptions.RaftGrpcEnableSnapshotCompression),
        [nameof(RaftConfiguration.GrpcMaxMessageBytes)] = nameof(KahunaCommandLineOptions.RaftGrpcMaxMessageBytes),
        [nameof(RaftConfiguration.SnapshotReceiveSessionTtl)] = nameof(KahunaCommandLineOptions.RaftSnapshotReceiveSessionTtl),
        [nameof(RaftConfiguration.SnapshotMaxPendingSessions)] = nameof(KahunaCommandLineOptions.RaftSnapshotMaxPendingSessions),
        [nameof(RaftConfiguration.SnapshotMaxPendingBytes)] = nameof(KahunaCommandLineOptions.RaftSnapshotMaxPendingBytes),
        [nameof(RaftConfiguration.SnapshotStagingDirectory)] = nameof(KahunaCommandLineOptions.RaftSnapshotStagingDirectory),
        [nameof(RaftConfiguration.SnapshotStagingMemoryBytes)] = nameof(KahunaCommandLineOptions.RaftSnapshotStagingMemoryBytes),
        [nameof(RaftConfiguration.AllowLegacySnapshotSenders)] = nameof(KahunaCommandLineOptions.RaftAllowLegacySnapshotSenders),
        [nameof(RaftConfiguration.SnapshotTransferStepTimeout)] = nameof(KahunaCommandLineOptions.RaftSnapshotTransferStepTimeout),
        [nameof(RaftConfiguration.SnapshotChunkAckTimeout)] = nameof(KahunaCommandLineOptions.RaftSnapshotChunkAckTimeout),
        [nameof(RaftConfiguration.LostAcknowledgedEntriesPolicy)] = nameof(KahunaCommandLineOptions.RaftLostAcknowledgedEntriesPolicy),
        [nameof(RaftConfiguration.ReseedRequestTimeout)] = nameof(KahunaCommandLineOptions.RaftReseedRequestTimeout),
        [nameof(RaftConfiguration.EnableAutoRejoin)] = nameof(KahunaCommandLineOptions.RaftEnableAutoRejoin),
        [nameof(RaftConfiguration.EnableQuiescence)] = nameof(KahunaCommandLineOptions.RaftEnableQuiescence),
        [nameof(RaftConfiguration.QuiesceAfter)] = nameof(KahunaCommandLineOptions.RaftQuiesceAfter),
        [nameof(RaftConfiguration.EnableLeaderBalancer)] = nameof(KahunaCommandLineOptions.RaftEnableLeaderBalancer),
        [nameof(RaftConfiguration.LeaderBalancerReportInterval)] = nameof(KahunaCommandLineOptions.RaftLeaderBalancerReportInterval),
        [nameof(RaftConfiguration.LeaderBalancerInterval)] = nameof(KahunaCommandLineOptions.RaftLeaderBalancerInterval),
        [nameof(RaftConfiguration.LeaderBalancerReportTtl)] = nameof(KahunaCommandLineOptions.RaftLeaderBalancerReportTtl),
        [nameof(RaftConfiguration.CountDeadband)] = nameof(KahunaCommandLineOptions.RaftCountDeadband),
        [nameof(RaftConfiguration.LoadImbalanceThreshold)] = nameof(KahunaCommandLineOptions.RaftLoadImbalanceThreshold),
        [nameof(RaftConfiguration.MinLeaderStabilityMs)] = nameof(KahunaCommandLineOptions.RaftMinLeaderStabilityMs),
        [nameof(RaftConfiguration.MoveCooldown)] = nameof(KahunaCommandLineOptions.RaftMoveCooldown),
        [nameof(RaftConfiguration.MaxMovesPerPass)] = nameof(KahunaCommandLineOptions.RaftMaxMovesPerPass),
        [nameof(RaftConfiguration.MaxConcurrentTransfers)] = nameof(KahunaCommandLineOptions.RaftMaxConcurrentTransfers),
        [nameof(RaftConfiguration.LeaderBalancerOpsWeight)] = nameof(KahunaCommandLineOptions.RaftLeaderBalancerOpsWeight),
        [nameof(RaftConfiguration.LeaderBalancerQueueWeight)] = nameof(KahunaCommandLineOptions.RaftLeaderBalancerQueueWeight),
        [nameof(RaftConfiguration.SuggestionTimeout)] = nameof(KahunaCommandLineOptions.RaftSuggestionTimeout),
        [nameof(RaftConfiguration.EnableSlowNodeAvoidance)] = nameof(KahunaCommandLineOptions.RaftEnableSlowNodeAvoidance),
        [nameof(RaftConfiguration.SlowNodeMultiplier)] = nameof(KahunaCommandLineOptions.RaftSlowNodeMultiplier),
        [nameof(RaftConfiguration.SlowNodeFloorMs)] = nameof(KahunaCommandLineOptions.RaftSlowNodeFloorMs),
        [nameof(RaftConfiguration.SlowNodeMinSamples)] = nameof(KahunaCommandLineOptions.RaftSlowNodeMinSamples),
        [nameof(RaftConfiguration.SlowNodeObservationTtl)] = nameof(KahunaCommandLineOptions.RaftSlowNodeObservationTtl),
        [nameof(RaftConfiguration.SlowNodeEnterPasses)] = nameof(KahunaCommandLineOptions.RaftSlowNodeEnterPasses),
        [nameof(RaftConfiguration.SlowNodeExitPasses)] = nameof(KahunaCommandLineOptions.RaftSlowNodeExitPasses),
        [nameof(RaftConfiguration.GrpcEnableAppendLogsCoalescing)] = nameof(KahunaCommandLineOptions.RaftGrpcEnableAppendLogsCoalescing),
        [nameof(RaftConfiguration.GrpcAppendLogsMaxCoalesceBatch)] = nameof(KahunaCommandLineOptions.RaftGrpcAppendLogsMaxCoalesceBatch),
        [nameof(RaftConfiguration.EnableSharedExecutorPool)] = nameof(KahunaCommandLineOptions.RaftEnableSharedExecutorPool),
        [nameof(RaftConfiguration.PartitionExecutorPoolSize)] = nameof(KahunaCommandLineOptions.RaftExecutorPoolSize),
        [nameof(RaftConfiguration.WalGroupCommitLingerMs)] = nameof(KahunaCommandLineOptions.RaftWalGroupCommitLingerMs),
        [nameof(RaftConfiguration.WalGroupCommitReturnWindow)] = nameof(KahunaCommandLineOptions.RaftWalGroupCommitReturnWindowMicroseconds),
        [nameof(RaftConfiguration.IdleWorkerMaxSpinBeforePark)] = nameof(KahunaCommandLineOptions.RaftIdleWorkerMaxSpinBeforeParkMicroseconds),
        [nameof(RaftConfiguration.WalSingleFsyncCommit)] = nameof(KahunaCommandLineOptions.RaftWalSingleFsyncCommit),
        [nameof(RaftConfiguration.ReplicationFactor)] = nameof(KahunaCommandLineOptions.RaftReplicationFactor),
        [nameof(RaftConfiguration.EnablePlacementRebalancer)] = nameof(KahunaCommandLineOptions.RaftEnablePlacementRebalancer),
        [nameof(RaftConfiguration.PlacementPassInterval)] = nameof(KahunaCommandLineOptions.RaftPlacementPassInterval),
        [nameof(RaftConfiguration.MaxReplicaMovesPerPass)] = nameof(KahunaCommandLineOptions.RaftMaxReplicaMovesPerPass),
        [nameof(RaftConfiguration.MaxConcurrentReplicaTransfers)] = nameof(KahunaCommandLineOptions.RaftMaxConcurrentReplicaTransfers),
        [nameof(RaftConfiguration.MaxConcurrentReplicaRepairs)] = nameof(KahunaCommandLineOptions.RaftMaxConcurrentReplicaRepairs),
        [nameof(RaftConfiguration.DecommissionDrainTimeout)] = nameof(KahunaCommandLineOptions.RaftDecommissionDrainTimeout),
        [nameof(RaftConfiguration.JoinTimeout)] = nameof(KahunaCommandLineOptions.RaftJoinTimeout),
        [nameof(RaftConfiguration.JoinPromotionStallTimeout)] = nameof(KahunaCommandLineOptions.RaftJoinPromotionStallTimeout),
        [nameof(RaftConfiguration.ReplicaCountDeadband)] = nameof(KahunaCommandLineOptions.RaftReplicaCountDeadband),
        [nameof(RaftConfiguration.Zone)] = nameof(KahunaCommandLineOptions.RaftZone),
        [nameof(RaftConfiguration.EnableLoadReports)] = nameof(KahunaCommandLineOptions.RaftEnableLoadReports),
        [nameof(RaftConfiguration.MaxOutboundQueueBytesPerPeer)] = nameof(KahunaCommandLineOptions.RaftMaxOutboundQueueBytesPerPeer),
        [nameof(RaftConfiguration.MaxOutboundBatchBytes)] = nameof(KahunaCommandLineOptions.RaftMaxOutboundBatchBytes),
        [nameof(RaftConfiguration.TransportSendTimeout)] = nameof(KahunaCommandLineOptions.RaftTransportSendTimeout),
        [nameof(RaftConfiguration.MaxBackfillBytesPerRound)] = nameof(KahunaCommandLineOptions.RaftMaxBackfillBytesPerRound),
        [nameof(RaftConfiguration.SnapshotRescueMaxConsecutiveCycles)] = nameof(KahunaCommandLineOptions.RaftSnapshotRescueMaxConsecutiveCycles),
        [nameof(RaftConfiguration.SnapshotRescueProbeInterval)] = nameof(KahunaCommandLineOptions.RaftSnapshotRescueProbeInterval),
        [nameof(RaftConfiguration.SnapshotExportRetryCacheMaxBytes)] = nameof(KahunaCommandLineOptions.RaftSnapshotExportRetryCacheMaxBytes),
        [nameof(RaftConfiguration.CompactionLiveReplicaLagBudget)] = nameof(KahunaCommandLineOptions.RaftCompactionLiveReplicaLagBudget),
        [nameof(RaftConfiguration.CompactionSilentPeerRetentionWindow)] = nameof(KahunaCommandLineOptions.RaftCompactionSilentPeerRetentionWindow),
        [nameof(RaftConfiguration.CompactionDurabilityClampReportInterval)] = nameof(KahunaCommandLineOptions.RaftCompactionDurabilityClampReportInterval),
        [nameof(RaftConfiguration.FanOutBeforeLocalWrite)] = nameof(KahunaCommandLineOptions.RaftFanOutBeforeLocalWrite),
        [nameof(RaftConfiguration.CompactionLiveReplicaLagWindow)] = nameof(KahunaCommandLineOptions.RaftCompactionLiveReplicaLagWindow),
        [nameof(RaftConfiguration.CompactionLiveReplicaLagCap)] = nameof(KahunaCommandLineOptions.RaftCompactionLiveReplicaLagCap),
        [nameof(RaftConfiguration.FollowerApplyInOwnTurn)] = nameof(KahunaCommandLineOptions.RaftFollowerApplyInOwnTurn),
        [nameof(RaftConfiguration.FollowerApplyTurnTime)] = nameof(KahunaCommandLineOptions.RaftFollowerApplyTurnTime),
        [nameof(RaftConfiguration.FollowerApplyTurnBudget)] = nameof(KahunaCommandLineOptions.RaftFollowerApplyTurnBudget)
    };

    /// <summary>
    /// Writable RaftConfiguration members that are code-level hooks rather than operator-settable
    /// options: they carry live objects no CLI value can express and are wired by the host
    /// (KahunaManager assigns the application-durability provider after construction, before the
    /// node joins), or they exist only to let a Deterministic Simulation Testing harness drive
    /// time and scheduling explicitly and must never be touched in production. The intended fence
    /// deviations are a host-code statement about the topology (the standalone constructor marks the
    /// fences its witness quorum makes useless), so an operator flag cannot express them either.
    /// The placeholder voters are the same kind of statement: the standalone constructor declares
    /// its witnesses, and a cluster node has none. An operator who named a voter that holds data
    /// would let the removal of the last such voter commit.
    /// </summary>
    private static readonly HashSet<string> NonCliHookProperties =
    [
        nameof(RaftConfiguration.ApplicationDurabilityProvider),
        nameof(RaftConfiguration.IntendedFenceDeviations),
        nameof(RaftConfiguration.PlaceholderVoters),
        nameof(RaftConfiguration.TickSource),
        nameof(RaftConfiguration.EnableInternalTimers),
        nameof(RaftConfiguration.EnableInternalSchedulingThreads)
    ];

    /// <summary>
    /// Each operator-settable transport-security field and the flag that sets it. The round trip through
    /// <see cref="NodeTransportSecurityPolicy.Build"/> is asserted in <c>TestNodeTransportSecurityPolicy</c>.
    /// </summary>
    private static readonly Dictionary<string, string> TransportSecurityToCliOptionProperties = new()
    {
        [nameof(RaftTransportSecurityOptions.NodeAuthenticationMode)] = nameof(KahunaCommandLineOptions.NodeAuthMode),
        [nameof(RaftTransportSecurityOptions.SharedSecret)] = nameof(KahunaCommandLineOptions.NodeSharedSecret),
        [nameof(RaftTransportSecurityOptions.HeaderName)] = nameof(KahunaCommandLineOptions.NodeAuthHeader),
        [nameof(RaftTransportSecurityOptions.RequireTls)] = nameof(KahunaCommandLineOptions.NodeRequireTls),
        [nameof(RaftTransportSecurityOptions.AllowInsecureCertificateValidation)] = nameof(KahunaCommandLineOptions.RaftAllowInsecureCertificateValidation),
        [nameof(RaftTransportSecurityOptions.AllowedClockSkew)] = nameof(KahunaCommandLineOptions.NodeAuthClockSkew),
        [nameof(RaftTransportSecurityOptions.TrustedServerCertificateThumbprints)] = nameof(KahunaCommandLineOptions.TrustedServerCertThumbprints),
        [nameof(RaftTransportSecurityOptions.TrustedClientCertificateThumbprints)] = nameof(KahunaCommandLineOptions.TrustedClientCertThumbprints),
        [nameof(RaftTransportSecurityOptions.ClientCertificatePath)] = nameof(KahunaCommandLineOptions.ClientCertificate),
        [nameof(RaftTransportSecurityOptions.ClientCertificatePassword)] = nameof(KahunaCommandLineOptions.ClientCertificatePassword)
    };

    /// <summary>The pre-loaded certificate is for embedded hosts and tests; Kommander keeps it off the CLI.</summary>
    private static readonly HashSet<string> NonCliTransportSecurityProperties =
    [
        nameof(RaftTransportSecurityOptions.ClientCertificate)
    ];

    [Fact]
    public void TestServerCliExposesEveryTransportSecurityOption()
    {
        string[] writable = typeof(RaftTransportSecurityOptions)
            .GetProperties()
            .Where(property => property.SetMethod?.IsPublic == true && !NonCliTransportSecurityProperties.Contains(property.Name))
            .Select(property => property.Name)
            .ToArray();

        Assert.Empty(writable.Except(TransportSecurityToCliOptionProperties.Keys));
        Assert.Empty(TransportSecurityToCliOptionProperties.Keys.Except(writable));

        HashSet<string> cliProperties = typeof(KahunaCommandLineOptions)
            .GetProperties()
            .Select(property => property.Name)
            .ToHashSet(StringComparer.Ordinal);

        Assert.All(TransportSecurityToCliOptionProperties.Values, cliProperty =>
            Assert.Contains(cliProperty, cliProperties));
    }

    [Fact]
    public void TestServerCliExposesEveryKommanderRaftConfigurationOption()
    {
        string[] writableRaftProperties = typeof(RaftConfiguration)
            .GetProperties()
            .Where(property => property.SetMethod?.IsPublic == true && !NonCliHookProperties.Contains(property.Name))
            .Select(property => property.Name)
            .Order()
            .ToArray();

        Assert.Empty(writableRaftProperties.Except(RaftToCliOptionProperties.Keys));
        Assert.Empty(RaftToCliOptionProperties.Keys.Except(writableRaftProperties));

        HashSet<string> cliProperties = typeof(KahunaCommandLineOptions)
            .GetProperties()
            .Select(property => property.Name)
            .ToHashSet(StringComparer.Ordinal);

        Assert.All(RaftToCliOptionProperties.Values, cliProperty =>
            Assert.Contains(cliProperty, cliProperties));
    }

    /// <summary>
    /// The snapshot-receive bounds are reachable from the command line: a declared property satisfies the surface
    /// check above without proving the flag parses, so each one is driven through the parser with a non-default
    /// value, and the defaults are pinned to the ones Kommander documents.
    /// </summary>
    [Fact]
    public void TestSnapshotReceiveBoundOptionsParseFromTheCommandLine()
    {
        ParserResult<KahunaCommandLineOptions> defaults = Parser.Default.ParseArguments<KahunaCommandLineOptions>([]);

        Assert.Equal(ParserResultType.Parsed, defaults.Tag);
        Assert.Equal(30000, defaults.Value.RaftSnapshotReceiveSessionTtl);
        Assert.Equal(8, defaults.Value.RaftSnapshotMaxPendingSessions);
        Assert.Equal(512L * 1024 * 1024, defaults.Value.RaftSnapshotMaxPendingBytes);
        Assert.False(defaults.Value.RaftAllowLegacySnapshotSenders);

        ParserResult<KahunaCommandLineOptions> overridden = Parser.Default.ParseArguments<KahunaCommandLineOptions>([
            "--raft-snapshot-receive-session-ttl", "45000",
            "--raft-snapshot-max-pending-sessions", "3",
            "--raft-snapshot-max-pending-bytes", "67108864",
            "--raft-allow-legacy-snapshot-senders"
        ]);

        Assert.Equal(ParserResultType.Parsed, overridden.Tag);
        Assert.Equal(45000, overridden.Value.RaftSnapshotReceiveSessionTtl);
        Assert.Equal(3, overridden.Value.RaftSnapshotMaxPendingSessions);
        Assert.Equal(64L * 1024 * 1024, overridden.Value.RaftSnapshotMaxPendingBytes);
        Assert.True(overridden.Value.RaftAllowLegacySnapshotSenders);
    }

    /// <summary>
    /// The peer send limit parses from the command line in milliseconds, accepts 0 to turn the limit off, and has
    /// the default that Kommander has.
    /// </summary>
    [Theory]
    [InlineData(null, 15_000)]
    [InlineData("0", 0)]
    [InlineData("20000", 20_000)]
    public void TestTransportSendTimeoutOptionParsesFromTheCommandLine(string? value, int expectedMilliseconds)
    {
        string[] args = value is null ? [] : ["--raft-transport-send-timeout", value];

        ParserResult<KahunaCommandLineOptions> result = Parser.Default.ParseArguments<KahunaCommandLineOptions>(args);

        Assert.Equal(ParserResultType.Parsed, result.Tag);
        Assert.Equal(expectedMilliseconds, result.Value.RaftTransportSendTimeout);

        if (value is null)
            Assert.Equal(new RaftConfiguration().TransportSendTimeout, TimeSpan.FromMilliseconds(result.Value.RaftTransportSendTimeout));
    }

    /// <summary>
    /// The minimum age of a backfill streak without progress parses from the command line in milliseconds, accepts 0
    /// to turn the minimum off, and has the default that Kommander has.
    /// </summary>
    [Theory]
    [InlineData(null, 3_000)]
    [InlineData("0", 0)]
    [InlineData("10000", 10_000)]
    public void TestBackfillNoProgressMinAgeOptionParsesFromTheCommandLine(string? value, int expectedMilliseconds)
    {
        string[] args = value is null ? [] : ["--raft-backfill-no-progress-min-age", value];

        ParserResult<KahunaCommandLineOptions> result = Parser.Default.ParseArguments<KahunaCommandLineOptions>(args);

        Assert.Equal(ParserResultType.Parsed, result.Tag);
        Assert.Equal(expectedMilliseconds, result.Value.RaftBackfillNoProgressMinAge);

        if (value is null)
            Assert.Equal(new RaftConfiguration().BackfillNoProgressMinAge, TimeSpan.FromMilliseconds(result.Value.RaftBackfillNoProgressMinAge));
    }

    /// <summary>
    /// The clock offset limit and its warning threshold parse from the command line in milliseconds, accept 0 to turn
    /// them off, have the defaults that Kommander has, and reach the options of a standalone node.
    /// </summary>
    [Theory]
    [InlineData(null, 15_000, 500)]
    [InlineData("0", 0, 0)]
    [InlineData("20000", 20_000, 20_000)]
    public void TestClockOffsetOptionsParseFromTheCommandLine(string? value, int expectedLimit, int expectedThreshold)
    {
        string[] args = value is null ? [] : ["--raft-max-clock-offset", value, "--raft-clock-offset-warn-threshold", value];

        ParserResult<KahunaCommandLineOptions> result = Parser.Default.ParseArguments<KahunaCommandLineOptions>(args);

        Assert.Equal(ParserResultType.Parsed, result.Tag);
        Assert.Equal(expectedLimit, result.Value.RaftMaxClockOffset);
        Assert.Equal(expectedThreshold, result.Value.RaftClockOffsetWarnThreshold);

        EmbeddedKahunaOptions standalone = EmbeddedOptionsFactory.CreateEmbeddedOptions(result.Value);
        Assert.Equal(TimeSpan.FromMilliseconds(expectedLimit), standalone.RaftMaxClockOffset);
        Assert.Equal(TimeSpan.FromMilliseconds(expectedThreshold), standalone.RaftClockOffsetWarnThreshold);

        if (value is null)
        {
            Assert.Equal(new RaftConfiguration().MaxClockOffset, TimeSpan.FromMilliseconds(result.Value.RaftMaxClockOffset));
            Assert.Equal(new RaftConfiguration().ClockOffsetWarnThreshold, TimeSpan.FromMilliseconds(result.Value.RaftClockOffsetWarnThreshold));
        }
    }

    /// <summary>
    /// The lost-acknowledged-entries policy parses from the command line, case-insensitively, defaults to the
    /// safe quarantine, reaches both the clustered Raft configuration and the embedded options, and refuses a
    /// value that names no policy with the accepted names.
    /// </summary>
    [Fact]
    public void TestLostAcknowledgedEntriesPolicyOptionParsesFromTheCommandLine()
    {
        ParserResult<KahunaCommandLineOptions> defaults = Parser.Default.ParseArguments<KahunaCommandLineOptions>([]);

        Assert.Equal(ParserResultType.Parsed, defaults.Tag);
        Assert.Equal("Quarantine", defaults.Value.RaftLostAcknowledgedEntriesPolicy);
        Assert.Equal(LostAcknowledgedEntriesPolicy.Quarantine, EmbeddedOptionsFactory.ParseLostAcknowledgedEntriesPolicy(defaults.Value.RaftLostAcknowledgedEntriesPolicy));
        Assert.Equal(LostAcknowledgedEntriesPolicy.Quarantine, EmbeddedOptionsFactory.CreateEmbeddedOptions(defaults.Value).RaftLostAcknowledgedEntriesPolicy);

        ParserResult<KahunaCommandLineOptions> overridden = Parser.Default.ParseArguments<KahunaCommandLineOptions>([
            "--raft-lost-acknowledged-entries-policy", "acceptandlog"
        ]);

        Assert.Equal(ParserResultType.Parsed, overridden.Tag);
        Assert.Equal(LostAcknowledgedEntriesPolicy.AcceptAndLog, EmbeddedOptionsFactory.ParseLostAcknowledgedEntriesPolicy(overridden.Value.RaftLostAcknowledgedEntriesPolicy));
        Assert.Equal(LostAcknowledgedEntriesPolicy.AcceptAndLog, EmbeddedOptionsFactory.CreateEmbeddedOptions(overridden.Value).RaftLostAcknowledgedEntriesPolicy);

        KahunaServerException refused = Assert.Throws<KahunaServerException>(() => EmbeddedOptionsFactory.ParseLostAcknowledgedEntriesPolicy("ignore"));
        Assert.Contains("Quarantine", refused.Message, StringComparison.Ordinal);
        Assert.Contains("AcceptAndLog", refused.Message, StringComparison.Ordinal);
    }
}
