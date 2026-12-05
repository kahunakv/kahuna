using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Data;

namespace Kahuna.Server.Tests;

/// <summary>
/// The side rule of the apply fingerprint comparison for committed heads that differ only in digest. A replica one
/// commit behind on one key holds the same head count as its peers at the same applied log id, so the pair rule of
/// the counts names no side. The comparison names the replica whose heads differ from the heads that a majority of
/// the replica set holds, and names nothing when no group of replicas is that large.
/// </summary>
public sealed class TestApplyFingerprintMajority
{
    private const string Leader = "leader:1";

    private const string PeerA = "peer-a:1";

    private const string PeerB = "peer-b:1";

    private const string PeerC = "peer-c:1";

    private const string PeerD = "peer-d:1";

    private const long AppliedLogId = 4_909;

    private static KeyValueApplyFingerprint Heads(long count, ulong digest, long revisionTotal, bool hasDigests = true) =>
        new(AppliedLogId, count, LiveIntents: 0, HeadDigest: digest, HeadRevisionTotal: revisionTotal, IntentDigest: 0, HasDigests: hasDigests);

    private static readonly KeyValueApplyFingerprint Complete = Heads(12_000, 0xA1, 40_000);

    private static readonly KeyValueApplyFingerprint OneKeyBehind = Heads(12_000, 0xB2, 39_999);

    private static readonly KeyValueApplyFingerprint OtherKeyBehind = Heads(12_000, 0xC3, 39_999);

    /// <summary>Builds the comparison as the probe does: every compared peer at the leader's applied log id, and the
    /// divergent ones among them.</summary>
    private static ApplyFingerprintComparison Compare(KeyValueApplyFingerprint leader, int peersAsked, params (string Peer, KeyValueApplyFingerprint Fingerprint)[] compared)
    {
        List<ApplyDivergentPeer> divergent = [];
        foreach ((string peer, KeyValueApplyFingerprint fingerprint) in compared)
        {
            ApplyDivergentPeer candidate = new(peer, fingerprint, leader);
            if (candidate.HeadsDiffer || candidate.IntentsDiffer || candidate.HeadRevisionsDiffer || candidate.IntentRevisionsDiffer)
                divergent.Add(candidate);
        }

        return new ApplyFingerprintComparison(1, Leader, leader, divergent, compared, peersAsked, compared.Length);
    }

    [Fact]
    public void LeaderOneCommitBehindOnAKey_WhileBothPeersAgree_IsIndicted_AndAPeerOfTheMajoritySucceedsIt()
    {
        ApplyFingerprintComparison comparison = Compare(OneKeyBehind, 2, (PeerA, Complete), (PeerB, Complete));

        Assert.True(comparison.IsConclusive);
        Assert.Equal(2, comparison.Divergent.Count);
        Assert.All(comparison.Divergent, d => Assert.Equal(ApplyDivergenceSide.Undetermined, d.Side));

        Assert.True(comparison.Indicts(Leader));
        Assert.False(comparison.Indicts(PeerA));
        Assert.False(comparison.Indicts(PeerB));
        Assert.Equal(new[] { Leader }, comparison.HeadMinority);
        Assert.Equal(new[] { PeerA, PeerB }, comparison.HeadMajority.Order(StringComparer.Ordinal));
        Assert.Contains(comparison.SuccessorForLeader(), new[] { PeerA, PeerB });

        Assert.All(comparison.Divergent, d => Assert.StartsWith($"leader {Leader} is the incomplete one", comparison.DescribeSide(d)));
    }

    [Fact]
    public void PeerOneCommitBehindOnAKey_WhileTheLeaderAndTheOtherPeerAgree_IsIndicted_AndTheLeaderIsNot()
    {
        ApplyFingerprintComparison comparison = Compare(Complete, 2, (PeerA, OneKeyBehind), (PeerB, Complete));

        ApplyDivergentPeer divergent = Assert.Single(comparison.Divergent);
        Assert.Equal(PeerA, divergent.Peer);

        Assert.True(comparison.Indicts(PeerA));
        Assert.False(comparison.Indicts(Leader));
        Assert.False(comparison.Indicts(PeerB));
        Assert.Null(comparison.SuccessorForLeader());
        Assert.StartsWith($"replica {PeerA} is the incomplete one", comparison.DescribeSide(divergent));
    }

    [Fact]
    public void ThreeDifferentHeadSets_NameNoReplica()
    {
        ApplyFingerprintComparison comparison = Compare(Complete, 2, (PeerA, OneKeyBehind), (PeerB, OtherKeyBehind));

        Assert.Equal(2, comparison.Divergent.Count);
        Assert.Empty(comparison.HeadMajority);
        Assert.Empty(comparison.HeadMinority);
        Assert.False(comparison.Indicts(Leader));
        Assert.False(comparison.Indicts(PeerA));
        Assert.False(comparison.Indicts(PeerB));
        Assert.Null(comparison.SuccessorForLeader());
    }

    [Fact]
    public void TwoReplicas_WithDifferentHeads_NameNoReplica()
    {
        ApplyFingerprintComparison comparison = Compare(OneKeyBehind, 1, (PeerA, Complete));

        Assert.True(comparison.IsConclusive);
        Assert.Single(comparison.Divergent);
        Assert.Empty(comparison.HeadMinority);
        Assert.False(comparison.Indicts(Leader));
        Assert.False(comparison.Indicts(PeerA));
    }

    [Fact]
    public void ThreeReplicas_WithOnePeerNotCompared_NameNoReplica()
    {
        ApplyFingerprintComparison comparison = Compare(OneKeyBehind, 2, (PeerA, Complete));

        Assert.False(comparison.IsConclusive);
        Assert.True(comparison.HasDivergence);
        Assert.Empty(comparison.HeadMinority);
        Assert.False(comparison.Indicts(Leader));
        Assert.False(comparison.Indicts(PeerA));
    }

    [Fact]
    public void AReplicaWithoutDigests_IsNeitherInTheMajorityNorIndicted()
    {
        // An older build sends counts only: equal counts are all the comparison knows about it.
        ApplyFingerprintComparison olderLeader = Compare(Heads(12_000, 0, 0, hasDigests: false), 2, (PeerA, Complete), (PeerB, Complete));

        Assert.Equal(new[] { PeerA, PeerB }, olderLeader.HeadMajority.Order(StringComparer.Ordinal));
        Assert.Empty(olderLeader.HeadMinority);
        Assert.False(olderLeader.Indicts(Leader));

        // Two replicas of three that agree, with the third one of an older build: no replica differs in digest.
        ApplyFingerprintComparison olderPeer = Compare(Complete, 2, (PeerA, Complete), (PeerB, Heads(12_000, 0, 0, hasDigests: false)));

        Assert.Empty(olderPeer.HeadMinority);
        Assert.False(olderPeer.Indicts(PeerB));
    }

    [Fact]
    public void LeaderWithFewerHeads_IsIndictedByTheCounts_AndTheFullerPeerSucceedsIt()
    {
        KeyValueApplyFingerprint fuller = Heads(12_001, 0xD4, 40_001);
        ApplyFingerprintComparison comparison = Compare(Complete, 2, (PeerA, fuller), (PeerB, fuller));

        Assert.All(comparison.Divergent, d => Assert.Equal(ApplyDivergenceSide.LeaderBehind, d.Side));
        Assert.Empty(comparison.HeadMinority);
        Assert.True(comparison.Indicts(Leader));
        Assert.Contains(comparison.SuccessorForLeader(), new[] { PeerA, PeerB });
    }

    [Fact]
    public void ACountRuleThatContradictsTheMajority_NamesNoReplica()
    {
        // Peer A holds one head more than a leader that peer B agrees with. The pair rule of the counts points at
        // the leader, but two of the three replicas hold the same heads, so neither the leader nor peer A is named.
        ApplyFingerprintComparison comparison = Compare(Complete, 2, (PeerA, Heads(12_001, 0xD4, 40_001)), (PeerB, Complete));

        ApplyDivergentPeer divergent = Assert.Single(comparison.Divergent);
        Assert.Equal(ApplyDivergenceSide.LeaderBehind, divergent.Side);

        Assert.False(comparison.Indicts(Leader));
        Assert.False(comparison.Indicts(PeerA));
        Assert.Null(comparison.SuccessorForLeader());
        Assert.Contains("so no side is named", comparison.DescribeSide(divergent));
    }

    [Fact]
    public void FiveReplicas_NameEveryReplicaOutsideAMajorityOfThree_AndNothingWithoutOne()
    {
        ApplyFingerprintComparison threeAgree = Compare(
            Complete, 4, (PeerA, Complete), (PeerB, Complete), (PeerC, OneKeyBehind), (PeerD, OtherKeyBehind));

        Assert.Equal(new[] { PeerC, PeerD }, threeAgree.HeadMinority.Order(StringComparer.Ordinal));
        Assert.True(threeAgree.Indicts(PeerC));
        Assert.True(threeAgree.Indicts(PeerD));
        Assert.False(threeAgree.Indicts(Leader));

        ApplyFingerprintComparison twoTwoOne = Compare(
            Complete, 4, (PeerA, Complete), (PeerB, OneKeyBehind), (PeerC, OneKeyBehind), (PeerD, OtherKeyBehind));

        Assert.Empty(twoTwoOne.HeadMinority);
        Assert.False(twoTwoOne.Indicts(Leader));
        Assert.False(twoTwoOne.Indicts(PeerB));
        Assert.False(twoTwoOne.Indicts(PeerD));
    }

    [Fact]
    public void IndeterminateComparison_NamesNoReplica()
    {
        ApplyFingerprintComparison comparison = ApplyFingerprintComparison.Indeterminate(1, Leader);

        Assert.False(comparison.IsDeterminate);
        Assert.Empty(comparison.HeadMajority);
        Assert.False(comparison.Indicts(Leader));
        Assert.Null(comparison.SuccessorForLeader());
    }
}
