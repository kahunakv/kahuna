/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text;
using Grpc.Core;
using Kahuna.Client;
using Kahuna.Client.Communication;
using Kahuna.Client.Communication.Native;
using Kahuna.Server.Configuration;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;
using Kahuna.Shared.Sequences;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The same operations, refusals included, give the same results through the gRPC transport and through the native
/// transport, with set and get as binary frames and as protobuf envelopes. Each transport runs one scenario on its
/// own keys against one node behind a real Kestrel host; the transcripts of the results must be equal.
///
/// <para>The native transports use a gRPC URL that nothing listens on, so an operation that fell back to gRPC would
/// fail and show in the transcript.</para>
/// </summary>
public sealed class TestNativeParity
{
    private const string NoGrpcUrl = "http://127.0.0.1:1";

    /// <summary>The input limits of the test node, which runs with the default configuration.</summary>
    private static readonly KahunaConfiguration Limits = new();

    [Fact]
    public async Task EveryOperationGivesTheSameResultThroughGrpcAndThroughTheNativeTransport()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using KahunaTestHost host = await KahunaTestHost.StartAsync(NullLoggerFactory.Instance, ct, nativeListener: true);

        KahunaOptions options = new();

        GrpcCommunication grpc = new(options, null);
        using NativeCommunication binary = new(options, null, _ => host.NativeEndpoint);
        using NativeCommunication envelopes = new(options, null, _ => host.NativeEndpoint) { BinarySetAndGet = false };

        List<string> overGrpc = await RunScenarioAsync(grpc, host.GrpcUrl, "grpc", ct);
        List<string> overBinary = await RunScenarioAsync(binary, NoGrpcUrl, "binary", ct);
        List<string> overEnvelopes = await RunScenarioAsync(envelopes, NoGrpcUrl, "envelope", ct);

        foreach (string line in overGrpc)
            TestContext.Current.TestOutputHelper?.WriteLine(line);

        Assert.DoesNotContain(overGrpc, line => line.Contains("throws", StringComparison.Ordinal) && line.Contains("RpcException", StringComparison.Ordinal));

        Assert.Equal(overGrpc, overBinary);
        Assert.Equal(overGrpc, overEnvelopes);

        Assert.True(host.NativeConnections >= 2, $"native connections {host.NativeConnections}");
    }

    [Fact]
    public async Task TheClientFindsTheNativeEndpointInTheMembershipOfTheNode()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using KahunaTestHost host = await KahunaTestHost.StartAsync(NullLoggerFactory.Instance, ct, nativeListener: true);

        KahunaClient client = new(host.GrpcUrl, communication: null, options: new KahunaOptions { Transport = KahunaTransport.Native });

        string key = "discovered/" + Guid.NewGuid().ToString("N");

        KahunaKeyValue set = await client.SetKeyValue(key, "value"u8.ToArray(), cancellationToken: ct);
        Assert.True(set.Success);

        KahunaKeyValue got = await client.GetKeyValue(key, cancellationToken: ct);
        Assert.Equal("value"u8.ToArray(), got.Value);

        Assert.Equal(1, host.NativeConnections);

        // The client created the transport, so its disposal closes the native connection.
        client.Dispose();

        long deadline = Environment.TickCount64 + 10_000;

        while (host.NativeConnections != 0)
        {
            Assert.True(Environment.TickCount64 < deadline, "The native connection stayed open after the client was disposed");
            await Task.Delay(20, ct);
        }
    }

    [Fact]
    public async Task ADeleteWithACancelledTokenIsNotSentOnAWarmConnection()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using KahunaTestHost host = await KahunaTestHost.StartAsync(NullLoggerFactory.Instance, ct, nativeListener: true);

        using NativeCommunication native = new(new KahunaOptions(), null, _ => host.NativeEndpoint) { RequireNativeEndpoint = true };

        string sequence = "cancelled-delete/" + Guid.NewGuid().ToString("N");

        (SequenceResponseType created, _, _) = await native.CreateSequence(NoGrpcUrl, sequence, 1, 1, null, null, SequenceDurability.Persistent, ct);
        Assert.Equal(SequenceResponseType.Success, created);

        using CancellationTokenSource cancelled = new();
        await cancelled.CancelAsync();

        await Assert.ThrowsAnyAsync<Exception>(() => native.DeleteSequence(NoGrpcUrl, sequence, SequenceDurability.Persistent, cancelled.Token));

        // A frame in the send buffer would reach the node within this time.
        await Task.Delay(300, ct);

        (SequenceResponseType found, ReadOnlySequenceEntry? entry, _) = await native.GetSequence(NoGrpcUrl, sequence, SequenceDurability.Persistent, ct);

        Assert.Equal(SequenceResponseType.Success, found);
        Assert.NotNull(entry);
    }

    [Fact]
    public async Task ANodeWithoutANativeListenerIsServedOverGrpc()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using KahunaTestHost host = await KahunaTestHost.StartAsync(NullLoggerFactory.Instance, ct);

        Assert.Equal("", host.NativeEndpoint);

        using NativeCommunication native = new(new KahunaOptions(), null);

        string key = "no-native/" + Guid.NewGuid().ToString("N");

        KahunaWriteResult set = await native.TrySetKeyValue(host.GrpcUrl, HLCTimestamp.Zero, key, "value"u8.ToArray(), 0, KeyValueFlags.Set, KeyValueDurability.Ephemeral, ct);
        Assert.True(set.Success);

        (bool found, byte[]? value, _, _, _) = await native.TryGetKeyValue(host.GrpcUrl, HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, ct);
        Assert.True(found);
        Assert.Equal("value"u8.ToArray(), value);

        NativeNodeReport report = Assert.Single(native.GetNodeReports());
        Assert.Null(report.NativeEndpoint);
        Assert.Equal(0, report.NativeRequests);
        Assert.Equal(2, report.GrpcFallbackRequests);

        // A transport that must measure the native protocol refuses the node instead.
        using NativeCommunication strict = new(new KahunaOptions(), null) { RequireNativeEndpoint = true };

        RpcException refused = await Assert.ThrowsAsync<RpcException>(() =>
            strict.TryGetKeyValue(host.GrpcUrl, HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, ct));

        Assert.Equal(StatusCode.Unavailable, refused.StatusCode);
    }

    private static async Task<List<string>> RunScenarioAsync(GrpcCommunication transport, string url, string prefix, CancellationToken ct)
    {
        List<string> transcript = [];

        async Task Step(string name, Func<Task<string>> step)
        {
            try
            {
                transcript.Add(name + ": " + await step());
            }
            catch (Exception ex)
            {
                transcript.Add(name + ": throws " + ex.GetType().Name + " " + ex.Message);
            }
        }

        static string Bytes(byte[]? value) => value is null ? "null" : Encoding.UTF8.GetString(value);

        static string Write(KahunaWriteResult result) => $"{result.Success} rev {result.Revision} anchor {result.RecordAnchorKey ?? "-"}";

        foreach (KeyValueDurability durability in new[] { KeyValueDurability.Ephemeral, KeyValueDurability.Persistent })
        {
            string key = $"parity/{prefix}/{durability}/key";
            string other = $"parity/{prefix}/{durability}/other";
            string missing = $"parity/{prefix}/{durability}/missing";

            await Step($"{durability} set", async () => Write(await transport.TrySetKeyValue(url, HLCTimestamp.Zero, key, "v1"u8.ToArray(), 0, KeyValueFlags.Set, durability, ct)));
            await Step($"{durability} set again", async () => Write(await transport.TrySetKeyValue(url, HLCTimestamp.Zero, key, "v2"u8.ToArray(), 0, KeyValueFlags.Set, durability, ct)));
            await Step($"{durability} set if not exists", async () => Write(await transport.TrySetKeyValue(url, HLCTimestamp.Zero, key, "v-nx"u8.ToArray(), 0, KeyValueFlags.SetIfNotExists, durability, ct)));
            await Step($"{durability} set if exists on a missing key", async () => Write(await transport.TrySetKeyValue(url, HLCTimestamp.Zero, missing, "v-x"u8.ToArray(), 0, KeyValueFlags.SetIfExists, durability, ct)));
            await Step($"{durability} set with expiry", async () => Write(await transport.TrySetKeyValue(url, HLCTimestamp.Zero, other, "o1"u8.ToArray(), 60_000, KeyValueFlags.Set, durability, ct)));
            await Step($"{durability} set with no value", async () => Write(await transport.TrySetKeyValue(url, HLCTimestamp.Zero, $"parity/{prefix}/{durability}/null", null, 0, KeyValueFlags.Set, durability, ct)));
            await Step($"{durability} compare stale revision", async () => Write(await transport.TryCompareRevisionAndSetKeyValue(url, HLCTimestamp.Zero, key, "v3"u8.ToArray(), 0, 0, durability, ct)));
            await Step($"{durability} compare revision", async () => Write(await transport.TryCompareRevisionAndSetKeyValue(url, HLCTimestamp.Zero, key, "v3"u8.ToArray(), 1, 0, durability, ct)));
            await Step($"{durability} compare wrong value", async () => Write(await transport.TryCompareValueAndSetKeyValue(url, HLCTimestamp.Zero, key, "v4"u8.ToArray(), "v1"u8.ToArray(), 0, durability, ct)));
            await Step($"{durability} compare value", async () => Write(await transport.TryCompareValueAndSetKeyValue(url, HLCTimestamp.Zero, key, "v4"u8.ToArray(), "v3"u8.ToArray(), 0, durability, ct)));

            await Step($"{durability} get", async () =>
            {
                (bool found, byte[]? value, long revision, HLCTimestamp lastModified, _) = await transport.TryGetKeyValue(url, HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, durability, ct);
                return $"{found} {Bytes(value)} rev {revision} stamped {lastModified != HLCTimestamp.Zero}";
            });

            await Step($"{durability} get revision 0", async () =>
            {
                (bool found, byte[]? value, long revision, _, _) = await transport.TryGetKeyValue(url, HLCTimestamp.Zero, key, 0, HLCTimestamp.Zero, durability, ct);
                return $"{found} {Bytes(value)} rev {revision}";
            });

            await Step($"{durability} get missing", async () =>
            {
                (bool found, byte[]? value, long revision, _, _) = await transport.TryGetKeyValue(url, HLCTimestamp.Zero, missing, -1, HLCTimestamp.Zero, durability, ct);
                return $"{found} {Bytes(value)} rev {revision}";
            });

            await Step($"{durability} get no value", async () =>
            {
                (bool found, byte[]? value, long revision, _, _) = await transport.TryGetKeyValue(url, HLCTimestamp.Zero, $"parity/{prefix}/{durability}/null", -1, HLCTimestamp.Zero, durability, ct);
                return $"{found} {Bytes(value)} rev {revision}";
            });

            await Step($"{durability} exists", async () =>
            {
                (bool exists, long revision, _) = await transport.TryExistsKeyValue(url, HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, durability, ct);
                return $"{exists} rev {revision}";
            });

            await Step($"{durability} get many", async () =>
            {
                (List<KahunaGetManyKeyValuesResponseItem> items, _) = await transport.TryGetManyKeyValues(url, HLCTimestamp.Zero,
                [
                    new() { Key = key, Durability = durability },
                    new() { Key = other, Durability = durability },
                    new() { Key = missing, Durability = durability }
                ], ct);

                static string Name(string? key) => key is null ? "null" : key[(key.LastIndexOf('/') + 1)..];

                return string.Join(", ", items.OrderBy(i => i.Key, StringComparer.Ordinal).Select(i => $"{Name(i.Key)} {i.Type} {Bytes(i.Value)}"));
            });

            await Step($"{durability} extend", async () => Write(await transport.TryExtendKeyValue(url, HLCTimestamp.Zero, key, 60_000, durability, ct)));
            await Step($"{durability} extend missing", async () => Write(await transport.TryExtendKeyValue(url, HLCTimestamp.Zero, missing, 60_000, durability, ct)));
            await Step($"{durability} delete", async () => Write(await transport.TryDeleteKeyValue(url, HLCTimestamp.Zero, key, durability, ct)));
            await Step($"{durability} delete missing", async () => Write(await transport.TryDeleteKeyValue(url, HLCTimestamp.Zero, missing, durability, ct)));

            await Step($"{durability} get deleted", async () =>
            {
                (bool found, byte[]? value, long revision, _, _) = await transport.TryGetKeyValue(url, HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, durability, ct);
                return $"{found} {Bytes(value)} rev {revision}";
            });

            await Step($"{durability} set empty key", async () => Write(await transport.TrySetKeyValue(url, HLCTimestamp.Zero, "", "v"u8.ToArray(), 0, KeyValueFlags.Set, durability, ct)));
            await Step($"{durability} get empty key", async () =>
            {
                (bool found, byte[]? value, long revision, _, _) = await transport.TryGetKeyValue(url, HLCTimestamp.Zero, "", -1, HLCTimestamp.Zero, durability, ct);
                return $"{found} {Bytes(value)} rev {revision}";
            });

            // One byte above the default input limits of the node. The key still fits the binary layout, so the
            // binary transport sends it and the node refuses it.
            string oversizedKey = new('k', Limits.MaxKeyBytes + 1);
            byte[] oversizedValue = new byte[Limits.MaxValueBytes + 1];

            await Step($"{durability} set oversized key", async () => Write(await transport.TrySetKeyValue(url, HLCTimestamp.Zero, oversizedKey, "v"u8.ToArray(), 0, KeyValueFlags.Set, durability, ct)));
            await Step($"{durability} get oversized key", async () =>
            {
                (bool found, byte[]? value, long revision, _, _) = await transport.TryGetKeyValue(url, HLCTimestamp.Zero, oversizedKey, -1, HLCTimestamp.Zero, durability, ct);
                return $"{found} {Bytes(value)} rev {revision}";
            });
            await Step($"{durability} set oversized value", async () => Write(await transport.TrySetKeyValue(url, HLCTimestamp.Zero, $"parity/{prefix}/{durability}/big", oversizedValue, 0, KeyValueFlags.Set, durability, ct)));
        }

        foreach (LockDurability durability in new[] { LockDurability.Ephemeral, LockDurability.Persistent })
        {
            string resource = $"parity/{prefix}/lock/{durability}";
            byte[] owner = "owner-a"u8.ToArray();
            byte[] intruder = "owner-b"u8.ToArray();

            await Step($"lock {durability} acquire", async () =>
            {
                (KahunaLockAcquireResult result, long fencingToken, string? holder) = await transport.TryAcquireLock(url, resource, owner, 30_000, durability, ct);
                return $"{result} fence {fencingToken} holder {holder ?? "-"}";
            });

            await Step($"lock {durability} acquire by another owner", async () =>
            {
                (KahunaLockAcquireResult result, long fencingToken, _) = await transport.TryAcquireLock(url, resource, intruder, 30_000, durability, ct);
                return $"{result} fence {fencingToken}";
            });

            await Step($"lock {durability} extend", async () =>
            {
                (bool extended, long fencingToken) = await transport.TryExtendLock(url, resource, owner, 30_000, durability, ct);
                return $"{extended} fence {fencingToken}";
            });

            await Step($"lock {durability} extend by another owner", async () =>
            {
                (bool extended, long fencingToken) = await transport.TryExtendLock(url, resource, intruder, 30_000, durability, ct);
                return $"{extended} fence {fencingToken}";
            });

            await Step($"lock {durability} get", async () =>
            {
                KahunaLockInfo? info = await transport.GetLock(url, resource, durability, ct);
                return info is null ? "null" : $"{Bytes(info.Owner)} fence {info.FencingToken} expires {info.Expires != HLCTimestamp.Zero}";
            });

            await Step($"lock {durability} unlock by another owner", async () => (await transport.TryUnlock(url, resource, intruder, durability, ct)).ToString());
            await Step($"lock {durability} unlock", async () => (await transport.TryUnlock(url, resource, owner, durability, ct)).ToString());

            await Step($"lock {durability} get released", async () =>
            {
                KahunaLockInfo? info = await transport.GetLock(url, resource, durability, ct);
                return info is null ? "null" : $"{Bytes(info.Owner)} fence {info.FencingToken}";
            });

            await Step($"lock {durability} acquire again", async () =>
            {
                (KahunaLockAcquireResult result, long fencingToken, _) = await transport.TryAcquireLock(url, resource, intruder, 30_000, durability, ct);
                return $"{result} fence {fencingToken}";
            });
        }

        string sequence = $"parity/{prefix}/sequence";

        await Step("sequence create", async () =>
        {
            (SequenceResponseType type, long value, _) = await transport.CreateSequence(url, sequence, 10, 5, 1_000, null, SequenceDurability.Persistent, ct);
            return $"{type} {value}";
        });

        await Step("sequence create again", async () =>
        {
            (SequenceResponseType type, long value, _) = await transport.CreateSequence(url, sequence, 10, 5, 1_000, null, SequenceDurability.Persistent, ct);
            return $"{type} {value}";
        });

        await Step("sequence next", async () =>
        {
            (SequenceResponseType type, SequenceAllocation allocation, _) = await transport.NextSequenceValue(url, sequence, null, SequenceDurability.Persistent, ct);
            return $"{type} {allocation.Start}..{allocation.End} count {allocation.Count}";
        });

        await Step("sequence next with an idempotency key", async () =>
        {
            (SequenceResponseType type, SequenceAllocation allocation, _) = await transport.NextSequenceValue(url, sequence, "once", SequenceDurability.Persistent, ct);
            return $"{type} {allocation.Start}..{allocation.End} count {allocation.Count}";
        });

        await Step("sequence next with the same idempotency key", async () =>
        {
            (SequenceResponseType type, SequenceAllocation allocation, _) = await transport.NextSequenceValue(url, sequence, "once", SequenceDurability.Persistent, ct);
            return $"{type} {allocation.Start}..{allocation.End} count {allocation.Count}";
        });

        await Step("sequence reserve", async () =>
        {
            (SequenceResponseType type, SequenceAllocation allocation, _) = await transport.ReserveSequenceRange(url, sequence, 3, null, SequenceDurability.Persistent, ct);
            return $"{type} {allocation.Start}..{allocation.End} count {allocation.Count}";
        });

        await Step("sequence get", async () =>
        {
            (SequenceResponseType type, ReadOnlySequenceEntry? entry, _) = await transport.GetSequence(url, sequence, SequenceDurability.Persistent, ct);
            return entry is null ? $"{type} null" : $"{type} current {entry.CurrentValue} initial {entry.InitialValue} increment {entry.Increment} max {entry.MaxValue}";
        });

        await Step("sequence get missing", async () =>
        {
            (SequenceResponseType type, ReadOnlySequenceEntry? entry, _) = await transport.GetSequence(url, sequence + "/missing", SequenceDurability.Persistent, ct);
            return $"{type} {(entry is null ? "null" : "entry")}";
        });

        await Step("sequence next missing", async () =>
        {
            (SequenceResponseType type, SequenceAllocation allocation, _) = await transport.NextSequenceValue(url, sequence + "/missing", null, SequenceDurability.Persistent, ct);
            return $"{type} count {allocation.Count}";
        });

        await Step("sequence delete", async () =>
        {
            (SequenceResponseType type, _) = await transport.DeleteSequence(url, sequence, SequenceDurability.Persistent, ct);
            return type.ToString();
        });

        await Step("sequence delete missing", async () =>
        {
            (SequenceResponseType type, _) = await transport.DeleteSequence(url, sequence, SequenceDurability.Persistent, ct);
            return type.ToString();
        });

        // The prefix differs per transport and shows in a few answers; take it out so only the results are compared.
        for (int i = 0; i < transcript.Count; i++)
            transcript[i] = transcript[i].Replace($"parity/{prefix}/", "parity/", StringComparison.Ordinal);

        return transcript;
    }
}
