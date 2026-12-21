
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CommandLine;

namespace Kahuna.Benchmark;

internal sealed class BenchmarkOptions
{
    [Option('c', "connection-source", Required = true,
        HelpText = "Comma-separated cluster endpoints, e.g. https://h1:8082,https://h2:8084")]
    public string ConnectionSource { get; set; } = "";

    [Option("workload", Default = "mixed",
        HelpText = "set | get | mixed | delete | set-many | delete-many | txn | txn-get | bank | lock | sequence | script | rate-limit")]
    public string Workload { get; set; } = "mixed";

    [Option("duration", Default = 30,
        HelpText = "Measurement window in seconds (excludes warmup)")]
    public int Duration { get; set; } = 30;

    [Option("warmup", Default = 5,
        HelpText = "Warmup seconds before measurement; samples discarded")]
    public int Warmup { get; set; } = 5;

    [Option("concurrency", Default = 64,
        HelpText = "Number of concurrent in-flight workers (closed-loop degree of parallelism)")]
    public int Concurrency { get; set; } = 64;

    [Option("rate", Default = 0,
        HelpText = "Target aggregate req/sec (0 = unbounded closed-loop; >0 = open-loop)")]
    public int Rate { get; set; } = 0;

    [Option("key-space", Default = 10000,
        HelpText = "Number of distinct keys cycled through (controls hit/contention rate)")]
    public int KeySpace { get; set; } = 10000;

    [Option("key-prefix", Default = "bench:",
        HelpText = "Prefix for generated keys. End it with '/' (e.g. 'bench/') to put every key in ONE hash key-space so a set-many/delete-many batch lands on a single partition (one ReplicateLogs); the default 'bench:' spreads keys across partitions.")]
    public string KeyPrefix { get; set; } = "bench:";

    [Option("value-size", Default = 128,
        HelpText = "Value payload size in bytes for write ops")]
    public int ValueSize { get; set; } = 128;

    [Option("read-pct", Default = 50,
        HelpText = "For mixed: percentage of reads (the rest are writes). For txn-get: percentage of sessions that read a key as it was left; the rest write the key just before the session opens, so the read lands on a fresh revision")]
    public int ReadPct { get; set; } = 50;

    [Option("batch-size", Default = 100,
        HelpText = "For set-many/delete-many: number of keys mutated per batched request")]
    public int BatchSize { get; set; } = 100;

    [Option("keys-per-txn", Default = 4,
        HelpText = "For txn: number of keys written per interactive transaction before commit. For txn-get: number of reads of the same key per session (1 = every read is the session's first)")]
    public int KeysPerTxn { get; set; } = 4;

    [Option("txn-locking", Default = "pessimistic",
        HelpText = "For txn: pessimistic | optimistic locking strategy")]
    public string TxnLocking { get; set; } = "pessimistic";

    [Option("rate-limit-mode", Default = "fixed",
        HelpText = "For rate-limit: fixed | sliding. 'fixed' gives each subject a counter per quantised window, so the budget resets on the boundary; 'sliding' keeps one counter per subject and pushes its expiry out on every admitted request, which is stricter for a caller that never goes quiet")]
    public string RateLimitMode { get; set; } = "fixed";

    [Option("rate-limit-budget", Default = 100,
        HelpText = "For rate-limit: requests one subject may make per window before the script refuses it. --key-space is the number of subjects, so a small key-space drives the refusal path")]
    public int RateLimitBudget { get; set; } = 100;

    [Option("rate-limit-window", Default = 1000,
        HelpText = "For rate-limit: window length in milliseconds")]
    public int RateLimitWindow { get; set; } = 1000;

    [Option("rate-limit-grace", Default = 100,
        HelpText = "For rate-limit: milliseconds added to a fixed-window counter's expiry so it cannot lapse just before its window ends. Ignored in sliding mode")]
    public int RateLimitGrace { get; set; } = 100;

    [Option("durability", Default = "persistent",
        HelpText = "persistent | ephemeral")]
    public string Durability { get; set; } = "persistent";

    [Option("script",
        HelpText = "Path to a .4gl transaction script used by --workload script")]
    public string? Script { get; set; }

    [Option("timeout", Default = 10,
        HelpText = "Per-request client timeout in seconds")]
    public int Timeout { get; set; } = 10;

    [Option("format", Default = "console",
        HelpText = "console | json | csv")]
    public string Format { get; set; } = "console";

    [Option("output",
        HelpText = "File path for json/csv output (defaults to stdout)")]
    public string? Output { get; set; }

    [Option("insecure", Default = false,
        HelpText = "Skip TLS validation for self-signed dev/standalone certs")]
    public bool Insecure { get; set; }

    [Option("grpc-channels", Default = 2,
        HelpText = "HTTP/2 connections the client opens per endpoint. Each connection is one serialized duplex stream on both sides, so this is the client-side parallelism knob")]
    public int GrpcChannels { get; set; } = 2;

    [Option("transport", Default = "grpc",
        HelpText = "grpc | native | native-protobuf. The native transports send the unary key/value, lock and sequence operations over the native client protocol and every other operation over gRPC. 'native' encodes single-key set and get in the fixed-width binary layout; 'native-protobuf' sends them as protobuf envelopes, as it sends every other operation")]
    public string Transport { get; set; } = "grpc";

    [Option("native-port", Default = 0,
        HelpText = "For the native transports: the port of the native listener on the host of each endpoint. 0 asks each node for the native endpoint it advertises. --grpc-channels sets the connections per endpoint")]
    public int NativePort { get; set; }

    [Option("native-tls",
        HelpText = "With --native-port: open TLS on the native connections (a --native-ports listener on the node). Without it the connections are plain TCP (a --native-cleartext-ports listener)")]
    public bool NativeTls { get; set; }

    [Option("no-request-frames",
        HelpText = "Send every key-value request as its own stream message, even to a node that reads multi-request frames. For A/B runs; frames are on by default")]
    public bool NoRequestFrames { get; set; }

    [Option("batch-coalescing-threshold", Default = 10,
        HelpText = "Client batcher: batches at or above this size skip the coalescing delay (1 disables coalescing entirely)")]
    public int BatchCoalescingThreshold { get; set; } = 10;

    [Option("batch-coalescing-delay", Default = 2,
        HelpText = "Client batcher: max milliseconds the dispatch loop sleeps after a small batch to let more requests accumulate (0 disables the delay)")]
    public int BatchCoalescingDelayMs { get; set; } = 2;

    [Option("seed", Default = 0,
        HelpText = "RNG seed for reproducible key/value selection (0 = time-based)")]
    public int Seed { get; set; } = 0;

    [Option("routing", Default = "auto",
        HelpText = "How the client picks a node: auto | roundrobin | learned | metadata. Auto learns when several endpoints are configured and rotates when only one is. Learned reuses the destination a response reported for the same resource; metadata also resolves resources the client has not seen")]
    public string Routing { get; set; } = "auto";

    [Option("routing-endpoint-map",
        HelpText = "Comma-separated advertised=dialled pairs for a deployment where the address a node advertises is not the one this client dials, e.g. https://172.30.0.2:8082=https://localhost:8082")]
    public string? RoutingEndpointMap { get; set; }

    [Option("allow-unlisted-routing-endpoints", Default = false,
        HelpText = "Dial an endpoint a response named even when it is neither configured nor mapped. Off by default")]
    public bool AllowUnlistedRoutingEndpoints { get; set; }

    [Option("routing-counters", Default = false,
        HelpText = "Total the client's routing counters and print them after the run. Off by default: subscribing to a meter makes every counter the client publishes take a listener callback, and only the routing modes publish any, so leaving it on would tax one arm of an A/B comparison and not the other")]
    public bool RoutingCounters { get; set; }
}
