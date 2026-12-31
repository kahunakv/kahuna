
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics.CodeAnalysis;
using CommandLine;
using Kahuna.Client;
using Kahuna.Shared.Sequences;
using Kahuna.Control;
using Kahuna.Control.Commands;
using Spectre.Console;

// The exit code for a command line that does not parse, the same as the server's. Every other failure exits with 1.
const int InvalidCommandLineExitCode = 2;

// Some capable terminals (e.g. Rio, WezTerm) advertise a TERM value that Spectre.Console's ANSI
// detector doesn't recognize, so it disables the rich line editor even though the terminal handles
// ANSI fine. Passing --force-rich (or setting KAHUNA_FORCE_RICH=1) forces the capabilities on so the
// interactive shell renders richly. The flag is stripped from args first so CommandLineParser, which
// only knows the options bound on KahunaControlOptions, doesn't reject it as unknown.
bool forceRich = ConsumeFlag(ref args, "--force-rich")
    || IsTruthy(Environment.GetEnvironmentVariable("KAHUNA_FORCE_RICH"));

if (forceRich)
{
    AnsiConsole.Console = AnsiConsole.Create(new AnsiConsoleSettings
    {
        Ansi = AnsiSupport.Yes,
        Interactive = InteractionSupport.Yes,
        ColorSystem = ColorSystemSupport.Detect,
    });
}

ParserResult<KahunaControlOptions> optsResult = ParseCommandLine(args);

KahunaControlOptions? opts = optsResult.Value;
if (opts is null)
{
    // The parser already printed the help, the version, or what is wrong with the arguments. Only a
    // request for the help or the version is a success.
    if (!optsResult.Errors.All(static e => e is HelpRequestedError or HelpVerbRequestedError or VersionRequestedError))
        Environment.ExitCode = InvalidCommandLineExitCode;

    return;
}

// When --restore / --backup-incremental / --backup-chain appear in the raw args but the parser
// couldn't bind a value (the flag was passed without its required argument), the nullable
// property stays null and IsSingleCommand() returns false — silently falling into the
// interactive shell. Catch that here and emit a helpful error instead.
if (args.Any(a => a is "--restore") && !opts.Restore.HasValue)
{
    AnsiConsole.MarkupLine("[red]--restore requires a backup ID (UUID). Example: --restore <leaf-backup-id>[/]");
    Environment.ExitCode = 1;
    return;
}

if (args.Any(a => a is "--backup-incremental" or "--backup-chain") &&
    !opts.ParentBackupId.HasValue && !opts.BackupChain.HasValue)
{
    AnsiConsole.MarkupLine("[red]--backup-incremental and --backup-chain require a backup ID (UUID).[/]");
    Environment.ExitCode = 1;
    return;
}

string? adminKey;
try
{
    adminKey = ReadAdminKey(opts.AdminKeyFile);
}
catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException)
{
    AnsiConsole.MarkupLine("[red]--admin-key-file: {0}[/]", Markup.Escape(ex.Message));
    Environment.ExitCode = 1;
    return;
}

KahunaClient connection = await GetConnection(opts, adminKey);

if (IsSingleCommand(opts))
{
    try
    {
        string? format = opts.Format;

        if (!string.IsNullOrEmpty(opts.Set))
        {
            await KeyValueSetCommand.Execute(connection, opts.Set, opts.Value, opts.Expires, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.Get))
        {
            await KeyValueGetCommand.Execute(connection, opts.Get, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.GetByBucket))
        {
            await KeyValueGetByBucketCommand.Execute(connection, opts.GetByBucket, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.ScanByPrefix))
        {
            await KeyValueScanByPrefixCommand.Execute(connection, opts.ScanByPrefix, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.Watch))
        {
            await KeyValueWatchCommand.Execute(connection, opts.Watch, opts.WatchKeysOnly, format, opts.WatchFrom);
            return;
        }

        if (!string.IsNullOrEmpty(opts.HistoryHoldAcquire))
        {
            await HistoryHoldCommand.Acquire(connection, opts.HistoryHoldAcquire, opts.Partitions ?? "", opts.HistoryFrom, opts.LeaseMs, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.HistoryHoldRenew))
        {
            await HistoryHoldCommand.Renew(connection, opts.HistoryHoldRenew, opts.HistoryFrom, opts.LeaseMs, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.HistoryHoldRelease))
        {
            await HistoryHoldCommand.Release(connection, opts.HistoryHoldRelease, format);
            return;
        }

        if (opts.HistoryHoldList)
        {
            await HistoryHoldCommand.List(connection, opts.Holder, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.Lock))
        {
            await LockCommand.Execute(connection, opts.Lock, opts.Expires, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.ExtendLock))
        {
            await ExtendLockCommand.Execute(connection, opts.ExtendLock, opts.Owner!, opts.Expires, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.Unlock))
        {
            await UnlockCommand.Execute(connection, opts.Unlock, opts.Owner!, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.CreateSequence))
        {
            await SequenceCommand.Create(connection, opts.CreateSequence, opts.InitialValue, opts.Increment ?? 1, opts.MaxValue, opts.BlockSize, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.UpdateSequence))
        {
            await SequenceCommand.Update(
                connection,
                opts.UpdateSequence,
                new SequenceUpdate(
                    opts.CurrentValue,
                    opts.Increment,
                    null,
                    opts.MaxValue,
                    opts.RemoveMaxValue,
                    opts.BlockSize,
                    opts.RemoveBlockSize
                ),
                format
            );
            return;
        }

        if (!string.IsNullOrEmpty(opts.GetSequence))
        {
            await SequenceCommand.Get(connection, opts.GetSequence, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.NextSequence))
        {
            await SequenceCommand.Next(connection, opts.NextSequence, opts.IdempotencyKey, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.ReserveSequence))
        {
            await SequenceCommand.Reserve(connection, opts.ReserveSequence, opts.Count, opts.IdempotencyKey, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.DeleteSequence))
        {
            await SequenceCommand.Delete(connection, opts.DeleteSequence, format);
            return;
        }

        if (opts.ClusterMembers)
        {
            await ClusterMembersCommand.Execute(connection, format);
            return;
        }

        if (opts.ClusterLeave)
        {
            string? target = ResolveTargetNode(opts);
            if (target is null)
            {
                AnsiConsole.MarkupLine("[red]--cluster-leave decommissions one specific node: name it with --node <endpoint> when the connection lists several endpoints.[/]");
                Environment.ExitCode = 1;
                return;
            }

            await ClusterLeaveCommand.Execute(connection, target, format);
            return;
        }

        if (opts.ClusterPlacement)
        {
            await ClusterPlacementCommand.Execute(connection, opts.Node, format);
            return;
        }

        if (opts.ClusterRouting)
        {
            await ClusterRoutingCommand.Execute(connection, opts.KeySpace, opts.Node, format);
            return;
        }

        if (opts.SetReplicationFactor.HasValue)
        {
            if (opts.Partition is null or <= 0)
            {
                AnsiConsole.MarkupLine("[red]--set-replication-factor needs the target data partition: add --partition <id>.[/]");
                Environment.ExitCode = 1;
                return;
            }

            // The override is leader-only; when no node is named, try every connected endpoint.
            string[] endpoints = !string.IsNullOrEmpty(opts.Node)
                ? [opts.Node]
                : (opts.ConnectionSource ?? "").Split(",", StringSplitOptions.RemoveEmptyEntries);

            await SetReplicationFactorCommand.Execute(
                connection, opts.Partition.Value, opts.SetReplicationFactor.Value, endpoints, format);
            return;
        }

        if (opts.Ranges)
        {
            await RangesCommand.Execute(connection, opts.KeySpace, opts.Node, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.RegisterKeyRange))
        {
            await RegisterKeyRangeCommand.Register(
                connection, opts.RegisterKeyRange, ConfiguredEndpoints(opts), opts.Node, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.UnregisterKeyRange))
        {
            await RegisterKeyRangeCommand.Unregister(
                connection, opts.UnregisterKeyRange, ConfiguredEndpoints(opts), opts.Node, format);
            return;
        }

        if (!string.IsNullOrEmpty(opts.SplitRange))
        {
            if (string.IsNullOrEmpty(opts.SplitKey))
            {
                AnsiConsole.MarkupLine("[red]--split-range needs the key to cut at: add --split-key <key>.[/]");
                Environment.ExitCode = 1;
                return;
            }

            await SplitRangeCommand.Split(
                connection, opts.SplitRange, opts.SplitKey, ConfiguredEndpoints(opts), opts.Node, format);
            return;
        }

        if (opts.MergeRanges)
        {
            await SplitRangeCommand.Merge(connection, ConfiguredEndpoints(opts), opts.Node, format);
            return;
        }

        if (opts.BackupFull)
        {
            await BackupFullCommand.Execute(connection, format);
            return;
        }

        if (opts.BackupIncremental)
        {
            if (opts.ParentBackupId is null)
            {
                AnsiConsole.MarkupLine("[red]--backup-incremental requires --parent-backup-id[/]");
                Environment.ExitCode = 1;
                return;
            }
            await BackupIncrementalCommand.Execute(connection, opts.ParentBackupId.Value, format);
            return;
        }

        if (opts.BackupCoordinated)
        {
            await BackupCoordinatedCommand.Execute(connection, format);
            return;
        }

        if (opts.ListBackups)
        {
            await ListBackupsCommand.Execute(connection, format);
            return;
        }

        if (opts.BackupChain.HasValue)
        {
            await BackupChainCommand.Execute(connection, opts.BackupChain.Value, format);
            return;
        }

        if (opts.BackupGc)
        {
            await BackupGcCommand.Execute(connection, opts.BackupGcDryRun, format);
            return;
        }

        if (opts.Restore.HasValue)
        {
            if (string.IsNullOrWhiteSpace(opts.TargetDir))
            {
                AnsiConsole.MarkupLine("[red]--restore requires --target-dir[/]");
                Environment.ExitCode = 1;
                return;
            }
            await RestoreCommand.Execute(connection, opts.Restore.Value, opts.TargetDir, opts.TargetTimeMs, format);
            return;
        }
    }
    catch (Exception ex)
    {
        AnsiConsole.WriteLine("{0}: {1}", ex.GetType().Name, ex.Message);
        Environment.ExitCode = 1;
        return;
    }
}

await ChameleonBanner.ShowOnce();

await InteractiveConsole.Run(connection, opts);
return;

/// <summary>
/// Starts a connection to the Kahuna cluster or load balancer
/// </summary>
static Task<KahunaClient> GetConnection(KahunaControlOptions opts, string? adminKey)
{
    string[] connectionPool = ResolveConnectionPool(opts);

    bool insecure = opts.Insecure || connectionPool.All(IsLocalhost);

    // The tool sends one request at a time, so one channel is enough. Each attempt to reach a node that is down
    // opens every channel of the pool.
    KahunaOptions kahunaOptions = new() { AllowInsecureCertificateValidation = insecure, AdminApiKey = adminKey, GrpcChannelPoolSize = 1 };

    return Task.FromResult(new KahunaClient(connectionPool, null, null, kahunaOptions));
}

// The admin key from --admin-key-file: the first line that is not blank and is not a # comment, the same
// format as the server's key file, so an operator can point both at one file. Null when no file is given.
static string? ReadAdminKey(string? path)
{
    if (string.IsNullOrEmpty(path))
        return null;

    foreach (string raw in File.ReadLines(path))
    {
        string line = raw.Trim();
        if (line.Length > 0 && line[0] != '#')
            return line;
    }

    throw new InvalidDataException($"'{path}' holds no key.");
}

// Every endpoint the connection actually talks to, including the built-in pool used when no
// connection source was given. A command that must reach all nodes (key-space registration flips a
// node-local routing mode) cannot read the endpoints off the connection string alone: with the
// default pool that string is empty, and the command would silently act on one round-robin node
// while reporting cluster-wide success.
static string[] ConfiguredEndpoints(KahunaControlOptions opts) => ResolveConnectionPool(opts);

// The endpoint used when no connection source was given: the cleartext HTTP listener of a node on
// the local machine. A single endpoint, so a cluster command that needs one target node gets an
// unambiguous one without --node.
static string[] ResolveConnectionPool(KahunaControlOptions opts) =>
    string.IsNullOrEmpty(opts.ConnectionSource)
        ? ["http://127.0.0.1:8083"]
        : opts.ConnectionSource.Split(",", StringSplitOptions.RemoveEmptyEntries).ToArray();

// Resolves which node a cluster command acts on. --node wins; otherwise the single configured
// endpoint is unambiguous. Returns null when the connection lists several endpoints and none was
// named — picking one would decommission an arbitrary node.
static string? ResolveTargetNode(KahunaControlOptions opts)
{
    if (!string.IsNullOrEmpty(opts.Node))
        return opts.Node;

    string[] pool = ResolveConnectionPool(opts);
    return pool.Length == 1 ? pool[0] : null;
}

// Removes the first occurrence of a bare flag from the argument array, returning whether it was
// present. Used to intercept flags the CommandLineParser options don't declare before parsing.
static bool ConsumeFlag(ref string[] arguments, string flag)
{
    int index = Array.IndexOf(arguments, flag);
    if (index < 0)
        return false;

    arguments = arguments.Where((_, i) => i != index).ToArray();
    return true;
}

static bool IsTruthy(string? value)
{
    return !string.IsNullOrEmpty(value)
        && (value == "1"
            || string.Equals(value, "true", StringComparison.OrdinalIgnoreCase)
            || string.Equals(value, "yes", StringComparison.OrdinalIgnoreCase));
}

static bool IsLocalhost(string url)
{
    if (!Uri.TryCreate(url, UriKind.Absolute, out Uri? uri))
        return false;
    string host = uri.Host;
    return host is "localhost" or "127.0.0.1" or "::1" or "[::1]";
}

static bool IsSingleCommand(KahunaControlOptions kahunaControlOptions)
{
    if (!string.IsNullOrEmpty(kahunaControlOptions.Set))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.Get))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.GetByBucket))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.ScanByPrefix))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.Watch))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.HistoryHoldAcquire) || !string.IsNullOrEmpty(kahunaControlOptions.HistoryHoldRenew)
        || !string.IsNullOrEmpty(kahunaControlOptions.HistoryHoldRelease) || kahunaControlOptions.HistoryHoldList)
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.Lock))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.Unlock))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.ExtendLock))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.CreateSequence))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.GetSequence))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.NextSequence))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.ReserveSequence))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.DeleteSequence))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.UpdateSequence))
        return true;

    if (kahunaControlOptions.ClusterMembers)
        return true;

    if (kahunaControlOptions.ClusterLeave)
        return true;

    // Every dispatchable flag must be listed here or the command is parsed, never run, and the tool
    // drops into the interactive shell instead — which looks like a hang when it is driven from a
    // script. --cluster-placement and --set-replication-factor were already in that state.
    if (kahunaControlOptions.ClusterPlacement)
        return true;

    if (kahunaControlOptions.ClusterRouting)
        return true;

    if (kahunaControlOptions.SetReplicationFactor.HasValue)
        return true;

    if (kahunaControlOptions.Ranges)
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.RegisterKeyRange))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.UnregisterKeyRange))
        return true;

    if (!string.IsNullOrEmpty(kahunaControlOptions.SplitRange))
        return true;

    if (kahunaControlOptions.MergeRanges)
        return true;

    if (kahunaControlOptions.BackupFull)
        return true;

    if (kahunaControlOptions.BackupIncremental)
        return true;

    if (kahunaControlOptions.BackupCoordinated)
        return true;

    if (kahunaControlOptions.ListBackups)
        return true;

    if (kahunaControlOptions.BackupChain.HasValue)
        return true;

    if (kahunaControlOptions.BackupGc)
        return true;

    if (kahunaControlOptions.Restore.HasValue)
        return true;

    return false;
}

// CommandLineParser creates the options object and fills its properties by reflection. The trimmer
// cannot see that use, so it would remove the constructor and the property setters, and a trimmed
// build would fail at startup. The dependency keeps every member of the options type.
[DynamicDependency(DynamicallyAccessedMemberTypes.All, typeof(KahunaControlOptions))]
static ParserResult<KahunaControlOptions> ParseCommandLine(string[] args) =>
    Parser.Default.ParseArguments<KahunaControlOptions>(args);
