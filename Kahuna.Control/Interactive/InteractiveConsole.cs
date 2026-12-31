
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Reflection;
using System.Text;
using System.Text.Json;
using Grpc.Core;
using Kahuna.Client;
using Kahuna.Control.Commands;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;
using Kahuna.Shared.Sequences;
using RadLine;
using Spectre.Console;

namespace Kahuna.Control;

/// <summary>
/// The InteractiveConsole class provides an entry point for running an interactive shell
/// that facilitates communication with the Kahuna cluster or load balancer.
/// This console provides a command-line interface supporting various interactive operations
/// and utilizes session history and advanced input handling for user convenience.
/// </summary>
public static class InteractiveConsole
{
    public static async Task Run(KahunaClient connection, KahunaControlOptions options)
    {
        Assembly assembly = Assembly.GetExecutingAssembly();
        string version = assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion?.Split('+')[0] ?? "0.0.0";

        AnsiConsole.MarkupLine("[green]Kahuna Shell {0}[/]\n", version);

        string historyPath = string.Concat(Path.GetTempPath(), Path.PathSeparator, "kahuna.history.json");
        List<string> history = await GetHistory(historyPath);

        LineEditor? editor = null;
        Dictionary<string, KahunaLock> locks = new();
        Dictionary<string, KahunaLock> elocks = new();
        Dictionary<string, KahunaTransactionScript> scripts = new();

        // The editor reads single keys, which redirected input cannot give.
        if (!Console.IsInputRedirected && LineEditor.IsSupported(AnsiConsole.Console))
        {
            string[] keywords =
            [
                // ephemeral key/values
                "eset",
                "eget",
                "edel",
                "edelete",
                "eextend",
                "eexists",
                // key/values
                "set",
                "get",
                "del",
                "delete",
                "extend",
                "exists",
                "nx",
                "xx",
                "ex",
                "at",
                "cmp",
                "cmprev",
                "by",
                "prefix",
                "bucket",
                "scan",
                "escan",
                // control structures or operators
                "not",
                "let",
                "if",
                "else",
                "then",
                "end",
                "for",
                "in",
                "do",
                "switch",
                "case",
                "begin",
                "rollback",
                "commit",
                "return",
                "sleep",
                "throw",
                "found",
                "deleted",
                "extended",
                // locks
                "lock",
                "extend-lock",
                "unlock",
                "get-lock",
                "elock",
                "eextend-lock",
                "eunlock",
                "eget-lock",
                // sequences
                "create-sequence",
                "update-sequence",
                "get-sequence",
                "next-sequence",
                "reserve-sequence",
                "delete-sequence",
            ];

            string[] functions = [
                "to_int",
                "to_long",
                "to_double",
                "to_float",
                "to_boolean",
                "to_bool",
                "to_string",
                "to_str",
                "is_int",
                "is_integer",
                "is_long",
                "is_double",
                "is_float",
                "is_boolean",
                "is_bool",
                "is_string",
                "is_str",
                "is_null",
                "to_json",
                "revision",
                "rev",
                "length",
                "expires",
                "len",
                "length",
                "count",
                "upper",
                "lower",
                "concat",
                "trim",
                "max",
                "min",
                "round",
                "ceil",
                "floor",
                "abs",
                "pow",
                "max_int",
                "min_int",
                "max_double",
                "min_double",
                "current_time",
            ];

            string[] commands =
            [
                "run",
                "clear",
                "exit",
                "quit",
                "cluster",
                "watch",
                "keys-only"
            ];

            string[] constants =
            [
                "null",
                "true",
                "false"
            ];

            string[] regexes =
            [
                @"(?<number>\b\d+(\.\d+)?\b)",
                @"(?<singlequote>'(?:\\'|[^'])*')",
                @"(?<escapedquote>`(?:\\`|[^`])*`)",
                "(?<doublequote>\"(?:\\\\\"|[^\"])*\")"
            ];

            WordHighlighter worldHighlighter = new();

            Style funcStyle = new(foreground: Color.Aqua);
            Style keywordStyle = new(foreground: Color.Blue);
            Style commandStyle = new(foreground: Color.LightSkyBlue1);
            Style constantsStyle = new(foreground: Color.LightPink3);

            foreach (string keyword in keywords)
                worldHighlighter.AddWord(keyword, keywordStyle);

            foreach (string func in functions)
                worldHighlighter.AddWord(func, funcStyle);

            foreach (string command in commands)
                worldHighlighter.AddWord(command, commandStyle);

            foreach (string constant in constants)
                worldHighlighter.AddWord(constant, constantsStyle);

            foreach (string regex in regexes)
                worldHighlighter.AddRegex(regex, constantsStyle);

            editor = new()
            {
                MultiLine = true,
                Text = "",
                Prompt = new MyLineNumberPrompt(new(foreground: Color.PaleTurquoise1)),
                //Completion = new TestCompletion(),
                Highlighter = worldHighlighter,
                IsInputComplete = ScriptInputCompleteness.IsComplete
            };

            foreach (string item in history)
                editor.History.Add(item);
        }

        Console.CancelKeyPress += delegate
        {
            AnsiConsole.MarkupLine("[cyan]\nExiting...[/]");

            foreach (KeyValuePair<string, KahunaLock> kvp in locks)
            {
                AnsiConsole.MarkupLine("[yellow]Disposing lock {0}...[/]", Encoding.UTF8.GetString(kvp.Value.Owner));

                kvp.Value.DisposeAsync().AsTask().Wait();
            }

            SaveHistory(historyPath, history).Wait();
        };

        // Deliver Ctrl+C to the line editor as input instead of killing the process, so the editor can
        // clear a non-empty prompt on the first press and only exit when the prompt is already empty.
        // When the rich editor is unavailable the CancelKeyPress handler above keeps the old behaviour.
        if (editor is not null)
            Console.TreatControlCAsInput = true;

        while (true)
        {
            try
            {
                string? command = await ReadCommand(editor);

                // Null means Ctrl+C on an already-empty prompt, or the end of the input: exit cleanly,
                // disposing any held locks and saving history the same way the "exit" command does.
                if (command is null)
                {
                    WriteExiting();
                    await Exit(historyPath, history, locks, elocks);
                    break;
                }

                if (string.IsNullOrWhiteSpace(command))
                    continue;

                string commandTrim = command.Trim();

                if (string.Equals(commandTrim, "exit", StringComparison.InvariantCultureIgnoreCase) || string.Equals(commandTrim, "quit", StringComparison.InvariantCultureIgnoreCase))
                {
                    await Exit(historyPath, history, locks, elocks);
                    break;
                }

                if (string.Equals(commandTrim, "clear", StringComparison.InvariantCultureIgnoreCase))
                {
                    AnsiConsole.Clear();
                    continue;
                }

                if (commandTrim.StartsWith("run ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await LoadAndRunScript(connection, scripts, history, commandTrim, options);
                    continue;
                }

                if (commandTrim.StartsWith("lock ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await TryLock(connection, history, commandTrim, locks, LockDurability.Persistent);
                    continue;
                }

                if (commandTrim.StartsWith("elock ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await TryLock(connection, history, commandTrim, elocks, LockDurability.Ephemeral);
                    continue;
                }

                if (commandTrim.StartsWith("unlock ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await TryUnlock(history, commandTrim, locks);
                    continue;
                }

                if (commandTrim.StartsWith("eunlock ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await TryUnlock(history, commandTrim, elocks);
                    continue;
                }

                if (commandTrim.StartsWith("get-lock ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await GetLock(history, commandTrim, locks);
                    continue;
                }

                if (commandTrim.StartsWith("eget-lock ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await GetLock(history, commandTrim, elocks);
                    continue;
                }

                if (commandTrim.StartsWith("extend-lock ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await TryExtendLock(history, commandTrim, locks);
                    continue;
                }

                if (commandTrim.StartsWith("eextend-lock ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await TryExtendLock(history, commandTrim, elocks);
                    continue;
                }

                if (commandTrim.StartsWith("create-sequence ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await CreateSequence(connection, history, commandTrim);
                    continue;
                }

                if (commandTrim.StartsWith("get-sequence ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await GetSequence(connection, history, commandTrim);
                    continue;
                }

                if (commandTrim.StartsWith("next-sequence ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await NextSequence(connection, history, commandTrim);
                    continue;
                }

                if (commandTrim.StartsWith("reserve-sequence ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await ReserveSequence(connection, history, commandTrim);
                    continue;
                }

                if (commandTrim.StartsWith("update-sequence ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await UpdateSequence(connection, history, commandTrim);
                    continue;
                }

                if (commandTrim.StartsWith("delete-sequence ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await DeleteSequence(connection, history, commandTrim);
                    continue;
                }

                if (commandTrim.Equals("watch", StringComparison.InvariantCultureIgnoreCase) || commandTrim.StartsWith("watch ", StringComparison.InvariantCultureIgnoreCase))
                {
                    await Watch(connection, history, commandTrim);
                    continue;
                }

                if (commandTrim.Equals("cluster members", StringComparison.InvariantCultureIgnoreCase))
                {
                    history.Add(commandTrim);
                    await ClusterMembersCommand.Execute(connection, null);
                    continue;
                }

                if (commandTrim.Equals("cluster routing", StringComparison.InvariantCultureIgnoreCase))
                {
                    history.Add(commandTrim);
                    await ClusterRoutingCommand.Execute(connection, null, null, null);
                    continue;
                }

                if (commandTrim.StartsWith("cluster leave", StringComparison.InvariantCultureIgnoreCase))
                {
                    history.Add(commandTrim);
                    await ClusterLeave(connection, commandTrim);
                    continue;
                }

                if (commandTrim.Equals("backup full", StringComparison.InvariantCultureIgnoreCase))
                {
                    history.Add(commandTrim);
                    await BackupFullCommand.Execute(connection, null);
                    continue;
                }

                if (commandTrim.Equals("backup coordinated", StringComparison.InvariantCultureIgnoreCase))
                {
                    history.Add(commandTrim);
                    await BackupCoordinatedCommand.Execute(connection, null);
                    continue;
                }

                if (commandTrim.Equals("list backups", StringComparison.InvariantCultureIgnoreCase))
                {
                    history.Add(commandTrim);
                    await ListBackupsCommand.Execute(connection, null);
                    continue;
                }

                await RunCommand(connection, scripts, history, commandTrim, options);
            }
            catch (RpcException ex) when (ex.StatusCode is StatusCode.Cancelled or StatusCode.Unavailable or StatusCode.Internal)
            {
                AnsiConsole.MarkupLine("[red]Cannot connect to the server.[/] Check that the server is running and the connection settings are correct.\n");
                ReportFailure();
            }
            catch (Exception ex)
            {
                AnsiConsole.MarkupLine("[red]{0}[/]: {1}\n", Markup.Escape(ex.GetType().Name), Markup.Escape(ex.Message));
                ReportFailure();
            }
        }
    }

    // A script that sends commands through a pipe reads only the exit code, so one failed command makes it 1. The
    // later commands still run. A person at a terminal already saw the message, so the exit code stays 0 there.
    private static void ReportFailure()
    {
        if (Console.IsInputRedirected)
            Environment.ExitCode = 1;
    }

    private static void WriteUsage(string usage)
    {
        AnsiConsole.MarkupLine("[yellow]usage: {0}[/]\n", Markup.Escape(usage));
        ReportFailure();
    }

    /// <summary>
    /// Reads the next command. Returns null when the shell must exit: the user pressed Ctrl+C on an empty prompt, or
    /// no more input can arrive because the redirected input ended or the terminal closed.
    /// </summary>
    private static async Task<string?> ReadCommand(LineEditor? editor)
    {
        try
        {
            if (editor is not null)
                return await editor.ReadLine(CancellationToken.None);

            // Console.ReadLine reports the end of the input. The Spectre prompt throws for redirected input, and each
            // later read would throw again at once.
            AnsiConsole.Write("kahuna-cli> ");
            return Console.ReadLine();
        }
        catch (IOException)
        {
            // The terminal is gone, so each later read would fail in the same way at once.
            return null;
        }
    }

    // Tells the user that the shell exits. When the terminal closed, the later messages have no reader, and a failed
    // write must not stop the release of the locks or the save of the history.
    private static void WriteExiting()
    {
        try
        {
            AnsiConsole.MarkupLine("[cyan]\nExiting...[/]");
        }
        catch (IOException)
        {
            AnsiConsole.Console = AnsiConsole.Create(new AnsiConsoleSettings { Out = new AnsiConsoleOutput(TextWriter.Null) });
        }
    }

    /// <summary>
    /// Cleans up resources including disposing locks and saving the command history.
    /// This method ensures proper disposal of persistent and ephemeral locks, handling any exceptions that occur,
    /// as well as saving the session's history to a specified path.
    /// </summary>
    /// <param name="historyPath">The file path where the session history should be saved.</param>
    /// <param name="history">A list of strings representing the command history of the session.</param>
    /// <param name="locks">A dictionary of persistent locks to be disposed, keyed by their identifiers.</param>
    /// <param name="elocks">A dictionary of ephemeral locks to be disposed, keyed by their identifiers.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    private static async Task Exit(string historyPath, List<string> history, Dictionary<string, KahunaLock> locks, Dictionary<string, KahunaLock> elocks)
    {
        foreach (KeyValuePair<string, KahunaLock> kvp in locks)
        {
            try
            {
                AnsiConsole.MarkupLine("[yellow]Disposing persistent lock {0}...[/]", Markup.Escape(Encoding.UTF8.GetString(kvp.Value.Owner)));

                await kvp.Value.DisposeAsync();
            }
            catch (Exception ex)
            {
                AnsiConsole.MarkupLine("[red]{0}[/]: {1}\n", Markup.Escape(ex.GetType().Name), Markup.Escape(ex.Message));
                ReportFailure();
            }
        }

        foreach (KeyValuePair<string, KahunaLock> kvp in elocks)
        {
            try
            {
                AnsiConsole.MarkupLine("[yellow]Disposing ephemeral lock {0}...[/]", Markup.Escape(Encoding.UTF8.GetString(kvp.Value.Owner)));

                await kvp.Value.DisposeAsync();
            }
            catch (Exception ex)
            {
                AnsiConsole.MarkupLine("[red]{0}[/]: {1}\n", Markup.Escape(ex.GetType().Name), Markup.Escape(ex.Message));
                ReportFailure();
            }
        }

        await SaveHistory(historyPath, history);
    }

    /// <summary>
    /// Retrieves the command history from the specified file path.
    /// If the file exists and contains valid data, it reads and deserializes the command history.
    /// If the file does not exist or contains invalid data, an empty list is returned.
    /// </summary>
    /// <param name="historyPath">The file path where the command history is stored.</param>
    /// <returns>A task representing the asynchronous operation, containing a list of strings representing the command history.</returns>
    private static async Task<List<string>> GetHistory(string historyPath)
    {
        List<string>? history = [];

        if (File.Exists(historyPath))
        {
            try
            {
                string historyText = await File.ReadAllTextAsync(historyPath);
                history = JsonSerializer.Deserialize(historyText, HistoryJsonContext.Default.ListString);
            }
            catch
            {
                AnsiConsole.MarkupLine("[yellow]Found invalid history[/]");
            }
        }

        history ??= [];

        return history;
    }

    /// <summary>
    /// Saves the command history to a specified file path in JSON format.
    /// This method ensures that the session history is serialized and stored persistently for future use.
    /// </summary>
    /// <param name="historyPath">The path to the file where the session history will be saved.</param>
    /// <param name="history">A list of strings representing the session's command history. If null, no action is taken.</param>
    /// <returns>A task representing the asynchronous save operation.</returns>
    private static async Task SaveHistory(string historyPath, List<string>? history)
    {
        if (history is not null)
            await File.WriteAllTextAsync(historyPath, JsonSerializer.Serialize(history, HistoryJsonContext.Default.ListString));

        //AnsiConsole.MarkupLine("[cyan]Saving history to {0}...[/]", Markup.Escape(historyPath));
    }

    /// <summary>
    /// Attempts to acquire a lock on the specified resource through the provided connection,
    /// updates the history, and stores the lock in the provided dictionary if successful.
    /// Displays the acquisition result in the console output.
    /// </summary>
    /// <param name="connection">The KahunaClient instance responsible for managing communication and lock operations.</param>
    /// <param name="history">A list of strings to record the commands executed during the session.</param>
    /// <param name="commandTrim">The command string containing lock information, trimmed of whitespace.</param>
    /// <param name="locks">A dictionary for storing successfully acquired locks, keyed by resource names.</param>
    /// <param name="durability">The durability level of the lock, defining its persistence mode (ephemeral or persistent).</param>
    /// <returns>A task representing the asynchronous operation of obtaining the lock.</returns>
    private static async Task TryLock(KahunaClient connection, List<string> history, string commandTrim, Dictionary<string, KahunaLock> locks, LockDurability durability)
    {
        history.Add(commandTrim);

        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);

        KahunaLock kahunaLock = await connection.GetOrCreateLock(parts[1], int.Parse(parts[2]), durability);

        if (kahunaLock.IsAcquired)
        {
            AnsiConsole.MarkupLine("[cyan]f{0} acquired {1}[/]\n", Markup.Escape(kahunaLock.FencingToken.ToString()), Markup.Escape(Encoding.UTF8.GetString(kahunaLock.Owner)));

            locks.TryAdd(parts[1], kahunaLock);
        }
        else
        {
            AnsiConsole.MarkupLine("[yellow]not acquired[/]\n");
            ReportFailure();
        }
    }

    /// <summary>
    /// Attempts to unlock a specified resource by disposing the corresponding lock object if it exists.
    /// Adds the command for unlocking to the session history and notifies the user about the result of the operation.
    /// </summary>
    /// <param name="history">A list of strings that represents the session command history.</param>
    /// <param name="commandTrim">The processed command string indicating the unlock operation, including the target resource.</param>
    /// <param name="locks">A dictionary mapping resource identifiers to their associated KahunaLock instances, representing acquired locks.</param>
    /// <returns>A task representing the asynchronous operation of unlocking a resource.</returns>
    private static async Task TryUnlock(List<string> history, string commandTrim, Dictionary<string, KahunaLock> locks)
    {
        history.Add(commandTrim);

        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);

        if (locks.TryGetValue(parts[1], out KahunaLock? kahunaLock))
        {
            await kahunaLock.DisposeAsync();

            //if (success)
                AnsiConsole.MarkupLine("[cyan]unlocked[/]\n");
            //else
            //    AnsiConsole.MarkupLine("[yellow]not unlocked[/]");

            locks.Remove(parts[1]);
        }
        else
        {
            AnsiConsole.MarkupLine("[yellow]not acquired[/]\n");
            ReportFailure();
        }
    }

    /// <summary>
    /// Attempts to extend the specified lock within the given duration.
    /// This method parses the command, updates the session history, and extends the lock
    /// if it is found in the provided dictionary of locks. The result of the extension
    /// operation is displayed in the console.
    /// </summary>
    /// <param name="history">A list of strings representing the session's command history.</param>
    /// <param name="commandTrim">The parsed and trimmed command to execute, containing lock information and duration.</param>
    /// <param name="locks">A dictionary of locks to search, keyed by their identifiers.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    private static async Task TryExtendLock(List<string> history, string commandTrim, Dictionary<string, KahunaLock> locks)
    {
        history.Add(commandTrim);

        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);

        if (locks.TryGetValue(parts[1], out KahunaLock? kahunaLock))
        {
            (bool success, long fencingToken) = await kahunaLock.TryExtend(int.Parse(parts[2]));

            if (success)
                AnsiConsole.MarkupLine("[cyan]f{0} extended {1}[/]\n", fencingToken, Markup.Escape(Encoding.UTF8.GetString(kahunaLock.Owner)));
            else
            {
                AnsiConsole.MarkupLine("[yellow]not acquired[/]\n");
                ReportFailure();
            }
        }
        else
        {
            AnsiConsole.MarkupLine("[yellow]not acquired[/]\n");
            ReportFailure();
        }
    }

    /// <summary>
    /// Processes a locking command by inspecting the provided lock dictionary and printing information
    /// about the lock's status or existence. If the specified lock is found, its information is retrieved
    /// and displayed; otherwise, a "not found" message is shown.
    /// </summary>
    /// <param name="history">A list that maintains a history of executed commands.</param>
    /// <param name="commandTrim">The trimmed command string used to identify the lock.</param>
    /// <param name="locks">A dictionary containing locks associated with their identifiers.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    private static async Task GetLock(List<string> history, string commandTrim, Dictionary<string, KahunaLock> locks)
    {
        history.Add(commandTrim);

        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);

        if (locks.TryGetValue(parts[1], out KahunaLock? kahunaLock))
        {
            KahunaLockInfo? info = await kahunaLock.GetInfo();

            if (info is not null)
                AnsiConsole.MarkupLine("[cyan]f{0} {1}[/]\n", info.FencingToken, Markup.Escape(Encoding.UTF8.GetString(info.Owner ?? [])));
            else
                AnsiConsole.MarkupLine("[yellow]not found[/]\n");
        }
        else
        {
            AnsiConsole.MarkupLine("[yellow]not found[/]\n");
        }
    }

    private static async Task CreateSequence(KahunaClient connection, List<string> history, string commandTrim)
    {
        history.Add(commandTrim);

        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 2)
        {
            WriteUsage("create-sequence <name> [initial-value] [increment] [max-value] [block-size]");
            return;
        }

        long initialValue = parts.Length > 2 ? long.Parse(parts[2]) : 0;
        long increment = parts.Length > 3 ? long.Parse(parts[3]) : 1;
        long? maxValue = parts.Length > 4 ? long.Parse(parts[4]) : null;
        int? blockSize = parts.Length > 5 ? int.Parse(parts[5]) : null;

        KahunaSequence sequence = await connection.CreateSequence(parts[1], initialValue, increment, maxValue, blockSize);
        WriteSequence(sequence, "created");
    }

    /// <summary>
    /// <c>update-sequence &lt;name&gt; &lt;current-value&gt; [increment] [max-value] [block-size]</c>.
    /// The command pauses for several seconds: the server withholds success until a block reserved from
    /// the replaced incarnation can no longer be served anywhere.
    /// </summary>
    private static async Task UpdateSequence(KahunaClient connection, List<string> history, string commandTrim)
    {
        history.Add(commandTrim);

        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 3)
        {
            WriteUsage("update-sequence <name> <current-value> [increment] [max-value] [block-size]");
            return;
        }

        SequenceUpdate update = new(
            long.Parse(parts[2]),
            parts.Length > 3 ? long.Parse(parts[3]) : null,
            null,
            parts.Length > 4 ? long.Parse(parts[4]) : null,
            false,
            parts.Length > 5 ? int.Parse(parts[5]) : null
        );

        AnsiConsole.MarkupLine("[grey]waiting out the block lease before the update is confirmed…[/]");

        KahunaSequence sequence = await connection.UpdateSequence(parts[1], update);
        WriteSequence(sequence, "updated");
    }

    private static async Task GetSequence(KahunaClient connection, List<string> history, string commandTrim)
    {
        history.Add(commandTrim);

        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 2)
        {
            WriteUsage("get-sequence <name>");
            return;
        }

        KahunaSequence? sequence = await connection.GetSequence(parts[1]);
        if (sequence is null)
        {
            AnsiConsole.MarkupLine("[yellow]not found[/]\n");
            return;
        }

        WriteSequence(sequence, "get");
    }

    private static async Task NextSequence(KahunaClient connection, List<string> history, string commandTrim)
    {
        history.Add(commandTrim);

        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 2)
        {
            WriteUsage("next-sequence <name> [idempotency-key]");
            return;
        }

        KahunaSequenceRange range = await connection.ReserveSequenceRange(parts[1], 1, parts.Length > 2 ? parts[2] : null);
        WriteSequenceRange(range, "next");
    }

    private static async Task ReserveSequence(KahunaClient connection, List<string> history, string commandTrim)
    {
        history.Add(commandTrim);

        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 3)
        {
            WriteUsage("reserve-sequence <name> <count> [idempotency-key]");
            return;
        }

        KahunaSequenceRange range = await connection.ReserveSequenceRange(parts[1], int.Parse(parts[2]), parts.Length > 3 ? parts[3] : null);
        WriteSequenceRange(range, "reserved");
    }

    private static async Task DeleteSequence(KahunaClient connection, List<string> history, string commandTrim)
    {
        history.Add(commandTrim);

        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 2)
        {
            WriteUsage("delete-sequence <name>");
            return;
        }

        bool deleted = await connection.DeleteSequence(parts[1]);
        AnsiConsole.MarkupLine(deleted ? "[cyan]deleted[/]\n" : "[yellow]not found[/]\n");
    }

    /// <summary>
    /// <c>cluster leave &lt;endpoint&gt;</c>. The endpoint is required rather than defaulted: the
    /// shell holds a pool of connections, and defaulting would decommission whichever node the pool
    /// happened to hand over.
    /// </summary>
    // Prints every event under a prefix until the watch ends or the user presses Ctrl+C or Esc, then
    // returns to the prompt. Ctrl+C is read as a key while the watch runs: the shell's CancelKeyPress
    // handler exits the whole shell, and a watch must stop without that.
    private static async Task Watch(KahunaClient connection, List<string> history, string commandTrim)
    {
        history.Add(commandTrim);

        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);
        bool keysOnly = parts.Length == 3 && parts[2].Equals("keys-only", StringComparison.OrdinalIgnoreCase);

        if (parts.Length < 2 || (parts.Length > 2 && !keysOnly))
        {
            WriteUsage("watch <prefix> [keys-only]");
            return;
        }

        using CancellationTokenSource stop = new();

        bool treatControlCAsInput = Console.TreatControlCAsInput;
        Task keys = Task.CompletedTask;

        if (!Console.IsInputRedirected)
        {
            Console.TreatControlCAsInput = true;
            keys = StopOnKey(stop);
            AnsiConsole.MarkupLine("[grey]press Ctrl+C or Esc to stop[/]");
        }

        try
        {
            if (!await KeyValueWatchCommand.Run(connection, parts[1], keysOnly, null, stop.Token))
                ReportFailure();
        }
        finally
        {
            await stop.CancelAsync();
            await keys;
            Console.TreatControlCAsInput = treatControlCAsInput;
        }

        AnsiConsole.WriteLine();
    }

    // Cancels the watch on Ctrl+C or Esc. It polls instead of blocking on ReadKey, so it stops as soon as
    // the watch ends by itself and never takes a key meant for the prompt. Other keys are discarded.
    private static async Task StopOnKey(CancellationTokenSource stop)
    {
        try
        {
            while (!stop.IsCancellationRequested)
            {
                while (Console.KeyAvailable)
                {
                    ConsoleKeyInfo key = Console.ReadKey(intercept: true);

                    bool controlC = key.KeyChar == '\u0003' || (key.Key == ConsoleKey.C && (key.Modifiers & ConsoleModifiers.Control) != 0);
                    if (controlC || key.Key == ConsoleKey.Escape)
                    {
                        await stop.CancelAsync();
                        return;
                    }
                }

                await Task.Delay(50, stop.Token);
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private static async Task ClusterLeave(KahunaClient connection, string commandTrim)
    {
        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 3)
        {
            WriteUsage("cluster leave <node-endpoint>");
            return;
        }

        await ClusterLeaveCommand.Execute(connection, parts[2], null);
    }

    private static void WriteSequence(KahunaSequence sequence, string action)
    {
        AnsiConsole.MarkupLine(
            "r{0} [cyan]{1}[/] [lightpink3]{2}[/] current [cyan]{3}[/] increment {4} max {5} block {6} incarnation {7}\n",
            sequence.Revision,
            action,
            Markup.Escape(sequence.Name),
            sequence.CurrentValue,
            sequence.Increment,
            sequence.MaxValue?.ToString() ?? "-",
            sequence.BlockSize?.ToString() ?? "default",
            sequence.Incarnation
        );
    }

    private static void WriteSequenceRange(KahunaSequenceRange range, string action)
    {
        if (range.Count == 1)
        {
            AnsiConsole.MarkupLine(
                "r{0} [cyan]{1}[/] [lightpink3]{2}[/] [cyan]{3}[/]\n",
                range.Revision,
                action,
                Markup.Escape(range.Name),
                range.Start
            );
            return;
        }

        AnsiConsole.MarkupLine(
            "r{0} [cyan]{1}[/] [lightpink3]{2}[/] [cyan]{3}..{4}[/] count {5}\n",
            range.Revision,
            action,
            Markup.Escape(range.Name),
            range.Start,
            range.End,
            range.Count
        );
    }

    /// <summary>
    /// Executes a specified command using the provided connection and scripts, processes the result,
    /// and logs the command to history if it completes without errors or retries.
    /// </summary>
    /// <param name="connection">The Kahuna client connection used to execute the command.</param>
    /// <param name="scripts">A dictionary containing available transaction scripts keyed by their name.</param>
    /// <param name="history">A list storing the history of successfully executed commands.</param>
    /// <param name="commandTrim">The input command to be executed, trimmed of any extraneous whitespace.</param>
    /// <param name="options"></param>
    /// <returns>A task representing the asynchronous operation.</returns>
    private static async Task RunCommand(KahunaClient connection,
        Dictionary<string, KahunaTransactionScript> scripts,
        List<string> history,
        string commandTrim,
        KahunaControlOptions options
    )
    {
        if (!scripts.TryGetValue(commandTrim, out KahunaTransactionScript? script))
        {
            script = connection.LoadTransactionScript(commandTrim);
            scripts.Add(commandTrim, script);
        }

        using CancellationTokenSource cts = new();

        //Console.WriteLine(options.DefaultTimeout);

        cts.CancelAfter(TimeSpan.FromSeconds(options.DefaultTimeout));

        KahunaKeyValueTransactionResult result = await script.Run(cancellationToken: cts.Token);

        switch (result.Type)
        {
            case KeyValueResponseType.Get:
                if (result.Values is not null)
                {
                    if (result.Values.Count == 1)
                    {
                        AnsiConsole.MarkupLine(
                            "r{0} [cyan]{1}[/] {2}ms\n",
                            result.Values[0].Revision,
                            Markup.Escape(GetHumanValue(result.Values[0])),
                            result.TimeElapsedMs
                        );
                    }
                    else
                    {
                        foreach (KahunaKeyValueTransactionResultValue value in result.Values)
                        {
                            if (value.Key is null)
                                AnsiConsole.MarkupLine(
                                    "r{0} [cyan]{1}[/]",
                                    value.Revision >= 0 ? value.Revision : "-",
                                    Markup.Escape(GetHumanValue(value))
                                );
                            else
                            {
                                AnsiConsole.MarkupLine(
                                    "r{0} [lightpink3]{1}[/] [cyan]{2}[/]",
                                    value.Revision >= 0 ? value.Revision : "-",
                                    Markup.Escape(value.Key ?? ""),
                                    Markup.Escape(GetHumanValue(value))
                                );
                            }
                        }

                        AnsiConsole.WriteLine("{0}ms\n", result.TimeElapsedMs);
                    }
                }

                break;

            case KeyValueResponseType.DoesNotExist:
                if (result.Values is not null)
                {
                    foreach (KahunaKeyValueTransactionResultValue value in result.Values)
                        AnsiConsole.MarkupLine("r{0} [yellow]not found[/] {1}ms\n", value.Revision, result.TimeElapsedMs);
                }

                break;

            case KeyValueResponseType.Set:
                if (result.Values is not null)
                {
                    foreach (KahunaKeyValueTransactionResultValue value in result.Values)
                        AnsiConsole.MarkupLine(
                            "r{0} [cyan]set[/] {1}ms\n",
                            value.Revision >= 0 ? value.Revision : "-",
                            result.TimeElapsedMs
                        );
                }
                else
                {
                    AnsiConsole.MarkupLine(
                        "r{0} [cyan]set[/] {1}ms\n",
                        "-",
                        result.TimeElapsedMs
                    );
                }

                break;

            case KeyValueResponseType.NotSet:
                if (result.Values is not null)
                {
                    foreach (KahunaKeyValueTransactionResultValue value in result.Values)
                        AnsiConsole.MarkupLine(
                            "r{0} [yellow]not set[/] {1}ms\n",
                            value.Revision >= 0 ? value.Revision : "-",
                            result.TimeElapsedMs
                        );
                }
                else
                    AnsiConsole.MarkupLine("r{0} [yellow]not set[/] {1}ms\n", 0, result.TimeElapsedMs);

                break;

            case KeyValueResponseType.Deleted:
                if (result.Values is not null)
                {
                    foreach (KahunaKeyValueTransactionResultValue value in result.Values)
                        AnsiConsole.MarkupLine(
                            "r{0} [cyan]deleted[/] {1}ms\n",
                            value.Revision >= 0 ? value.Revision : "-",
                            result.TimeElapsedMs
                        );
                }
                else
                    AnsiConsole.MarkupLine("r{0} [cyan]deleted[/] {1}ms\n", 0, result.TimeElapsedMs);

                break;

            case KeyValueResponseType.Extended:

                if (result.Values is not null)
                {
                    foreach (KahunaKeyValueTransactionResultValue value in result.Values)
                        AnsiConsole.MarkupLine(
                            "r{0} [cyan]extended[/] {1}ms\n",
                            value.Revision >= 0 ? value.Revision : "-",
                            result.TimeElapsedMs
                        );
                }
                else
                    AnsiConsole.MarkupLine("r{0} [yellow]extended[/] {1}ms\n", 0, result.TimeElapsedMs);

                break;

            case KeyValueResponseType.Exists:
                if (result.Values is not null)
                {
                    foreach (KahunaKeyValueTransactionResultValue value in result.Values)
                        AnsiConsole.MarkupLine(
                            "r{0} [cyan]exists[/] {1}ms\n",
                            value.Revision >= 0 ? value.Revision : "-",
                            result.TimeElapsedMs
                        );
                }
                else
                    AnsiConsole.MarkupLine("r{0} [cyan]exists[/] {1}ms\n", 0, result.TimeElapsedMs);

                break;

            case KeyValueResponseType.Locked:
            case KeyValueResponseType.Unlocked:
            case KeyValueResponseType.Prepared:
            case KeyValueResponseType.Committed:
            case KeyValueResponseType.RolledBack:
                AnsiConsole.MarkupLine("[yellow]{0}[/]ms\n", result.Type, result.TimeElapsedMs);
                break;

            case KeyValueResponseType.Errored:
            case KeyValueResponseType.InvalidInput:
            case KeyValueResponseType.MustRetry:
            case KeyValueResponseType.Aborted:
            case KeyValueResponseType.AlreadyLocked:
            default:
                AnsiConsole.MarkupLine("[yellow]{0}[/]ms\n", result.Type, result.TimeElapsedMs);
                ReportFailure();
                break;
        }

        if (result.Type != KeyValueResponseType.Errored && result.Type != KeyValueResponseType.MustRetry)
            history.Add(commandTrim);
    }

    /// <summary>
    /// Loads and executes a script file by reading its contents and running its commands.
    /// This method validates the existence of the script file, reads its contents asynchronously,
    /// and attempts to execute the script commands using the provided `KahunaClient` connection.
    /// </summary>
    /// <param name="connection">An instance of <see cref="KahunaClient"/> used to execute the script commands.</param>
    /// <param name="scripts">A dictionary of available transaction scripts, keyed by their identifiers.</param>
    /// <param name="history">A list of previous commands executed during the session.</param>
    /// <param name="commandTrim">The trimmed command string that contains the script file path.</param>
    /// <returns>A task representing the asynchronous execution of the script.</returns>
    private static async Task LoadAndRunScript(
        KahunaClient connection,
        Dictionary<string, KahunaTransactionScript> scripts,
        List<string> history,
        string commandTrim,
        KahunaControlOptions options
    )
    {
        string[] parts = commandTrim.Split(" ", StringSplitOptions.RemoveEmptyEntries);

        if (!File.Exists(parts[1]))
        {
            AnsiConsole.MarkupLine("[red]File does not exist[/]");
            ReportFailure();
            return;
        }

        string scriptText = await File.ReadAllTextAsync(parts[1]);
        if (string.IsNullOrWhiteSpace(scriptText))
            return;

        try
        {
            AnsiConsole.MarkupLine("[purple]{0}[/]", Markup.Escape(scriptText));

            await RunCommand(connection, scripts, history, scriptText, options);
        }
        catch (Exception ex)
        {
            AnsiConsole.MarkupLine("[red]{0}[/]: {1}\n", Markup.Escape(ex.GetType().Name), Markup.Escape(ex.Message));
            ReportFailure();
        }
    }

    private static string GetHumanValue(KahunaKeyValueTransactionResultValue result)
    {
        if (result.Value is null)
            return "(null)";

        string str = Encoding.UTF8.GetString(result.Value);
        return string.IsNullOrEmpty(str) ? "(empty str)" : str;
    }
}
