using System.Diagnostics;
using System.Net;
using System.Net.Sockets;

namespace Kahuna.Server.Tests;

/// <summary>
/// The exit code of <c>kahuna-cli</c>, which is all that a script reads. These start the real program as a child
/// process with redirected input and output, because the shell acts in another way at a terminal. No test needs a
/// server: they use commands that fail before a connection, or a port that refuses it.
/// </summary>
public sealed class TestControlExitCodes : IDisposable
{
    // A shell that does not see the end of its input never exits, so the wait has a limit.
    private static readonly TimeSpan ExitTimeout = TimeSpan.FromSeconds(60);

    // The shell saves its history in the temporary directory. A directory of the test keeps the history of the user.
    private readonly string tempRoot = Path.Combine(Path.GetTempPath(), "kahuna_cli_exit_codes_" + Guid.NewGuid().ToString("N"));

    public TestControlExitCodes() => Directory.CreateDirectory(tempRoot);

    public void Dispose()
    {
        try { Directory.Delete(tempRoot, recursive: true); } catch { /* best effort */ }
    }

    [Fact]
    public async Task ACommandLineThatDoesNotParse_ExitsWithTheUsageCode()
    {
        ControlRun run = await RunAsync("", "--no-such-flag");

        Assert.Equal(ServerStartFailure.InvalidCommandLineExitCode, run.ExitCode);
    }

    [Theory]
    [InlineData("--help")]
    [InlineData("--version")]
    public async Task TheHelpAndTheVersion_ExitWithZero(string flag)
    {
        ControlRun run = await RunAsync("", flag);

        Assert.Equal(0, run.ExitCode);
    }

    [Fact]
    public async Task AnOptionWithoutItsCompanion_ExitsWithOne()
    {
        ControlRun run = await RunAsync("", "--restore", Guid.NewGuid().ToString());

        Assert.Equal(1, run.ExitCode);
        Assert.Contains("--restore requires --target-dir", run.Output, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ACommandThatCannotReachTheServer_ExitsWithOne()
    {
        ControlRun run = await RunAsync("", "--connection-source", RefusingEndpoint(), "--get", "key");

        Assert.Equal(1, run.ExitCode);
    }

    [Fact]
    public async Task AnEmptyPipe_EndsTheShellWithZero()
    {
        ControlRun run = await RunAsync("", "--connection-source", RefusingEndpoint());

        Assert.Equal(0, run.ExitCode);
        Assert.DoesNotContain("Exception", run.Output, StringComparison.Ordinal);
    }

    [Fact]
    public async Task APipedCommandThatCannotReachTheServer_EndsTheShellWithOne()
    {
        ControlRun run = await RunAsync("get key\n", "--connection-source", RefusingEndpoint());

        Assert.Equal(1, run.ExitCode);
        Assert.Contains("Cannot connect to the server.", run.Output, StringComparison.Ordinal);
    }

    [Fact]
    public async Task APipedCommandThatFails_DoesNotStopTheLaterCommands()
    {
        ControlRun run = await RunAsync(
            "run no-such-file\nupdate-sequence only-a-name\nget-lock never-acquired\n", "--connection-source", RefusingEndpoint());

        Assert.Equal(1, run.ExitCode);
        Assert.Contains("File does not exist", run.Output, StringComparison.Ordinal);
        Assert.Contains("usage: update-sequence <name> <current-value> [increment]", run.Output, StringComparison.Ordinal);
        Assert.Contains("not found", run.Output, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("get-lock never-acquired", 0)]
    [InlineData("unlock never-acquired", 1)]
    [InlineData("extend-lock never-acquired 1000", 1)]
    public async Task ALookupThatFindsNothing_IsNotAFailure_AndAnActionThatDidNotOccurIs(string command, int exitCode)
    {
        ControlRun run = await RunAsync(command + "\nexit\n", "--connection-source", RefusingEndpoint());

        Assert.Equal(exitCode, run.ExitCode);
    }

    private async Task<ControlRun> RunAsync(string input, params string[] arguments)
    {
        ProcessStartInfo info = new("dotnet")
        {
            WorkingDirectory = tempRoot,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false
        };

        info.ArgumentList.Add(ControlPath());
        foreach (string argument in arguments)
            info.ArgumentList.Add(argument);

        // Windows reads TMP, the other systems read TMPDIR.
        info.Environment["TMPDIR"] = tempRoot;
        info.Environment["TMP"] = tempRoot;

        using CancellationTokenSource limit = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        limit.CancelAfter(ExitTimeout);

        using Process process = Process.Start(info)!;

        try
        {
            Task<string> output = process.StandardOutput.ReadToEndAsync(limit.Token);
            Task<string> error = process.StandardError.ReadToEndAsync(limit.Token);

            await process.StandardInput.WriteAsync(input.AsMemory(), limit.Token);
            process.StandardInput.Close();

            await process.WaitForExitAsync(limit.Token);

            return new(process.ExitCode, await output + await error);
        }
        finally
        {
            if (!process.HasExited)
                process.Kill();
        }
    }

    /// <summary>
    /// Where the program is built. It is not referenced, so it is in its own output directory. The path comes from
    /// the path of this assembly, so it follows the configuration of the run.
    /// </summary>
    private static string ControlPath()
    {
        string path = AppContext.BaseDirectory.TrimEnd(Path.DirectorySeparatorChar).Replace(
            Path.DirectorySeparatorChar + "Kahuna.Server.Tests" + Path.DirectorySeparatorChar,
            Path.DirectorySeparatorChar + "Kahuna.Control" + Path.DirectorySeparatorChar,
            StringComparison.Ordinal);

        // The program has one target framework. This suite can run on another one.
        if (Path.GetFileName(path).StartsWith("net", StringComparison.Ordinal))
            path = Path.Combine(Path.GetDirectoryName(path)!, "net10.0");

        return Path.Combine(path, "Kahuna.Control.dll");
    }

    // A port that was free a moment ago refuses the connection.
    private static string RefusingEndpoint()
    {
        using TcpListener listener = new(IPAddress.Loopback, 0);
        listener.Start();
        return $"http://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}";
    }

    private sealed record ControlRun(int ExitCode, string Output);
}
