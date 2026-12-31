using RadLine;
using Spectre.Console;

namespace Kahuna.Server.Tests;

/// <summary>
/// The line editor of the command-line shell polls the terminal for keys. A closed terminal reports that a key is
/// always available and returns an empty one for each read, so the editor must recognize that key as the end of the
/// input. Otherwise it reads without end and uses a whole processor.
/// </summary>
public sealed class TestLineEditorInput
{
    // What the .NET console returns for a read from a closed terminal: a control character with no key code.
    private static readonly ConsoleKeyInfo ClosedTerminal = new('\u0004', default, false, false, false);

    private static readonly ConsoleKeyInfo Enter = new('\r', ConsoleKey.Enter, false, false, false);

    [Fact]
    public async Task ClosedTerminal_EndsTheRead()
    {
        KeySource source = new([], closes: true);

        Assert.Null(await NewEditor(source).ReadLine(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task ClosedTerminal_EndsTheReadOfAnUnfinishedLine()
    {
        // The end of the input arrives while the editor drains the keys of a burst.
        KeySource source = new([Letter('g'), Letter('e'), Letter('t')], closes: true);

        Assert.Null(await NewEditor(source).ReadLine(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task ClosedTerminal_EndsEachLaterRead()
    {
        LineEditor editor = NewEditor(new([], closes: true));

        Assert.Null(await editor.ReadLine(TestContext.Current.CancellationToken));
        Assert.Null(await editor.ReadLine(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task ControlKeysWithAKeyCode_DoNotEndTheRead()
    {
        ConsoleKeyInfo controlD = new('\u0004', ConsoleKey.D, false, false, control: true);
        ConsoleKeyInfo controlSpace = new('\0', ConsoleKey.D2, false, false, control: true);

        KeySource source = new([controlD, controlSpace, Letter('a'), Enter], closes: false);

        Assert.Equal("a", await NewEditor(source).ReadLine(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task IdlePrompt_PollsLessOften()
    {
        KeySource source = new([], closes: false);
        using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        stop.CancelAfter(TimeSpan.FromSeconds(3));

        try
        {
            Assert.Null(await NewEditor(source).ReadLine(stop.Token));
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            // The cancellation arrived during a wait between two looks.
        }

        // One look each 5 ms would give up to 600. A slow machine only lowers the count.
        Assert.InRange(source.Polls, 1, 300);
    }

    private static ConsoleKeyInfo Letter(char letter) =>
        new(letter, (ConsoleKey)char.ToUpperInvariant(letter), false, false, false);

    private static LineEditor NewEditor(KeySource source)
    {
        IAnsiConsole console = AnsiConsole.Create(new AnsiConsoleSettings
        {
            Ansi = AnsiSupport.Yes,
            Interactive = InteractionSupport.Yes,
            Out = new AnsiConsoleOutput(new StringWriter())
        });

        return new(console, source) { MultiLine = true };
    }

    /// <summary>
    /// Gives the keys in order. After the last key it acts as a closed terminal, or as an open terminal where nobody
    /// types.
    /// </summary>
    private sealed class KeySource(ConsoleKeyInfo[] keys, bool closes) : IInputSource
    {
        // Far more than any test needs, so an endless read fails the test and does not fill the memory.
        private const int MaxReads = 10_000;

        private int reads;

        public int Polls { get; private set; }

        public bool ByPassProcessing => false;

        public bool IsKeyAvailable()
        {
            Polls++;
            return closes || reads < keys.Length;
        }

        public ConsoleKeyInfo ReadKey()
        {
            if (reads >= MaxReads)
                throw new InvalidOperationException("The editor reads a closed terminal without end.");

            int index = reads++;
            return index < keys.Length ? keys[index] : ClosedTerminal;
        }
    }
}
