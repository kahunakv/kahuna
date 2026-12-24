
using System.Runtime.CompilerServices;
using Kahuna.Server.Configuration;
using Kahuna.Server.ScriptParser;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// Parser-level tests for the script language. These drive the scanner and parser directly, with no
/// cluster, so they pin down the shape of the tree and the wording of syntax errors rather than the
/// behavior of a running transaction.
/// </summary>
public sealed class TestKeyValueScriptParserSyntax
{
    private readonly ScriptParserProcessor parser;

    public TestKeyValueScriptParserSyntax(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);

        parser = new(new KahunaConfiguration(), loggerFactory.CreateLogger<IKahuna>());
    }

    private static int CountNodes(NodeAst? ast, NodeType nodeType)
    {
        if (ast is null)
            return 0;

        int count = ast.nodeType == nodeType ? 1 : 0;

        count += CountNodes(ast.leftAst, nodeType);
        count += CountNodes(ast.rightAst, nodeType);
        count += CountNodes(ast.extendedOne, nodeType);
        count += CountNodes(ast.extendedTwo, nodeType);
        count += CountNodes(ast.extendedThree, nodeType);
        count += CountNodes(ast.extendedFour, nodeType);

        return count;
    }

    private static NodeAst? FindNode(NodeAst? ast, NodeType nodeType)
    {
        if (ast is null)
            return null;

        if (ast.nodeType == nodeType)
            return ast;

        return FindNode(ast.leftAst, nodeType)
            ?? FindNode(ast.rightAst, nodeType)
            ?? FindNode(ast.extendedOne, nodeType)
            ?? FindNode(ast.extendedTwo, nodeType)
            ?? FindNode(ast.extendedThree, nodeType)
            ?? FindNode(ast.extendedFour, nodeType);
    }

    /// <summary>
    /// The option list reduction used to build its node from the comma token, which carries no subtree, so
    /// every option of a multi-option BEGIN was discarded and the transaction silently ran on defaults.
    /// </summary>
    [Fact]
    public void TestBeginKeepsEveryOption()
    {
        NodeAst one = parser.Parse("BEGIN (timeout=1000) SET a 1 END");
        Assert.Equal(1, CountNodes(one, NodeType.BeginOption));

        NodeAst two = parser.Parse("BEGIN (timeout=1000, locking=optimistic) SET a 1 END");
        Assert.Equal(2, CountNodes(two, NodeType.BeginOption));

        NodeAst three = parser.Parse("BEGIN (timeout=1000, locking=optimistic, autoCommit=true) SET a 1 END");
        Assert.Equal(3, CountNodes(three, NodeType.BeginOption));

        NodeAst seven = parser.Parse(
            "BEGIN (timeout=1000, locking=optimistic, autoCommit=true, asyncRelease=true, admissionWait=50, priority=high, snapshot=1) SET a 1 END");
        Assert.Equal(7, CountNodes(seven, NodeType.BeginOption));
    }

    /// <summary>
    /// A leading minus used to be folded into the numeric literal, so "5-3" lexed as two adjacent numbers
    /// and would not parse at all.
    /// </summary>
    [Fact]
    public void TestSubtractionWithoutSpacesParses()
    {
        NodeAst spaced = parser.Parse("LET x = 5 - 3");
        Assert.NotNull(FindNode(spaced, NodeType.Subtract));

        NodeAst tight = parser.Parse("LET x = 5-3");
        Assert.NotNull(FindNode(tight, NodeType.Subtract));

        NodeAst mixed = parser.Parse("LET x = 5- 3");
        Assert.NotNull(FindNode(mixed, NodeType.Subtract));
    }

    /// <summary>
    /// The grammar had no unary minus at all, so a negative value could only be written as a signed literal
    /// and a negated variable was unparseable.
    /// </summary>
    [Fact]
    public void TestUnaryMinusParses()
    {
        NodeAst literal = parser.Parse("RETURN -5");
        Assert.NotNull(FindNode(literal, NodeType.Negate));

        NodeAst variable = parser.Parse("RETURN -x");
        Assert.NotNull(FindNode(variable, NodeType.Negate));

        NodeAst call = parser.Parse("RETURN -count(x)");
        Assert.NotNull(FindNode(call, NodeType.Negate));

        // Unary minus binds tighter than multiplication, so this is (-2) * 3 and not -(2 * 3).
        NodeAst product = parser.Parse("RETURN -2 * 3");
        NodeAst? mult = FindNode(product, NodeType.Mult);
        Assert.NotNull(mult);
        Assert.Equal(NodeType.Negate, mult.leftAst!.nodeType);
    }

    /// <summary>
    /// Any character that started no pattern used to be dropped without a word, so a stray separator simply
    /// vanished and a typo surfaced as a confusing error somewhere further along.
    /// </summary>
    [Fact]
    public void TestUnknownCharacterIsReported()
    {
        KahunaScriptException semicolon = Assert.Throws<KahunaScriptException>(() => parser.Parse("SET a 1; SET b 2"));
        Assert.Contains("Unexpected character ';'", semicolon.Message, StringComparison.Ordinal);

        KahunaScriptException percent = Assert.Throws<KahunaScriptException>(() => parser.Parse("LET x = 5 % 2"));
        Assert.Contains("Unexpected character '%'", percent.Message, StringComparison.Ordinal);

        // The character is the cause and the syntax error it provokes is the symptom, so the character wins.
        Assert.DoesNotContain("TDIGIT", percent.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Newlines are now matched by a rule of their own rather than by the discard path that swallowed every
    /// unknown character, so a multi-line script must still parse and still report true line numbers.
    /// </summary>
    [Fact]
    public void TestMultiLineScriptStillParses()
    {
        NodeAst ast = parser.Parse("SET a 1\nSET b 2\nGET a");
        Assert.Equal(2, CountNodes(ast, NodeType.Set));

        NodeAst withCarriageReturns = parser.Parse("SET a 1\r\nSET b 2\r\nGET a");
        Assert.Equal(2, CountNodes(withCarriageReturns, NodeType.Set));

        KahunaScriptException error = Assert.Throws<KahunaScriptException>(() => parser.Parse("SET a 1\nSET b 2\nLET x = %"));
        Assert.Equal(3, error.Line);
    }

    /// <summary>
    /// The scanner has always accepted a hexadecimal literal; only evaluation rejected it.
    /// </summary>
    [Fact]
    public void TestHexLiteralParses()
    {
        NodeAst ast = parser.Parse("RETURN 0x1A");
        NodeAst? literal = FindNode(ast, NodeType.IntegerType);

        Assert.NotNull(literal);
        Assert.Equal("0x1A", literal.yytext);
    }

    /// <summary>
    /// A quoted string literal may hold raw line breaks, and the lines after it still report their own
    /// line numbers. A backtick identifier stays on one line, and an unclosed literal is still an error.
    /// </summary>
    [Fact]
    public void TestStringLiteralSpansLines()
    {
        NodeAst single = parser.Parse("BEGIN\n  SET x 'p1\n '\n  SET p 'xxx'\nEND");
        Assert.Equal(2, CountNodes(single, NodeType.Set));

        NodeAst? multiLine = FindNode(single, NodeType.StringType);
        Assert.NotNull(multiLine);
        Assert.Equal("p1\n ", multiLine.yytext);

        NodeAst? doubleQuoted = FindNode(parser.Parse("RETURN \"a\r\nb\""), NodeType.StringType);
        Assert.NotNull(doubleQuoted);
        Assert.Equal("a\r\nb", doubleQuoted.yytext);

        KahunaScriptException afterString = Assert.Throws<KahunaScriptException>(() => parser.Parse("SET x 'a\nb'\nSET y %"));
        Assert.Contains("at line 3", afterString.Message, StringComparison.Ordinal);

        Assert.Throws<KahunaScriptException>(() => parser.Parse("SET `a\nb` 1"));
        Assert.Throws<KahunaScriptException>(() => parser.Parse("SET x 'a\nSET y 1"));
    }

    private static void CollectIdentifiers(NodeAst? ast, List<string> names)
    {
        if (ast is null)
            return;

        if (ast.nodeType == NodeType.Identifier)
            names.Add(ast.yytext!);

        CollectIdentifiers(ast.leftAst, names);
        CollectIdentifiers(ast.rightAst, names);
        CollectIdentifiers(ast.extendedOne, names);
        CollectIdentifiers(ast.extendedTwo, names);
        CollectIdentifiers(ast.extendedThree, names);
        CollectIdentifiers(ast.extendedFour, names);
    }

    /// <summary>
    /// A backtick identifier ends at its own closing backtick, also when the line holds more of them. The scanner
    /// took everything up to the last backtick of the line as one name, so a script wrote one key with the text of
    /// the statements in its name and answered success.
    /// </summary>
    [Theory]
    [InlineData("SET `k/a` 1 SET `k/b` 2", NodeType.Set)]
    [InlineData("SET `k/a` \"x\" SET `k/b` \"y\"", NodeType.Set)]
    [InlineData("SET `k/a` 'x' SET `k/b` 'y'", NodeType.Set)]
    [InlineData("SET `k/a` @v SET `k/b` @v", NodeType.Set)]
    [InlineData("ESET `k/a` 1 ESET `k/b` 2", NodeType.Eset)]
    [InlineData("DELETE `k/a` DELETE `k/b`", NodeType.Delete)]
    [InlineData("EDELETE `k/a` EDELETE `k/b`", NodeType.Edelete)]
    [InlineData("EXTEND `k/a` 1000 EXTEND `k/b` 1000", NodeType.Extend)]
    [InlineData("GET `k/a` GET `k/b`", NodeType.Get)]
    [InlineData("EXISTS `k/a` EXISTS `k/b`", NodeType.Exists)]
    [InlineData("GET BY BUCKET `k/a` GET BY BUCKET `k/b`", NodeType.GetByBucket)]
    public void TestBacktickIdentifiersOnOneLineAreSeparate(string script, NodeType statement)
    {
        NodeAst ast = parser.Parse(script);

        List<string> names = [];
        CollectIdentifiers(ast, names);

        Assert.Equal(["k/a", "k/b"], names);
        Assert.Equal(2, CountNodes(ast, statement));
    }

    /// <summary>
    /// A backtick inside a backtick identifier is written with a backslash, and so is a single quote.
    /// </summary>
    [Theory]
    [InlineData(@"GET `a\`b`", "a`b")]
    [InlineData(@"GET `\``", "`")]
    [InlineData(@"GET `a\\`", @"a\")]
    [InlineData(@"GET `it\'s`", "it's")]
    [InlineData("GET `say \"hi\"`", "say \"hi\"")]
    public void TestBacktickIdentifierEscapes(string script, string expected)
    {
        List<string> names = [];
        CollectIdentifiers(parser.Parse(script), names);

        Assert.Equal([expected], names);
    }

    /// <summary>A raw backtick ends the name, so the rest of the text is an error and not a part of the name.</summary>
    [Theory]
    [InlineData("GET `a`b`")]
    [InlineData("GET `a`b`c`")]
    [InlineData("GET `a")]
    [InlineData("SET `a` 1 SET `b 2")]
    public void TestRawBacktickInsideAnIdentifierIsRejected(string script)
    {
        Assert.Throws<KahunaScriptException>(() => parser.Parse(script));
    }

    /// <summary>
    /// A SWITCH keeps every CASE, every value of a multi-value CASE, and the ELSE body, in source order.
    /// </summary>
    [Fact]
    public void TestSwitchParses()
    {
        NodeAst ast = parser.Parse("""
            SWITCH x
              CASE 1 THEN RETURN 'one'
              CASE 2, 3, 4 THEN RETURN 'few'
              ELSE RETURN 'many'
            END
            """);

        NodeAst? switchNode = FindNode(ast, NodeType.Switch);
        Assert.NotNull(switchNode);
        Assert.Equal(NodeType.Identifier, switchNode.leftAst!.nodeType);
        Assert.NotNull(switchNode.extendedOne);

        Assert.Equal(2, CountNodes(ast, NodeType.SwitchCase));
        Assert.Equal(1, CountNodes(ast, NodeType.SwitchCaseList));
        Assert.Equal(2, CountNodes(ast, NodeType.SwitchValueList));
        Assert.Equal(3, CountNodes(ast, NodeType.Return));

        // The CASE list is a left-leaning spine, so the first CASE is the left child and the second the right.
        NodeAst cases = switchNode.rightAst!;
        Assert.Equal(NodeType.SwitchCase, cases.leftAst!.nodeType);
        Assert.Equal("1", cases.leftAst.leftAst!.yytext);
        Assert.Equal(NodeType.SwitchValueList, cases.rightAst!.leftAst!.nodeType);

        // No ELSE, lower case, a single CASE, an expression as the subject and as a value.
        NodeAst bare = parser.Parse("switch count(items) + 1 case n * 2 then let r = 1 end");
        NodeAst? bareSwitch = FindNode(bare, NodeType.Switch);
        Assert.NotNull(bareSwitch);
        Assert.Null(bareSwitch.extendedOne);
        Assert.Equal(NodeType.Add, bareSwitch.leftAst!.nodeType);
        Assert.Equal(NodeType.SwitchCase, bareSwitch.rightAst!.nodeType);
        Assert.Equal(NodeType.Mult, bareSwitch.rightAst.leftAst!.nodeType);
    }

    /// <summary>
    /// A SWITCH needs at least one CASE, every CASE needs THEN and a body, and CASE has no meaning on its own.
    /// </summary>
    [Theory]
    [InlineData("SWITCH x END")]
    [InlineData("SWITCH x ELSE RETURN 1 END")]
    [InlineData("SWITCH x CASE 1 RETURN 1 END")]
    [InlineData("SWITCH x CASE 1 THEN END")]
    [InlineData("SWITCH x CASE THEN RETURN 1 END")]
    [InlineData("SWITCH x CASE 1, THEN RETURN 1 END")]
    [InlineData("SWITCH x CASE 1 THEN RETURN 1")]
    [InlineData("SWITCH x CASE 1 THEN RETURN 1 ELSE RETURN 2 CASE 3 THEN RETURN 3 END")]
    [InlineData("CASE 1 THEN RETURN 1 END")]
    public void TestMalformedSwitchIsRejected(string script)
    {
        Assert.Throws<KahunaScriptException>(() => parser.Parse(script));
    }

    /// <summary>
    /// The processor reuses pooled parser instances, so a parse must not leave anything from an earlier parse
    /// reachable from the parser. The parser stacks were never cleared, and each parse left the root of its
    /// tree on them, so a pooled parser kept every tree it had built for as long as the process ran.
    /// </summary>
    [Fact]
    public void TestPooledParserDoesNotKeepEarlierTrees()
    {
        WeakReference first = ParseAndKeepWeakReference("LET x = 1\nRETURN x");

        // The pool hands the same instance back when one caller parses at a time, so these parses run on the
        // parser that built the first tree.
        for (int i = 0; i < 3; i++)
            parser.Parse("RETURN 2");

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        Assert.False(first.IsAlive);
    }

    /// <summary>
    /// Parses in a frame of its own, so the calling test holds no strong reference to the tree.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private WeakReference ParseAndKeepWeakReference(string script)
    {
        return new(parser.Parse(script));
    }
}
