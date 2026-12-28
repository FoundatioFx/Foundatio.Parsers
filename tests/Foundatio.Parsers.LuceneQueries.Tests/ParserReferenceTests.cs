using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Encodings.Web;
using System.Text.Json;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Tests.Reference;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Pegasus.Common;
using Xunit;

namespace Foundatio.Parsers.LuceneQueries.Tests;

/// <summary>
/// Compares <see cref="LuceneQueryParser"/> with <see cref="ReferenceLuceneQueryParser"/>, the grammar it was generated
/// from before any change to how it parses. Every way of parsing has to give the same tree or the same error.
/// </summary>
[Trait("TestType", "Unit")]
public class ParserReferenceTests : TestWithLoggingBase
{
    private const int QueriesPerSeed = 3000;

    // The reference grammar calls itself for every clause and every nested group. In a debug build about 490 nested
    // groups overflow a 1 MB stack, which ends the test run, so longer strings are left out.
    private const int MaxStringLength = 200;
    private const string FileName = "query.txt";

    private static readonly JsonSerializerOptions _readableJson = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    private readonly LuceneQueryParser _parser = new();
    private readonly ReferenceLuceneQueryParser _reference = new();
    private int _validCount;
    private int _invalidCount;

    public ParserReferenceTests(ITestOutputHelper output) : base(output) { }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void Parse_WithRandomQueries_MatchesReferenceGrammar(int seed)
    {
        // Arrange
        var generator = new QueryGenerator(seed);

        // Act & Assert
        for (int index = 0; index < QueriesPerSeed; index++)
            AssertMatchesReference(generator.Next(), $"seed {seed}, query {index}");

        LogCounts();
    }

    [Fact]
    public void Parse_WithEdgeCaseQueries_MatchesReferenceGrammar()
    {
        // Act & Assert
        foreach (string query in QueryGenerator.EdgeCases)
            AssertMatchesReference(query, "edge case");

        LogCounts();
    }

    [Fact]
    public void Parse_WithNullQuery_MatchesReferenceGrammar()
    {
        // Act & Assert
        AssertMatchesReference(null, "null query");
    }

    [Fact]
    public void Parse_WithEveryStringInTheTests_MatchesReferenceGrammar()
    {
        // Arrange
        var strings = AssemblyStrings.Find(typeof(ParserReferenceTests).Assembly).Where(text => text.Length <= MaxStringLength).ToList();

        // Act & Assert
        Assert.Contains("hey/now", strings);
        Assert.Contains("NOT (dog parrot)", strings);
        foreach (string query in strings)
            AssertMatchesReference(query, "string from the tests");

        LogCounts();
    }

    private void AssertMatchesReference(string? query, string origin)
    {
        string expected = ParseDescriber.Describe(query, () => _reference.Parse(query));
        AssertSame(expected, ParseDescriber.Describe(query, () => _parser.Parse(query!)), "Parse(query)", query, origin);
        AssertSame(expected, ParseDescriber.Describe(query, () => ParseAsync(query)), "ParseAsync(query)", query, origin);

        string expectedWithElements = ParseDescriber.Describe(query, (out IList<LexicalElement> elements) => _reference.Parse(query, FileName, out elements));
        string actualWithElements = ParseDescriber.Describe(query, (out IList<LexicalElement> elements) => _parser.Parse(query, FileName, out elements));
        AssertSame(expectedWithElements, actualWithElements, "Parse(query, fileName, out lexicalElements)", query, origin);

        if (expected.StartsWith(nameof(GroupNode), StringComparison.Ordinal))
            _validCount++;
        else
            _invalidCount++;
    }

    private IQueryNode? ParseAsync(string? query)
    {
        var task = _parser.ParseAsync(query!);
        Assert.True(task.IsCompletedSuccessfully, "ParseAsync has to finish, or throw, before it returns.");

        return task.Result;
    }

    private static void AssertSame(string expected, string actual, string call, string? query, string origin)
    {
        if (String.Equals(expected, actual, StringComparison.Ordinal))
            return;

        int index = 0;
        while (index < expected.Length && index < actual.Length && expected[index] == actual[index])
            index++;

        Assert.Fail($"""
            {call} differs from the reference grammar ({origin}).
            Query:     {JsonSerializer.Serialize(query, _readableJson)}
            Reference: {expected}
            Actual:    {actual}
            They differ from character {index}: "{expected[index..]}" in the reference, "{actual[index..]}" in the actual result.
            """);
    }

    private void LogCounts()
    {
        _logger.LogInformation("Compared {Total} queries: {Valid} valid, {Invalid} invalid", _validCount + _invalidCount, _validCount, _invalidCount);
    }
}
