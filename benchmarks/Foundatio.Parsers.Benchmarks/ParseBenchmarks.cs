using BenchmarkDotNet.Attributes;
using Foundatio.Parsers.LuceneQueries;
using Foundatio.Parsers.LuceneQueries.Nodes;

namespace Foundatio.Parsers.Benchmarks;

[MemoryDiagnoser]
public class ParseBenchmarks
{
    private readonly LuceneQueryParser _parser = new();
    private readonly string _fieldGroup1000Values = BenchmarkQueries.FieldGroup(1000);
    private readonly string _nestedGroups20Levels = BenchmarkQueries.NestedGroups(20);

    [Benchmark]
    public Task<IQueryNode?> ParseAsync_SingleTerm() => _parser.ParseAsync(BenchmarkQueries.SingleTerm);

    [Benchmark]
    public IQueryNode Parse_SingleTerm() => _parser.Parse(BenchmarkQueries.SingleTerm);

    [Benchmark]
    public Task<IQueryNode?> ParseAsync_TypicalQuery() => _parser.ParseAsync(BenchmarkQueries.Typical);

    [Benchmark]
    public IQueryNode Parse_TypicalQuery() => _parser.Parse(BenchmarkQueries.Typical);

    [Benchmark]
    public Task<IQueryNode?> ParseAsync_TrailingOperator() => _parser.ParseAsync(BenchmarkQueries.TrailingOperator);

    [Benchmark]
    public IQueryNode Parse_TrailingOperator() => _parser.Parse(BenchmarkQueries.TrailingOperator);

    [Benchmark]
    public Task<IQueryNode?> ParseAsync_NestedGroups20Levels() => _parser.ParseAsync(_nestedGroups20Levels);

    [Benchmark]
    public IQueryNode Parse_NestedGroups20Levels() => _parser.Parse(_nestedGroups20Levels);

    [Benchmark]
    public Task<IQueryNode?> ParseAsync_FieldGroup1000Values() => _parser.ParseAsync(_fieldGroup1000Values);

    [Benchmark]
    public IQueryNode Parse_FieldGroup1000Values() => _parser.Parse(_fieldGroup1000Values);

    [Benchmark]
    public FormatException? ParseAsync_InvalidQuery()
    {
        try
        {
            _parser.ParseAsync(BenchmarkQueries.MissingClosingParenthesis).GetAwaiter().GetResult();
            return null;
        }
        catch (FormatException ex)
        {
            return ex;
        }
    }

    [Benchmark]
    public FormatException? Parse_InvalidQuery()
    {
        try
        {
            _parser.Parse(BenchmarkQueries.MissingClosingParenthesis);
            return null;
        }
        catch (FormatException ex)
        {
            return ex;
        }
    }
}
