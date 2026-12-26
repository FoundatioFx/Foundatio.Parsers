using BenchmarkDotNet.Attributes;
using Foundatio.Parsers.LuceneQueries;
using Foundatio.Parsers.LuceneQueries.Nodes;

namespace Foundatio.Parsers.Benchmarks;

[MemoryDiagnoser]
public class ParseBenchmarks
{
    private readonly LuceneQueryParser _parser = new();

    [Benchmark]
    public Task<IQueryNode?> ParseAsync_TypicalQuery() => _parser.ParseAsync(BenchmarkQueries.Typical);

    [Benchmark]
    public IQueryNode Parse_TypicalQuery() => _parser.Parse(BenchmarkQueries.Typical);
}
