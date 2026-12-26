using BenchmarkDotNet.Attributes;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Foundatio.Parsers.ElasticQueries;

namespace Foundatio.Parsers.Benchmarks;

[MemoryDiagnoser]
public class ElasticQueryBenchmarks
{
    private readonly ElasticQueryParser _parser = new();
    private readonly string _fieldGroup1000Values = BenchmarkQueries.FieldGroup(1000);
    private readonly string _fieldGroup4000Values = BenchmarkQueries.FieldGroup(4000);
    private readonly string _fieldGroup4000ParenthesizedValues = BenchmarkQueries.FieldGroupWithParenthesizedValues(4000);
    private readonly string _mixedAndOr1000Clauses = BenchmarkQueries.MixedAndOr(1000);
    private readonly string _requiredAndExcluded5000Clauses = BenchmarkQueries.RequiredAndExcluded(5000);
    private readonly string _orNot5000Clauses = BenchmarkQueries.OrNot(5000);

    private readonly Action _buildLongQuery;
    private LargeStackThread _largeStackThread = null!;
    private string _longQuery = null!;
    private Query _longQueryResult = null!;

    public ElasticQueryBenchmarks()
    {
        _buildLongQuery = () => _longQueryResult = _parser.BuildQueryAsync(_longQuery).GetAwaiter().GetResult();
    }

    [GlobalSetup]
    public void Setup() => _largeStackThread = new LargeStackThread();

    [GlobalCleanup]
    public void Cleanup() => _largeStackThread.Dispose();

    [Benchmark]
    public Task<Query> BuildQuery_TypicalQuery() => _parser.BuildQueryAsync(BenchmarkQueries.Typical);

    [Benchmark]
    public Query BuildQuery_FieldGroup1000Values() => BuildLongQuery(_fieldGroup1000Values);

    [Benchmark]
    public Query BuildQuery_FieldGroup4000Values() => BuildLongQuery(_fieldGroup4000Values);

    [Benchmark]
    public Query BuildQuery_FieldGroup4000ParenthesizedValues() => BuildLongQuery(_fieldGroup4000ParenthesizedValues);

    [Benchmark]
    public Query BuildQuery_MixedAndOr1000Clauses() => BuildLongQuery(_mixedAndOr1000Clauses);

    [Benchmark]
    public Query BuildQuery_RequiredAndExcluded5000Clauses() => BuildLongQuery(_requiredAndExcluded5000Clauses);

    [Benchmark]
    public Query BuildQuery_OrNot5000Clauses() => BuildLongQuery(_orNot5000Clauses);

    private Query BuildLongQuery(string query)
    {
        _longQuery = query;
        _largeStackThread.Run(_buildLongQuery);

        return _longQueryResult;
    }
}
