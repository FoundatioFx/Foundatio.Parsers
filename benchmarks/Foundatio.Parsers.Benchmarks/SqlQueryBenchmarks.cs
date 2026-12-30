using BenchmarkDotNet.Attributes;
using Foundatio.Parsers.SqlQueries;
using Foundatio.Parsers.SqlQueries.Visitors;

namespace Foundatio.Parsers.Benchmarks;

[MemoryDiagnoser]
public class SqlQueryBenchmarks
{
    private readonly SqlQueryParser _parser = new();
    private readonly string _orList200Clauses = BenchmarkQueries.OrList(200);

    [Benchmark]
    public Task<string> ToDynamicLinq_TypicalQuery() => _parser.ToDynamicLinqAsync(BenchmarkQueries.Typical, CreateContext());

    [Benchmark]
    public Task<string> ToDynamicLinq_OrList200Clauses() => _parser.ToDynamicLinqAsync(_orList200Clauses, CreateContext());

    private static SqlQueryVisitorContext CreateContext()
    {
        return new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo { Name = "id", FullName = "id", IsNumber = true },
                new EntityFieldInfo { Name = "type", FullName = "type" },
                new EntityFieldInfo { Name = "status", FullName = "status" },
                new EntityFieldInfo { Name = "date", FullName = "date", IsDate = true },
                new EntityFieldInfo { Name = "tag", FullName = "tag" }
            ]
        };
    }
}
