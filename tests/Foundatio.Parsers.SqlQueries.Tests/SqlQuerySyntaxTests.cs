using System;
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations;
using System.Linq;
using System.Linq.Dynamic.Core;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Parsers.SqlQueries.Extensions;
using Foundatio.Parsers.SqlQueries.Visitors;
using Foundatio.Parsers.Tests;
using Foundatio.Xunit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Parsers.SqlQueries.Tests;

public class SqlQuerySyntaxTests : TestWithLoggingBase
{
    public SqlQuerySyntaxTests(ITestOutputHelper output) : base(output)
    {
        Log.DefaultLogLevel = LogLevel.Trace;
    }

    [Theory]
    [InlineData("FullName:jo?n", "jo_n")]
    [InlineData("FullName:jo*n", "jo%n")]
    [InlineData("FullName:*ohn", "%ohn")]
    [InlineData("FullName:jo?n*", "jo_n%")]
    public async Task ToDynamicLinqAsync_WithAdvancedWildcard_TranslatesToSqlLike(string query, string expectedPattern)
    {
        // Arrange
        using var db = CreateContext();
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log));

        // Act
        string predicate = await parser.ToDynamicLinqAsync(query, parser.GetContext(db.Employees.EntityType));
        string sql = db.Employees.Where(parser.ParsingConfig, predicate).ToQueryString();

        // Assert
        Assert.Contains(" LIKE ", sql, StringComparison.OrdinalIgnoreCase);
        Assert.Contains(expectedPattern, sql, StringComparison.Ordinal);
        Assert.Contains(" ESCAPE ", sql, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task ToDynamicLinqAsync_WithAliasedInclude_TranslatesAdvancedWildcard()
    {
        // Arrange
        using var db = CreateContext();
        var parser = new SqlQueryParser(c => c.SetLoggerFactory(Log)
            .UseFieldMap(new Dictionary<string, string> { ["name"] = "FullName" })
            .UseIncludes(new Dictionary<string, string> { ["find"] = "name:jo?n" }));

        var context = parser.GetContext(db.Employees.EntityType);
        context.ValidationOptions!.AllowedFields.Add("name");

        // Act
        string predicate = await parser.ToDynamicLinqAsync("@include:find", context);
        string sql = db.Employees.Where(parser.ParsingConfig, predicate).ToQueryString();

        // Assert
        Assert.Contains(" LIKE ", sql, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("jo_n", sql, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ToDynamicLinqAsync_WithDefaultAndNavigationFields_TranslatesAdvancedWildcard()
    {
        // Arrange
        using var db = CreateContext();
        var parser = new SqlQueryParser(c => c.SetLoggerFactory(Log).SetDefaultFields(["FullName", "Title"]));

        // Act
        string defaultPredicate = await parser.ToDynamicLinqAsync("jo?n", parser.GetContext(db.Employees.EntityType));
        string defaultSql = db.Employees.Where(parser.ParsingConfig, defaultPredicate).ToQueryString();
        string navigationPredicate = await parser.ToDynamicLinqAsync("CurrentCompany.Name:jo?n", parser.GetContext(db.Employees.EntityType));
        string navigationSql = db.Employees.Where(parser.ParsingConfig, navigationPredicate).ToQueryString();

        // Assert
        Assert.Equal(2, defaultSql.Split(" LIKE ").Length - 1);
        Assert.Contains("jo_n", defaultSql, StringComparison.Ordinal);
        Assert.Contains(" LIKE ", navigationSql, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("jo_n", navigationSql, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ToDynamicLinqAsync_WithExcludedDefaultFields_TranslatesNegatedWildcard()
    {
        // Arrange
        using var db = CreateContext();
        var parser = new SqlQueryParser(configuration => configuration
            .SetLoggerFactory(Log)
            .SetDefaultFields(["FullName", "Title"]));

        // Act
        string predicate = await parser.ToDynamicLinqAsync("-jo?n*", parser.GetContext(db.Employees.EntityType));
        string sql = db.Employees.Where(parser.ParsingConfig, predicate).ToQueryString();

        // Assert
        Assert.StartsWith("!(", predicate);
        Assert.DoesNotContain("!((", predicate, StringComparison.Ordinal);
        Assert.Equal(2, sql.Split(" LIKE ").Length - 1);
        Assert.Contains("NOT", sql, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData(@"jo\*n", "jo*n")]
    [InlineData(@"jo\?n", "jo?n")]
    public async Task ToDynamicLinqAsync_WithEscapedDefaultFieldWildcard_PreservesLiteralCharacter(string query, string expectedTerm)
    {
        // Arrange
        using var db = CreateContext();
        var parser = new SqlQueryParser(configuration => configuration
            .SetLoggerFactory(Log)
            .SetDefaultFields(["FullName"]));

        // Act
        string predicate = await parser.ToDynamicLinqAsync(query, parser.GetContext(db.Employees.EntityType));

        // Assert
        Assert.Equal($"((FullName.StartsWith(\"{expectedTerm}\")))", predicate);
    }

    [Theory]
    [InlineData(@"FullName:jo\*n", "jo*n")]
    [InlineData(@"FullName:jo\?n", "jo?n")]
    [InlineData("FullName:\"jo*n\"", "jo*n")]
    public async Task ToDynamicLinqAsync_WithEscapedOrQuotedWildcard_KeepsLiteralValue(string query, string expectedValue)
    {
        // Arrange
        using var db = CreateContext();
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log));

        // Act
        string predicate = await parser.ToDynamicLinqAsync(query, parser.GetContext(db.Employees.EntityType));
        string sql = db.Employees.Where(parser.ParsingConfig, predicate).ToQueryString();

        // Assert
        Assert.DoesNotContain(" LIKE ", sql, StringComparison.OrdinalIgnoreCase);
        Assert.Contains(expectedValue, sql, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ToDynamicLinqAsync_WithManualFieldMetadata_PreservesPrefixSearch()
    {
        // Arrange
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log));
        var context = new SqlQueryVisitorContext
        {
            Fields = [new EntityFieldInfo { Name = "FullName", FullName = "name" }]
        };

        // Act
        string predicate = await parser.ToDynamicLinqAsync("name:Jo*", context);

        // Assert
        Assert.Equal("FullName.StartsWith(\"Jo\")", predicate);
    }

    [Fact]
    public async Task ToDynamicLinqAsync_WithSqlLikeCharacters_EscapesLiteralCharacters()
    {
        // Arrange
        using var db = CreateContext();
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log));

        // Act
        string predicate = await parser.ToDynamicLinqAsync("FullName:jo%_?", parser.GetContext(db.Employees.EntityType));
        string sql = db.Employees.Where(parser.ParsingConfig, predicate).ToQueryString();

        // Assert
        Assert.Contains("LIKE", sql, StringComparison.OrdinalIgnoreCase);
        Assert.Contains(@"jo\%\__", sql, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ValidateAsync_WithAdvancedWildcardOnFullTextField_ReturnsError()
    {
        // Arrange
        using var db = CreateContext();
        var parser = new SqlQueryParser(c => c.SetLoggerFactory(Log).SetFullTextFields(["FullName"]));

        // Act
        var result = await parser.ValidateAsync("FullName:jo?n", parser.GetContext(db.Employees.EntityType));

        // Assert
        Assert.False(result.IsValid);
        Assert.Contains("wildcard", result.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task ValidateAsync_WithAdvancedWildcardWithoutMappedType_ReturnsError()
    {
        // Arrange
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log));
        var context = new SqlQueryVisitorContext
        {
            Fields = [new EntityFieldInfo { Name = "FullName", FullName = "name" }]
        };

        // Act
        var validation = await parser.ValidateAsync("name:Jo?n", context);

        // Assert
        Assert.False(validation.IsValid);
        Assert.Contains("mapped string field", validation.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData("FullName:/jo.*/", "regex")]
    [InlineData("FullName:john~1", "fuzzy")]
    [InlineData("FullName:\"John Smith\"~2", "proximity")]
    [InlineData("FullName:john^2", "boost")]
    [InlineData("(FullName:john)^2", "boost")]
    [InlineData("Salary:[1 TO 5]^2", "boost")]
    [InlineData("Salary:1?0", "wildcard")]
    [InlineData("Salary:1*", "wildcard")]
    public async Task ValidateAsync_WithUnsupportedSqlSyntax_ReturnsErrorBeforeGeneration(string query, string kind)
    {
        // Arrange
        using var db = CreateContext();
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log));

        // Act
        var result = await parser.ValidateAsync(query, parser.GetContext(db.Employees.EntityType));
        var error = await Assert.ThrowsAsync<ValidationException>(() =>
            parser.ToDynamicLinqAsync(query, parser.GetContext(db.Employees.EntityType)));

        // Assert
        Assert.False(result.IsValid);
        Assert.Contains(kind, result.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains(kind, error.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData(" OR ")]
    [InlineData(" AND ")]
    public Task ToDynamicLinqAsync_WithLongClauseList_TranslatesEveryClause(string separator)
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            const int clauseCount = 5000;
            using var db = CreateContext();
            var parser = new SqlQueryParser(c => c.SetLoggerFactory(Log));
            string query = String.Join(separator, Enumerable.Range(0, clauseCount).Select(i => $"FullName:v{i}*"));

            // Act
            string predicate = await parser.ToDynamicLinqAsync(query, parser.GetContext(db.Employees.EntityType));
            string sql = db.Employees.Where(parser.ParsingConfig, predicate).ToQueryString();

            // Assert
            Assert.Equal(clauseCount, sql.Split(" LIKE ").Length - 1);
        });
    }

    [Fact]
    public Task ToDynamicLinqAsync_WithRequiredClauseInLongList_ReturnsOnlyTheRequiredClause()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            var parser = new SqlQueryParser(c => c.SetLoggerFactory(Log));
            string query = String.Join(" OR ", Enumerable.Range(0, 20_000).Select(i => $"Salary:{i}")) + " OR +Salary:1";

            // Act
            string predicate = await parser.ToDynamicLinqAsync(query, CreateSalaryContext());

            // Assert
            Assert.Equal("Salary = 1", predicate);
        });
    }

    [Theory]
    [InlineData(SqlSearchOperator.Contains)]
    [InlineData(SqlSearchOperator.StartsWith)]
    public Task ToDynamicLinqAsync_WithLongPhrase_TranslatesEveryToken(SqlSearchOperator searchOperator)
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            const int tokenCount = 5000;
            using var db = CreateContext();
            var parser = new SqlQueryParser(c => c.SetLoggerFactory(Log)
                .SetDefaultFields(["FullName"], searchOperator)
                .SetSearchTokenizer(term => term.Tokens = term.Term.Split(' ').ToList()));
            string query = $"\"{String.Join(' ', Enumerable.Range(0, tokenCount).Select(i => $"v{i}"))}\"";

            // Act
            string predicate = await parser.ToDynamicLinqAsync(query, parser.GetContext(db.Employees.EntityType));
            string sql = db.Employees.Where(parser.ParsingConfig, predicate).ToQueryString();

            // Assert
            Assert.Equal(tokenCount, sql.Split(" LIKE ").Length - 1);
        });
    }

    [Theory]
    [InlineData(" OR ")]
    [InlineData(" AND ")]
    public async Task ToDynamicLinqAsync_WithLongClauseList_KeepsTheSameSql(string separator)
    {
        // Arrange
        using var db = CreateContext();
        var parser = new SqlQueryParser(c => c.SetLoggerFactory(Log));
        string[] clauses = ["FullName:a*", "NOT CurrentCompanyId:1", "_missing_:CurrentCompanyId", "Salary:[1 TO 5]", "Companies.Name:b"];
        string[] expectedClauses = ["FullName.StartsWith(\"a\")", "!(CurrentCompanyId = 1)", "CurrentCompanyId == null", "(Salary >= 1 AND Salary <= 5)", "Companies.Any(Name = \"b\")"];
        string shortQuery = String.Join(separator, Enumerable.Repeat(clauses, 10).SelectMany(c => c));
        string longQuery = String.Join(separator, Enumerable.Repeat(clauses, 30).SelectMany(c => c));
        string shortPredicate = String.Join(separator, Enumerable.Repeat(expectedClauses, 10).SelectMany(c => c));
        string longPredicate = String.Join(separator, Enumerable.Repeat(expectedClauses, 30).SelectMany(c => c));

        // Act
        string shortResult = await parser.ToDynamicLinqAsync(shortQuery, parser.GetContext(db.Employees.EntityType));
        string longResult = await parser.ToDynamicLinqAsync(longQuery, parser.GetContext(db.Employees.EntityType));

        // Assert
        Assert.Equal(shortPredicate, shortResult);
        Assert.NotEqual(longPredicate, longResult);
        Assert.Equal(
            db.Employees.Where(parser.ParsingConfig, longPredicate).ToQueryString(),
            db.Employees.Where(parser.ParsingConfig, longResult).ToQueryString());
    }

    [Fact]
    public Task ToDynamicLinqAsync_WithLongListsInNestedGroups_TranslatesEveryClause()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            const int groupCount = 10;
            const int listCount = 49;
            using var db = CreateContext();
            var parser = new SqlQueryParser(c => c.SetLoggerFactory(Log));
            string list = String.Join(" OR ", Enumerable.Range(0, listCount).Select(i => $"FullName:v{i}*"));
            string query = String.Concat(Enumerable.Repeat("((", groupCount)) + "Salary:1"
                + String.Concat(Enumerable.Repeat($" OR {list}) AND Salary:1)", groupCount));

            // Act
            string predicate = await parser.ToDynamicLinqAsync(query, parser.GetContext(db.Employees.EntityType));
            string sql = db.Employees.Where(parser.ParsingConfig, predicate).ToQueryString();

            // Assert
            Assert.Equal(listCount * groupCount, sql.Split(" LIKE ").Length - 1);
        });
    }

    [Theory]
    [InlineData("(", "Salary:1", ")")]
    [InlineData("NOT (", "Salary:1", ")")]
    [InlineData("Salary:2 AND (Salary:3 OR (", "Salary:1", "))")]
    [InlineData("((", "Salary:1", ") AND Salary:2) OR Salary:3")]
    [InlineData("Salary:1 AND Salary:2 AND (Salary:3 OR Salary:4 OR (", "Salary:1", "))")]
    public Task ToDynamicLinqAsync_WithNestedGroups_RejectsOnlyWhatCouldOverflow(string open, string clause, string close)
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            const int maxDepth = 100;
            int groupsPerRepeat = open.Count(c => c is '(');
            using var db = CreateContext();
            var parser = new SqlQueryParser(c => c.SetLoggerFactory(Log));
            string allowed = Nest(maxDepth / groupsPerRepeat);
            string tooDeep = Nest(maxDepth / groupsPerRepeat + 1);

            // Act
            string predicate = await parser.ToDynamicLinqAsync(allowed, parser.GetContext(db.Employees.EntityType));
            string sql = db.Employees.Where(parser.ParsingConfig, predicate).ToQueryString();
            var error = await Assert.ThrowsAsync<ValidationException>(() => parser.ToDynamicLinqAsync(tooDeep, parser.GetContext(db.Employees.EntityType)));

            // Assert
            Assert.Contains("[Salary]", sql, StringComparison.Ordinal);
            Assert.Contains("nested too deeply", error.Message, StringComparison.Ordinal);

            string Nest(int count) => String.Concat(Enumerable.Repeat(open, count)) + clause + String.Concat(Enumerable.Repeat(close, count));
        });
    }

    [Fact]
    public Task ToDynamicLinqAsync_WithNestedGroupsInListsOfFive_CountsOnlyRealLevels()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange: twelve groups of four levels, then 26 groups of two because their lists are split in half
            const int maxGroups = 12 + 26;
            using var db = CreateContext();
            var parser = new SqlQueryParser(c => c.SetLoggerFactory(Log));

            // Act
            string predicate = await parser.ToDynamicLinqAsync(Nest(maxGroups), parser.GetContext(db.Employees.EntityType));
            string sql = db.Employees.Where(parser.ParsingConfig, predicate).ToQueryString();
            var error = await Assert.ThrowsAsync<ValidationException>(() => parser.ToDynamicLinqAsync(Nest(maxGroups + 1), parser.GetContext(db.Employees.EntityType)));

            // Assert
            Assert.Equal(maxGroups * 4, sql.Split(" LIKE ").Length - 1);
            Assert.Contains("nested too deeply", error.Message, StringComparison.Ordinal);

            static string Nest(int count) => Enumerable.Range(0, count).Aggregate("Salary:1", (query, i) =>
                String.Join(i % 2 == 0 ? " AND " : " OR ", Enumerable.Range(0, 4).Select(clause => $"FullName:v{i}_{clause}*").Prepend($"({query})")));
        });
    }

    [Theory]
    [InlineData(" AND ")]
    [InlineData(" OR ")]
    public async Task ToDynamicLinqAsync_WithCustomQueryInLongList_KeepsItTogether(string separator)
    {
        // Arrange
        using var db = CreateContext();
        var parser = new SqlQueryParser(c => c.SetLoggerFactory(Log).AddVisitor(new CustomSalaryVisitor()));
        string clauses = String.Join(separator, Enumerable.Range(0, 30).Select(i => $"FullName:v{i}*"));
        string expectedClauses = String.Join(separator, Enumerable.Range(0, 30).Select(i => $"FullName.StartsWith(\"v{i}\")"));
        string expectedPredicate = $"{expectedClauses}{separator}(Salary = 1 OR Salary = 2){separator}{expectedClauses}";

        // Act
        string predicate = await parser.ToDynamicLinqAsync($"{clauses}{separator}Salary:1{separator}{clauses}", parser.GetContext(db.Employees.EntityType));

        // Assert
        Assert.Equal(
            db.Employees.Where(parser.ParsingConfig, expectedPredicate).ToQueryString(),
            db.Employees.Where(parser.ParsingConfig, predicate).ToQueryString());
    }

    [Fact]
    public Task GenerateSqlVisitor_WithTooManyNestedGroups_ThrowsInsteadOfOverflowing()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            string query = String.Concat(Enumerable.Range(0, 10_000).Select(i => $"Salary:{i}" + (i % 2 == 0 ? " AND " : " OR "))) + "Salary:1";
            var node = await new LuceneQueryParser().ParseAsync(query);

            // Act & Assert
            Assert.NotNull(node);
            await Assert.ThrowsAsync<ValidationException>(() => GenerateSqlVisitor.RunAsync(node, CreateSalaryContext()));
        });
    }

    private static SqlQueryVisitorContext CreateSalaryContext() => new()
    {
        Fields = [new EntityFieldInfo { Name = "Salary", FullName = "Salary", IsNumber = true }]
    };

    private static SampleContext CreateContext() => new(new DbContextOptionsBuilder<SampleContext>()
        .UseSqlServer()
        .Options);

    private sealed class CustomSalaryVisitor : ChainableQueryVisitor
    {
        public override void Visit(TermNode node, IQueryVisitorContext context)
        {
            if (node.Field is "Salary")
                node.SetQuery("Salary = 1 OR Salary = 2");
        }
    }
}
