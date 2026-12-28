using System;
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations;
using System.Linq;
using System.Linq.Dynamic.Core;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Parsers.SqlQueries.Visitors;
using Foundatio.Xunit;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Pegasus.Common.Tracing;
using PhoneNumbers;
using Xunit;

namespace Foundatio.Parsers.SqlQueries.Tests;

public class SqlQueryParserTests : TestWithLoggingBase
{
    public SqlQueryParserTests(ITestOutputHelper output) : base(output)
    {
        Log.DefaultLogLevel = LogLevel.Trace;
    }

    [Theory]
    [InlineData("field:+term")]
    [InlineData("field:-term")]
    [InlineData("field:!term")]
    [InlineData("field:NOT term")]
    [InlineData("field:+(a OR b)")]
    [InlineData("field:-(a OR b)")]
    [InlineData("field:!(a OR b)")]
    [InlineData("field:NOT (a OR b)")]
    [InlineData("field:+[1 TO 2]")]
    [InlineData("field:-[1 TO 2]")]
    [InlineData("field:![1 TO 2]")]
    [InlineData("field:NOT [1 TO 2]")]
    public async Task ParseAsync_WithPostColonOperator_PreservesValidationContract(string query)
    {
        // Arrange
        var parser = new SqlQueryParser();
        var context = new SqlQueryVisitorContext();

        // Act
        var result = await parser.ParseAsync(query, context);
        var validation = await parser.ValidateAsync(query, new SqlQueryVisitorContext());

        // Assert
        Assert.Null(result);
        var error = Assert.Single(context.GetValidationResult().ValidationErrors);
        Assert.Contains("before the field name", error.Message);
        Assert.True(error.Index > 0);
        Assert.False(validation.IsValid);
        Assert.Contains("before the field name", validation.Message);
        await Assert.ThrowsAsync<ValidationException>(() => parser.ToDynamicLinqAsync(query, new SqlQueryVisitorContext()));
    }

    [Theory]
    [InlineData("+@include:one Id:2", 1)]
    [InlineData("NOT @include:one", 2)]
    [InlineData("-@include:one", 2)]
    [InlineData("!@include:one", 2)]
    [InlineData("NOT @include:not-one", 1)]
    [InlineData("-@include:not-one", 1)]
    [InlineData("!@include:not-one", 1)]
    public async Task ToDynamicLinqAsync_WithPrefixedInclude_PreservesMatchingEmployees(string query, int expectedId)
    {
        // Arrange
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log).UseIncludes(new Dictionary<string, string>
        {
            { "one", "Id:1" },
            { "not-one", "NOT Id:1" }
        }));
        var context = new SqlQueryVisitorContext
        {
            DefaultOperator = GroupOperator.Or,
            Fields = [new EntityFieldInfo { Name = "Id", FullName = "Id", IsNumber = true }]
        };
        Employee[] employees = [new() { Id = 1 }, new() { Id = 2 }];
        using var db = new SampleContext(new DbContextOptionsBuilder<SampleContext>()
            .UseSqlServer()
            .Options);

        // Act
        string expression = await parser.ToDynamicLinqAsync(query, context);
        var matches = employees.AsQueryable().Where(expression).AsEnumerable().ToArray();
        string sql = db.Employees.Where(expression).ToQueryString();

        // Assert
        Assert.Equal(expectedId, Assert.Single(matches).Id);
        Assert.Contains("WHERE", sql, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("field:[1 TO 5]", "(field >= 1 AND field <= 5)")]
    [InlineData("field:{1 TO 5}", "(field > 1 AND field < 5)")]
    [InlineData("field:[1 TO 5}", "(field >= 1 AND field < 5)")]
    [InlineData("field:>5", "field > 5")]
    [InlineData("field:>=5", "field >= 5")]
    [InlineData("field:<5", "field < 5")]
    [InlineData("field:<=5", "field <= 5")]
    // [InlineData("date:>now")]
    // [InlineData("date:<now")]
    // [InlineData("_exists_:title")]
    // [InlineData("_missing_:title")]
    // [InlineData("date:[now/d-4d TO now/d+1d}")]
    // [InlineData("(date:[now/d-4d TO now/d+1d})")]
    // [InlineData("data.date:>now")]
    // [InlineData("data.date:[now/d-4d TO now/d+1d}")]
    // [InlineData("data.date:[2012-01-01 TO 2012-12-31]")]
    // [InlineData("data.date:[* TO 2012-12-31]")]
    // [InlineData("data.date:[2012-01-01 TO *]")]
    // [InlineData("(data.date:[now/d-4d TO now/d+1d})")]
    // [InlineData("count:>1")]
    // [InlineData("count:>=1")]
    // [InlineData("count:[1..5}")]
    // [InlineData(@"count:a\:a")]
    // [InlineData(@"count:a\:a more:stuff")]
    // [InlineData("data.count:[1..5}")]
    // [InlineData("age:[1 TO 2]")]
    // [InlineData("data.Windows-identity:ejsmith")]
    // [InlineData("data.age:[* TO 10]")]
    // [InlineData("hidden:true")]
    public Task ValidQueries(string query, string expected)
    {
        return ParseAndValidateQuery(query, expected, true);
    }

    [Theory]
    [InlineData("NOT title:Open")]
    [InlineData("!title:Open")]
    [InlineData("-title:Open")]
    public async Task ToDynamicLinqAsync_WithNegatedFieldComparison_ParenthesizesComparison(string query)
    {
        var parser = new SqlQueryParser();
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo { Name = "Title", FullName = "title" }
            ]
        };

        string result = await parser.ToDynamicLinqAsync(query, context);

        Assert.Equal("""!(Title = "Open")""", result);
    }

    [Theory]
    [InlineData("NOT datadefinitions.key:age")]
    [InlineData("!datadefinitions.key:age")]
    [InlineData("-datadefinitions.key:age")]
    public async Task ToDynamicLinqAsync_WithNegatedVisitorTermQuery_NegatesOverride(string query)
    {
        var parser = new SqlQueryParser();
        parser.Configuration.AddQueryVisitor(new DynamicFieldVisitor());
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo
                {
                    Name = "CustomField",
                    FullName = "datadefinitions.key",
                    Data = { { "DataDefinitionId", 1 } }
                }
            ]
        };

        string result = await parser.ToDynamicLinqAsync(query, context);

        Assert.Equal("""!(DataValues.Any(DataDefinitionId = 1 AND StringValue = "age"))""", result);
    }

    [Theory]
    [InlineData("NOT _exists_:department", "Department == null")]
    [InlineData("!_exists_:department", "Department == null")]
    [InlineData("-_exists_:department", "Department == null")]
    [InlineData("NOT _exists_:Companies.Name", "!(Companies.Any(Name != null))")]
    [InlineData("!_exists_:Companies.Name", "!(Companies.Any(Name != null))")]
    [InlineData("-_exists_:Companies.Name", "!(Companies.Any(Name != null))")]
    public async Task ToDynamicLinqAsync_WithNegatedExistsClause_NegatesClause(string query, string expected)
    {
        var parser = new SqlQueryParser();
        var companiesField = new EntityFieldInfo
        {
            Name = "Companies",
            FullName = "Companies",
            IsCollection = true,
            IsNavigation = true
        };
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo { Name = "Department", FullName = "department" },
                companiesField,
                new EntityFieldInfo { Name = "Name", FullName = "Companies.Name", Parent = companiesField }
            ]
        };

        string result = await parser.ToDynamicLinqAsync(query, context);

        Assert.Equal(expected, result);
    }

    [Theory]
    [InlineData("_missing_:department", "Department == null")]
    [InlineData("NOT _missing_:department", "Department != null")]
    [InlineData("!_missing_:department", "Department != null")]
    [InlineData("-_missing_:department", "Department != null")]
    [InlineData("_missing_:Companies.Name", "!(Companies.Any(Name != null))")]
    [InlineData("NOT _missing_:Companies.Name", "Companies.Any(Name != null)")]
    [InlineData("!_missing_:Companies.Name", "Companies.Any(Name != null)")]
    [InlineData("-_missing_:Companies.Name", "Companies.Any(Name != null)")]
    public async Task ToDynamicLinqAsync_WithMissingClause_AppliesExclusionToWholeClause(string query, string expected)
    {
        var parser = new SqlQueryParser();
        var companiesField = new EntityFieldInfo
        {
            Name = "Companies",
            FullName = "Companies",
            IsCollection = true,
            IsNavigation = true
        };
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo { Name = "Department", FullName = "department" },
                companiesField,
                new EntityFieldInfo { Name = "Name", FullName = "Companies.Name", Parent = companiesField }
            ]
        };

        string result = await parser.ToDynamicLinqAsync(query, context);

        Assert.Equal(expected, result);
    }

    [Theory]
    [InlineData("title:Open OR NOT department:Closed", "Title = \"Open\" OR !(Department = \"Closed\")")]
    [InlineData("title:Open OR !department:Closed", "Title = \"Open\" OR !(Department = \"Closed\")")]
    [InlineData("title:Open OR -department:Closed", "Title = \"Open\" OR !(Department = \"Closed\")")]
    [InlineData("title:Open OR status:Pending OR -department:Closed", "Title = \"Open\" OR Status = \"Pending\" OR !(Department = \"Closed\")")]
    [InlineData("-status:Inactive OR -department:Closed", "!(Status = \"Inactive\") OR !(Department = \"Closed\")")]
    [InlineData("title:Open OR -_exists_:Companies.Name", "Title = \"Open\" OR !(Companies.Any(Name != null))")]
    [InlineData("title:Open OR -department:Closed AND status:Pending", "Title = \"Open\" OR !(Department = \"Closed\") AND Status = \"Pending\"")]
    [InlineData("title:Open OR status:Pending AND -department:Closed", "Title = \"Open\" OR Status = \"Pending\" AND !(Department = \"Closed\")")]
    [InlineData("title:A OR -status:B AND department:C OR team:D", "Title = \"A\" OR !(Status = \"B\") AND (Department = \"C\" OR Team = \"D\")")]
    [InlineData("title:Open OR (-department:Closed AND status:Pending)", "Title = \"Open\" OR (!(Department = \"Closed\") AND Status = \"Pending\")")]
    public async Task ToDynamicLinqAsync_WithProhibitedOrClause_PreservesOrSemantics(string query, string expected)
    {
        var parser = new SqlQueryParser();
        var companiesField = new EntityFieldInfo
        {
            Name = "Companies",
            FullName = "Companies",
            IsCollection = true,
            IsNavigation = true
        };
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo { Name = "Title", FullName = "title" },
                new EntityFieldInfo { Name = "Status", FullName = "status" },
                new EntityFieldInfo { Name = "Department", FullName = "department" },
                new EntityFieldInfo { Name = "Team", FullName = "team" },
                companiesField,
                new EntityFieldInfo { Name = "Name", FullName = "Companies.Name", Parent = companiesField }
            ]
        };

        string result = await parser.ToDynamicLinqAsync(query, context);

        Assert.Equal(expected, result);
    }

    [Theory]
    [InlineData("+status:Active", "Status = \"Active\"")]
    [InlineData("title:Open AND +status:Active", "Title = \"Open\" AND Status = \"Active\"")]
    [InlineData("title:Open OR +status:Active", "Status = \"Active\"")]
    [InlineData("title:Open OR +status:Active AND department:Support", "Status = \"Active\" AND Department = \"Support\"")]
    [InlineData("title:A OR +status:B AND department:C OR team:D", "Status = \"B\" AND (Department = \"C\" OR Team = \"D\")")]
    [InlineData("title:Open AND +status:Active OR department:Support", "Title = \"Open\" AND Status = \"Active\"")]
    [InlineData("title:Open OR (+status:Active AND department:Support)", "Title = \"Open\" OR (Status = \"Active\" AND Department = \"Support\")")]
    [InlineData("title:Open OR status:Pending OR +department:Support", "Department = \"Support\"")]
    [InlineData("+status:Active OR +department:Support", "Status = \"Active\" AND Department = \"Support\"")]
    [InlineData("title:Open OR +status:Active OR +department:Support", "Status = \"Active\" AND Department = \"Support\"")]
    [InlineData("title:Open OR +status:Active OR -department:Closed", "Status = \"Active\" AND !(Department = \"Closed\")")]
    [InlineData("title:Open OR +status:Active OR -_exists_:department", "Status = \"Active\" AND Department == null")]
    [InlineData("+status:Active AND -department:Closed", "Status = \"Active\" AND !(Department = \"Closed\")")]
    [InlineData("title:Open OR +salary:>100", "Salary > 100")]
    [InlineData("title:Open OR +_exists_:department", "Department != null")]
    [InlineData("title:Open OR +_missing_:department", "Department == null")]
    [InlineData("title:Open OR +(status:Active OR department:Support)", "(Status = \"Active\" OR Department = \"Support\")")]
    [InlineData("title:Open AND (status:Pending OR +department:Support)", "Title = \"Open\" AND (Department = \"Support\")")]
    public async Task ToDynamicLinqAsync_WithRequiredClause_RequiresClause(string query, string expected)
    {
        var parser = new SqlQueryParser();
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo { Name = "Title", FullName = "title" },
                new EntityFieldInfo { Name = "Status", FullName = "status" },
                new EntityFieldInfo { Name = "Department", FullName = "department" },
                new EntityFieldInfo { Name = "Team", FullName = "team" },
                new EntityFieldInfo { Name = "Salary", FullName = "salary", IsNumber = true }
            ]
        };

        string result = await parser.ToDynamicLinqAsync(query, context);

        Assert.Equal(expected, result);
    }

    [Fact]
    public async Task ToDynamicLinqAsync_WithRequiredDefaultFieldClause_RequiresClause()
    {
        var parser = new SqlQueryParser();
        parser.Configuration.SetDefaultFields(["Title"], SqlSearchOperator.Equals);
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo { Name = "Title", FullName = "Title" },
                new EntityFieldInfo { Name = "Status", FullName = "status" }
            ]
        };

        string result = await parser.ToDynamicLinqAsync("status:Pending OR +Open", context);

        Assert.Equal("""(Title in ("Open"))""", result);
    }

    [Fact]
    public async Task ToDynamicLinqAsync_WithRequiredClause_FiltersByRequiredClause()
    {
        var parser = new SqlQueryParser();
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo { Name = "Title", FullName = "title" },
                new EntityFieldInfo { Name = "Salary", FullName = "salary", IsNumber = true }
            ]
        };

        string query = await parser.ToDynamicLinqAsync("title:Open OR +salary:>100", context);
        AssertRequiredSalaryFilter(parser, query);
    }

    private static void AssertRequiredSalaryFilter(SqlQueryParser parser, string query)
    {
        var results = new[]
        {
            new Employee { Title = "Open", Salary = 50 },
            new Employee { Title = "Closed", Salary = 150 },
            new Employee { Title = "Open", Salary = 200 }
        }.AsQueryable().Where(parser.ParsingConfig, query).ToList();

        Assert.Equal(2, results.Count);
        Assert.All(results, employee => Assert.True(employee.Salary > 100));
    }

    [Fact]
    public async Task ToDynamicLinqAsync_WithProhibitedOrClause_FiltersByEitherClause()
    {
        var parser = new SqlQueryParser();
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo { Name = "Title", FullName = "title" },
                new EntityFieldInfo { Name = "Department", FullName = "department" }
            ]
        };

        string query = await parser.ToDynamicLinqAsync("title:Open OR -department:Closed", context);
        AssertProhibitedOrFilter(parser, query);
    }

    private static void AssertProhibitedOrFilter(SqlQueryParser parser, string query)
    {
        var results = new[]
        {
            new { Title = "Open", Department = "Closed" },
            new { Title = "Open", Department = "Support" },
            new { Title = "Pending", Department = "Support" }
        }.AsQueryable().Where(parser.ParsingConfig, query).ToList();

        Assert.Equal(3, results.Count);
    }

    [Fact]
    public async Task ToDynamicLinqAsync_WithNegatedCollectionExists_FiltersWholeCollection()
    {
        var parser = new SqlQueryParser();
        var companiesField = new EntityFieldInfo
        {
            Name = "Companies",
            FullName = "Companies",
            IsCollection = true,
            IsNavigation = true
        };
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                companiesField,
                new EntityFieldInfo { Name = "Name", FullName = "Companies.Name", Parent = companiesField }
            ]
        };

        string query = await parser.ToDynamicLinqAsync("-_exists_:Companies.Name", context);
        AssertNegatedCollectionExistsFilter(parser, query);
    }

    private static void AssertNegatedCollectionExistsFilter(SqlQueryParser parser, string query)
    {
        var results = new[]
        {
            new { Id = 1, Companies = Array.Empty<Company>() },
            new { Id = 2, Companies = new[] { new Company { Name = null! } } },
            new { Id = 3, Companies = new[] { new Company { Name = null! }, new Company { Name = "Acme" } } }
        }.AsQueryable().Where(parser.ParsingConfig, query).Select(record => record.Id).ToList();

        Assert.Equal([1, 2], results);
    }

    [Theory]
    [InlineData("NOT salary:>100")]
    [InlineData("!salary:>100")]
    [InlineData("-salary:>100")]
    public async Task ToDynamicLinqAsync_WithNegatedOneSidedRange_ParenthesizesComparison(string query)
    {
        var parser = new SqlQueryParser();
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo { Name = "Salary", FullName = "salary", IsNumber = true }
            ]
        };

        string result = await parser.ToDynamicLinqAsync(query, context);

        Assert.Equal("!(Salary > 100)", result);
    }

    [Fact]
    public void GetContext_WithConfiguredValidationOptions_CopiesEveryOption()
    {
        // Arrange
        using var db = new SampleContext(new DbContextOptionsBuilder<SampleContext>()
            .UseSqlServer()
            .Options);
        var optionProperties = typeof(QueryValidationOptions).GetProperties();
        var configured = new QueryValidationOptions();
        foreach (var property in optionProperties)
        {
            switch (property.GetValue(configured))
            {
                case bool value:
                    property.SetValue(configured, !value);
                    break;
                case int value:
                    property.SetValue(configured, value + 7);
                    break;
                case ICollection<string> values:
                    values.Add("configured-" + property.Name);
                    break;
                default:
                    Assert.Fail($"This test does not know how to change {property.Name}.");
                    break;
            }
        }

        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log).SetValidationOptions(configured));

        // Act
        var context = parser.GetContext(db.Employees.EntityType);

        // Assert
        Assert.NotNull(context.ValidationOptions);
        Assert.NotSame(configured, context.ValidationOptions);
        Assert.All(optionProperties, property =>
            Assert.Equal(property.GetValue(configured), property.GetValue(context.ValidationOptions)));
    }

    [Fact]
    public void GetContext_WithConfiguredValidationOptions_LeavesConfigurationUnchanged()
    {
        // Arrange
        using var db = new SampleContext(new DbContextOptionsBuilder<SampleContext>()
            .UseSqlServer()
            .Options);
        var configured = new QueryValidationOptions { AllowedMaxNodeDepth = 2 };
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log).SetValidationOptions(configured));

        // Act
        var employeeContext = parser.GetContext(db.Employees.EntityType);
        Assert.NotNull(employeeContext.ValidationOptions);
        employeeContext.ValidationOptions.AllowedFields.Add("age");
        var companyContext = parser.GetContext(db.Companies.EntityType);

        // Assert
        Assert.NotNull(companyContext.ValidationOptions);
        Assert.Same(configured, parser.Configuration.ValidationOptions);
        Assert.Equal(2, configured.AllowedMaxNodeDepth);
        Assert.Empty(configured.AllowedFields);
        Assert.Contains("FullName", employeeContext.ValidationOptions.AllowedFields);
        Assert.DoesNotContain("FullName", companyContext.ValidationOptions.AllowedFields);
        Assert.DoesNotContain("age", companyContext.ValidationOptions.AllowedFields);
    }

    [Fact]
    public async Task GetContext_WithoutConfiguredValidationOptions_AllowsOnlyEntityFields()
    {
        // Arrange
        using var db = new SampleContext(new DbContextOptionsBuilder<SampleContext>()
            .UseSqlServer()
            .Options);
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log));

        // Act
        var context = parser.GetContext(db.Employees.EntityType);
        var result = await parser.ValidateAsync("Unknown:1", parser.GetContext(db.Employees.EntityType));

        // Assert
        Assert.NotNull(context.ValidationOptions);
        Assert.Contains("FullName", context.ValidationOptions.AllowedFields);
        Assert.Contains("CurrentCompany.Name", context.ValidationOptions.AllowedFields);
        Assert.DoesNotContain("CurrentCompany", context.ValidationOptions.AllowedFields);
        Assert.False(result.IsValid);
        Assert.Contains("not allowed", result.Message);
    }

    [Theory]
    [InlineData("allowed-fields", "Title:a", "not allowed")]
    [InlineData("leading-wildcards", "FullName:*ohn", "wildcard")]
    [InlineData("max-node-depth", "((((FullName:a))))", "node depth")]
    [InlineData("restricted-fields", "Salary:1", "restricted")]
    public async Task ValidateAsync_WithConfiguredValidationOptions_AppliesThemToEntityContext(string option, string query, string expectedError)
    {
        // Arrange
        using var db = new SampleContext(new DbContextOptionsBuilder<SampleContext>()
            .UseSqlServer()
            .Options);
        var configured = option switch
        {
            "allowed-fields" => new QueryValidationOptions { AllowedFields = { "FullName" } },
            "leading-wildcards" => new QueryValidationOptions { AllowLeadingWildcards = false },
            "max-node-depth" => new QueryValidationOptions { AllowedMaxNodeDepth = 2 },
            "restricted-fields" => new QueryValidationOptions { RestrictedFields = { "Salary" } },
            _ => throw new ArgumentOutOfRangeException(nameof(option), option, null)
        };
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log).SetValidationOptions(configured));
        var parserWithoutOptions = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log));

        // Act
        var result = await parser.ValidateAsync(query, parser.GetContext(db.Employees.EntityType));
        var error = await Assert.ThrowsAsync<ValidationException>(() =>
            parser.ToDynamicLinqAsync(query, parser.GetContext(db.Employees.EntityType)));
        var resultWithoutOptions = await parserWithoutOptions.ValidateAsync(query, parserWithoutOptions.GetContext(db.Employees.EntityType));

        // Assert
        Assert.False(result.IsValid);
        Assert.Contains(expectedError, result.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains(expectedError, error.Message, StringComparison.OrdinalIgnoreCase);
        Assert.True(resultWithoutOptions.IsValid, resultWithoutOptions.Message);
    }

    [Fact]
    public async Task ValidateAsync_WithContextWithoutOptions_DoesNotUseAnotherEntitysAllowedFields()
    {
        // Arrange
        using var db = new SampleContext(new DbContextOptionsBuilder<SampleContext>()
            .UseSqlServer()
            .Options);
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log));
        parser.GetContext(db.Employees.EntityType);
        parser.GetContext(db.Companies.EntityType);
        var context = new SqlQueryVisitorContext
        {
            Fields = [new EntityFieldInfo { Name = "FullName", FullName = "FullName" }]
        };

        // Act
        var result = await parser.ValidateAsync("FullName:john", context);

        // Assert
        Assert.True(result.IsValid, result.Message);
        Assert.Null(parser.Configuration.ValidationOptions);
    }

    [Fact]
    public async Task CanSearchDefaultFields()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();
        parser.Configuration.SetDefaultFields(["FullName", "Title"]);

        var context = parser.GetContext(db.Employees.EntityType);

        string sqlExpected = db.Employees.Where(e => EF.Functions.Contains(e.FullName, "\"John*\"") || EF.Functions.Contains(e.Title, "\"John*\"")).ToQueryString();
        string sqlActual = db.Employees.Where(parser.ParsingConfig, """FTS.Contains(FullName, "\"John*\"") || FTS.Contains(Title, "\"John*\"") """).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("John", context);
        sqlActual = db.Employees.Where(parser.ParsingConfig, sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);

        await SqlWaiter.WaitForFullTextIndexAsync(db, "ftCatalog");

        var results = await db.Employees.Where(parser.ParsingConfig, sql).ToListAsync(TestCancellationToken);
        Assert.Single(results);
    }

    [Fact]
    public async Task ToDynamicLinqAsync_WithAliasedIncludeAndSqlLikeCharacters_ReturnsMatchingNonNullRow()
    {
        // Arrange
        var serviceProvider = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(serviceProvider);
        db.Companies.Add(new Company { Name = "Second", Location = "jo%_hn" });
        await db.SaveChangesAsync(TestCancellationToken);

        var parser = new SqlQueryParser(c => c.SetLoggerFactory(Log)
            .UseFieldMap(new Dictionary<string, string> { ["location"] = "Location" })
            .UseIncludes(new Dictionary<string, string> { ["matching"] = "location:jo%_?n" }));
        var context = parser.GetContext(db.Companies.EntityType);
        context.ValidationOptions!.AllowedFields.Add("location");

        // Act
        string predicate = await parser.ToDynamicLinqAsync("@include:matching", context);
        string sql = db.Companies.Where(parser.ParsingConfig, predicate).ToQueryString();
        var companies = await db.Companies.Where(parser.ParsingConfig, predicate).ToListAsync(TestCancellationToken);

        // Assert
        Assert.Contains(" LIKE ", sql, StringComparison.OrdinalIgnoreCase);
        Assert.Contains(" ESCAPE ", sql, StringComparison.OrdinalIgnoreCase);
        Assert.Single(companies);
        Assert.Equal("Second", companies[0].Name);
    }

    [Theory]
    [InlineData(@"Location:jo\*n", "jo*n")]
    [InlineData(@"Location:jo\?n", "jo?n")]
    public async Task ToDynamicLinqAsync_WithEscapedWildcard_ReturnsLiteralMatch(string query, string location)
    {
        // Arrange
        var serviceProvider = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(serviceProvider);
        db.Companies.Add(new Company { Name = "Literal", Location = location });
        db.Companies.Add(new Company { Name = "Other", Location = "john" });
        await db.SaveChangesAsync(TestCancellationToken);
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log));

        // Act
        string predicate = await parser.ToDynamicLinqAsync(query, parser.GetContext(db.Companies.EntityType));
        string sql = db.Companies.Where(parser.ParsingConfig, predicate).ToQueryString();
        var companies = await db.Companies.Where(parser.ParsingConfig, predicate).ToListAsync(TestCancellationToken);

        // Assert
        Assert.DoesNotContain(" LIKE ", sql, StringComparison.OrdinalIgnoreCase);
        Assert.Equal("Literal", Assert.Single(companies).Name);
    }

    [Fact]
    public async Task ToDynamicLinqAsync_WithExcludedDefaultWildcard_ReturnsOnlyNonMatchingEmployee()
    {
        // Arrange
        var serviceProvider = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(serviceProvider);
        var parser = new SqlQueryParser(configuration => configuration
            .SetLoggerFactory(Log)
            .SetDefaultFields(["FullName", "Title"]));

        // Act
        string predicate = await parser.ToDynamicLinqAsync("-Jo?n*", parser.GetContext(db.Employees.EntityType));
        var employees = await db.Employees.Where(parser.ParsingConfig, predicate).ToListAsync(TestCancellationToken);

        // Assert
        Assert.Equal("Jane Doe", Assert.Single(employees).FullName);
    }

    [Fact]
    public async Task ToDynamicLinqAsync_WithQuestionMarkAndTrailingStar_ReturnsMatchingEmployee()
    {
        // Arrange
        var serviceProvider = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(serviceProvider);
        var parser = new SqlQueryParser(configuration => configuration.SetLoggerFactory(Log));

        // Act
        string predicate = await parser.ToDynamicLinqAsync("FullName:Jo?n*", parser.GetContext(db.Employees.EntityType));
        var employees = await db.Employees.Where(parser.ParsingConfig, predicate).ToListAsync(TestCancellationToken);

        // Assert
        Assert.Single(employees);
        Assert.Equal("John Doe", employees[0].FullName);
    }

    [Fact]
    public async Task CanSearchWithTokenizer()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();
        parser.Configuration.SetDefaultFields(["NationalPhoneNumber"]);
        parser.Configuration.SetSearchTokenizer(s =>
        {
            if (String.IsNullOrWhiteSpace(s.Term))
                return;

            if (s.FieldInfo.FullName != "NationalPhoneNumber")
                return;

            var nationalNumber = TryGetNationalNumber(s.Term);
            if (nationalNumber is null)
                return;

            s.Tokens = [nationalNumber];
            s.Operator = SqlSearchOperator.StartsWith;
        });

        var context = parser.GetContext(db.Employees.EntityType);

        string sqlExpected = db.Employees.Where(e => EF.Functions.Contains(e.NationalPhoneNumber, "\"2142222222*\"")).ToQueryString();
        string sqlActual = db.Employees.Where(parser.ParsingConfig, "FTS.Contains(NationalPhoneNumber, \"\\\"2142222222*\\\"\")").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);

        string sql = await parser.ToDynamicLinqAsync("214-222-2222", context);
        _logger.LogInformation(sql);
        Assert.Equal(sqlExpected, sqlActual);

        await SqlWaiter.WaitForFullTextIndexAsync(db, "ftCatalog");

        sqlActual = db.Employees.Where(parser.ParsingConfig, sql).ToQueryString();
        var results = await db.Employees.Where(parser.ParsingConfig, sql).ToListAsync(TestCancellationToken);
        Assert.Single(results);

        sql = await parser.ToDynamicLinqAsync("2142222222", context);
        _logger.LogInformation(sql);
        sqlActual = db.Employees.Where(parser.ParsingConfig, sql).ToQueryString();
        results = await db.Employees.Where(parser.ParsingConfig, sql).ToListAsync(TestCancellationToken);
        Assert.Single(results);
        Assert.Equal(sqlExpected, sqlActual);

        sql = await parser.ToDynamicLinqAsync("21422", context);
        _logger.LogInformation(sql);
        sqlActual = db.Employees.Where(parser.ParsingConfig, sql).ToQueryString();
        results = await db.Employees.Where(parser.ParsingConfig, sql).ToListAsync(TestCancellationToken);
        Assert.Single(results);
    }

    [Fact]
    public async Task CanHandleEmptyTokens()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();
        parser.Configuration.SetDefaultFields(["NationalPhoneNumber"]);
        parser.Configuration.SetSearchTokenizer(s =>
        {
            s.Tokens = ["", "    "];
        });

        var context = parser.GetContext(db.Employees.EntityType);

        string sql = await parser.ToDynamicLinqAsync("test", context);
        _logger.LogInformation(sql);
        string sqlActual = db.Employees.Where(parser.ParsingConfig, sql).ToQueryString();
        var results = await db.Employees.Where(parser.ParsingConfig, sql).ToListAsync(TestCancellationToken);
        Assert.Empty(results);
    }

    [Fact]
    public async Task CanUseDateFilter()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();

        var context = parser.GetContext(db.Employees.EntityType);

        string sqlExpected = db.Employees.Where(e => e.Created > new DateTime(2024, 1, 1)).ToQueryString();
        string sqlActual = db.Employees.Where("""created > DateTime.Parse("2024-01-01")""").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("created:>2024-01-01", context);
        sqlActual = db.Employees.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
    }

    [Fact]
    public async Task CanUseDateParser()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();
        var tz = TimeZoneInfo.FindSystemTimeZoneById("Asia/Tokyo");
        var utcNow = DateTime.UtcNow;
        _logger.LogInformation("UtcNow: {UtcNow:O} {UtcTicks}", utcNow, utcNow.Ticks);
        var localNow = TimeZoneInfo.ConvertTimeFromUtc(utcNow, tz);
        _logger.LogInformation("LocalNow: {LocalNow:O}", localNow);

        parser.Configuration.DateTimeParser = dateTimeValue =>
        {
            if (dateTimeValue.Equals("now", StringComparison.OrdinalIgnoreCase))
                return "DateTime.UtcNow";

            var dateTime = DateTime.Parse(dateTimeValue);
            _logger.LogInformation("Parsed DateTime: {DateTime:O} {DateTimeKind}", dateTime, dateTime.Kind);

            if (dateTime.Kind != DateTimeKind.Utc)
                dateTime = TimeZoneInfo.ConvertTimeToUtc(dateTime, tz);

            _logger.LogInformation("Parsed UTC DateTime: {DateTime:O} {UtcTicks}", dateTime, dateTime.Ticks);
            return "DateTime(" + dateTime.Ticks + ", DateTimeKind.Utc)";
        };

        var context = parser.GetContext(db.Employees.EntityType);

        string sqlActual = db.Employees.Where($"created > DateTime({utcNow.Ticks}, DateTimeKind.Utc)").ToQueryString();
        Assert.Contains(utcNow.ToString("O"), sqlActual);
        string sql = await parser.ToDynamicLinqAsync($"created:>\"{localNow:O}\"", context);
        sqlActual = db.Employees.Where(sql).ToQueryString();
        Assert.Contains(utcNow.ToString("O"), sqlActual);
    }

    [Fact]
    public async Task CanUseDateOnlyFilter()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();

        var context = parser.GetContext(db.Employees.EntityType);

        string sqlExpected = db.Employees.Where(e => e.Birthday < DateOnly.FromDateTime(DateTime.UtcNow).AddDays(-90)).ToQueryString();
        string sqlActual = db.Employees.Where("""birthday < DateOnly.FromDateTime(DateTime.UtcNow).AddDays(-90)""").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("birthday:<now-90d", context);
        sqlActual = db.Employees.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);

        sqlExpected = db.Employees.Where(e => e.Birthday == DateOnly.FromDateTime(DateTime.UtcNow).AddDays(-90)).ToQueryString();
        sqlActual = db.Employees.Where("""birthday = DateOnly.FromDateTime(DateTime.UtcNow).AddDays(-90)""").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        sql = await parser.ToDynamicLinqAsync("birthday:now-90d", context);
        sqlActual = db.Employees.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
    }

    [Fact]
    public async Task CanUseTimeOnlyFilter()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();

        var context = parser.GetContext(db.Employees.EntityType);

        string sqlExpected = db.Employees.Where(e => e.HappyHour < TimeOnly.Parse("6:00")).ToQueryString();
        string sqlActual = db.Employees.Where("""happyhour < TimeOnly.Parse("6:00")""").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("""happyhour:<"6:00" """, context);
        sqlActual = db.Employees.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
    }

    [Fact]
    public async Task CanUseExistsFilter()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();

        var context = parser.GetContext(db.Employees.EntityType);

        string sqlExpected = db.Employees.Where(e => e.Title != null).ToQueryString();
        string sqlActual = db.Employees.Where("""Title != null""").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("_exists_:title", context);
        sqlActual = db.Employees.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
    }

    [Fact]
    public async Task CanUseMissingFilter()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();

        var context = parser.GetContext(db.Employees.EntityType);

        string sqlExpected = db.Employees.Where(e => e.Title == null).ToQueryString();
        string sqlActual = db.Employees.Where("""Title == null""").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("_missing_:title", context);
        sqlActual = db.Employees.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
    }

    [Fact]
    public async Task CanUseDateMathFilter()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();

        var context = parser.GetContext(db.Employees.EntityType);

        string sqlExpected = db.Employees.Where(e => e.Created > DateTime.UtcNow.AddDays(-90)).ToQueryString();
        string sqlActual = db.Employees.Where("""created > DateTime.UtcNow.AddDays(-90)""").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("created:>now-90d", context);
        sqlActual = db.Employees.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);

        sqlExpected = db.Employees.Where(e => e.Created > DateTime.UtcNow.AddDays(-14)).ToQueryString();
        sql = await parser.ToDynamicLinqAsync("created:>now-2w", context);
        sqlActual = db.Employees.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);

        sqlExpected = db.Employees.Where(e => e.Birthday < DateOnly.FromDateTime(DateTime.UtcNow).AddDays(21)).ToQueryString();
        sql = await parser.ToDynamicLinqAsync("birthday:<now+3w", context);
        sqlActual = db.Employees.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
    }

    [Theory]
    [InlineData("created:>now-2w", "Created > DateTime.UtcNow.AddDays(-14)")]
    [InlineData("created:<=now+1w", "Created <= DateTime.UtcNow.AddDays(7)")]
    [InlineData("birthday:<now+3w", "Birthday < DateOnly.FromDateTime(DateTime.UtcNow).AddDays(21)")]
    [InlineData("birthday:now-1w", "Birthday = DateOnly.FromDateTime(DateTime.UtcNow).AddDays(-7)")]
    public async Task ToDynamicLinqAsync_WithWeekDateMath_ConvertsWeeksToDays(string query, string expected)
    {
        var parser = new SqlQueryParser();
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo { Name = "Created", FullName = "created", IsDate = true },
                new EntityFieldInfo { Name = "Birthday", FullName = "birthday", IsDateOnly = true }
            ]
        };

        string result = await parser.ToDynamicLinqAsync(query, context);

        Assert.Equal(expected, result);
    }

    [Fact]
    public async Task CanUseCollectionDefaultFields()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();
        parser.Configuration.SetDefaultFields(["Companies.Name"]);

        var context = parser.GetContext(db.Employees.EntityType);

        string sqlExpected = db.Employees.Where(e => e.Companies.Any(c => EF.Functions.Contains(c.Name, "\"acme*\""))).ToQueryString();
        string sqlActual = db.Employees.Where(parser.ParsingConfig, """Companies.Any(FTS.Contains(Name, "\"acme*\""))""").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("acme", context);
        sqlActual = db.Employees.Where(parser.ParsingConfig, sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
    }

    [Fact]
    public async Task CanUseCollectionDefaultFieldsWithNestedDepth()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();
        parser.Configuration.SetDefaultFields(["Companies.DataDefinitions.Key"]);

        var context = parser.GetContext(db.Employees.EntityType);

        string sqlExpected = db.Employees.Where(e => e.Companies.Any(c => c.DataDefinitions.Any(e => e.Key.StartsWith("age")))).ToQueryString();
        string sqlActual = db.Employees.Where("""Companies.Any(DataDefinitions.Any(Key.StartsWith("age")))""").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("age", context);
        _logger.LogInformation(sql);
        sqlActual = db.Employees.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
    }

    [Fact]
    public async Task CanUseCurrentCompanyFullText()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();
        parser.Configuration.SetDefaultFields(["CurrentCompany.Name", "CurrentCompany.Location"]);

        var context = parser.GetContext(db.Employees.EntityType);

        string sqlExpected = db.Employees.Where(e => EF.Functions.Contains(e.CurrentCompany!.Name, "\"acme*\"") || EF.Functions.Contains(e.CurrentCompany!.Location!, "\"acme*\"")).ToQueryString();

        await SqlWaiter.WaitForFullTextIndexAsync(db, "ftCatalog");

        string sql = await parser.ToDynamicLinqAsync("acme", context);
        Assert.Contains("FTS.Contains(CurrentCompany.Name", sql);
        Assert.Contains("FTS.Contains(CurrentCompany.Location", sql);

        string sqlActual = db.Employees.Where(parser.ParsingConfig, sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        var results = await db.Employees.Where(parser.ParsingConfig, sql).ToListAsync(TestCancellationToken);
        Assert.Equal(2, results.Count);
    }

    [Fact]
    public async Task CanUseNavigationFields()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();

        var context = parser.GetContext(db.Companies.EntityType);

        Assert.Contains(db.Companies.EntityType.GetNavigations(), e => e.TargetEntityType == db.DataDefinitions.EntityType);

        string sqlExpected = db.Companies.Where(e => e.DataDefinitions.Any(c => c.Key == "age")).ToQueryString();
        string sqlActual = db.Companies.Where("""DataDefinitions.Any(Key.Equals("age"))""").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("datadefinitions.key:age", context);
        sqlActual = db.Companies.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);

        var query = db.Companies.AsQueryable();
        var companies = await query.Where(sql).ToListAsync(TestCancellationToken);

        Assert.Single(companies);
    }

    [Fact]
    public async Task CanUseSkipNavigationFields()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();

        var context = parser.GetContext(db.Companies.EntityType);

        Assert.Contains(db.Companies.EntityType.GetSkipNavigations(), e => e.TargetEntityType == db.Employees.EntityType);

        string sqlExpected = db.Companies.Where(e => e.Employees.Any(c => c.Salary.Equals(80_000))).ToQueryString();
        string sqlActual = db.Companies.Where("""Employees.Any(Salary.Equals(80000))""").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("employees.salary:80000", context);
        sqlActual = db.Companies.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);

        var query = db.Companies.AsQueryable();
        var companies = await query.Where(sql).ToListAsync(TestCancellationToken);

        Assert.Single(companies);
    }

    [Fact]
    public async Task CanUseLike()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();

        var context = parser.GetContext(db.Employees.EntityType);
        string sqlExpected = db.Employees.Where(e => EF.Functions.Contains(e.FullName, "\"*john*\"")).ToQueryString();
        string sqlActual = db.Employees.Where(parser.ParsingConfig, """FTS.Contains(FullName, "\"*john*\"")""").ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("john", context);
        sqlActual = db.Employees.Where(parser.ParsingConfig, sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
    }

    [Fact]
    public async Task CanGenerateSql()
    {
        var sp = GetServiceProvider();
        await using var db = await GetSampleContextWithDataAsync(sp);
        var parser = sp.GetRequiredService<SqlQueryParser>();

        var context = parser.GetContext(db.Employees.EntityType);
        context.Fields ??= [];
        context.Fields.Add(new EntityFieldInfo { Name = "age", FullName = "age", IsNumber = true, Data = { { "DataDefinitionId", 1 } } });
        Assert.NotNull(context.ValidationOptions);
        context.ValidationOptions.AllowedFields.Add("age");

        string sqlExpected = db.Employees.Where(e => e.Companies.Any(c => c.Name == "acme") && e.DataValues.Any(dv => dv.DataDefinitionId == 1 && dv.NumberValue == 30)).ToQueryString();
        string sqlActual = db.Employees.Where("""Companies.Any(Name = "acme") AND DataValues.Any(DataDefinitionId = 1 AND NumberValue = 30) """).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);
        string sql = await parser.ToDynamicLinqAsync("companies.name:acme age:30", context);
        sqlActual = db.Employees.Where(sql).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);

        var q = db.Employees.AsNoTracking();
        sql = await parser.ToDynamicLinqAsync("companies.name:acme age:30", context);
        sqlActual = q.Where(sql, db.Employees).ToQueryString();
        Assert.Equal(sqlExpected, sqlActual);

        await Assert.ThrowsAsync<ValidationException>(() => parser.ToDynamicLinqAsync("companies.description:acme", context));

        var employees = await db.Employees.Where(e => e.Title == "software developer" && e.DataValues.Any(dv => dv.DataDefinitionId == 1 && dv.NumberValue == 30))
            .ToListAsync(TestCancellationToken);

        Assert.Single(employees);
        var employee = employees.Single();
        Assert.Equal("John Doe", employee.FullName);
    }

    public static string? TryGetNationalNumber(string phoneNumber, string regionCode = "US")
    {
        var phoneNumberUtil = PhoneNumberUtil.GetInstance();
        try
        {
            return phoneNumberUtil.Parse(phoneNumber, regionCode).NationalNumber.ToString();
        }
        catch (NumberParseException)
        {
            return null;
        }
    }

    public IServiceProvider GetServiceProvider()
    {
        string sqlConnectionString = "Server=localhost;User Id=sa;Password=P@ssword1;Timeout=5;Initial Catalog=foundatio;Encrypt=False";
        SqlWaiter.Wait(sqlConnectionString);

        var services = new ServiceCollection();
        services.AddDbContext<SampleContext>((_, x) =>
        {
            x.UseSqlServer("Server=localhost;User Id=sa;Password=P@ssword1;Timeout=5;Initial Catalog=foundatio;Encrypt=False");
        }, ServiceLifetime.Scoped, ServiceLifetime.Singleton);
        var parser = new SqlQueryParser();
        parser.Configuration.UseEntityTypePropertyFilter(p => p.Name != nameof(Company.Description));
        parser.Configuration.AddQueryVisitor(new DynamicFieldVisitor());
        parser.Configuration.SetDefaultFields(["FullName"], SqlSearchOperator.Contains);
        parser.Configuration.SetFullTextFields(["Name", "FullName", "Title", "NationalPhoneNumber", "CurrentCompany.Name", "CurrentCompany.Location", "Companies.Name", "Companies.Location"]);
        services.AddSingleton(parser);
        return services.BuildServiceProvider();
    }

    public async Task<SampleContext> GetSampleContextWithDataAsync(IServiceProvider sp)
    {
        var db = sp.GetRequiredService<SampleContext>();
        var parser = sp.GetRequiredService<SqlQueryParser>();

        var phoneNumberUtil = PhoneNumberUtil.GetInstance();

        var dbParser = db.GetService<SqlQueryParser>();
        Assert.Same(parser, dbParser);
        var dbSetParser = db.Employees.GetService<SqlQueryParser>();
        Assert.Same(parser, dbSetParser);

        await db.Database.EnsureDeletedAsync();
        await db.Database.EnsureCreatedAsync();

        var company = new Company
        {
            Name = "Acme",
            DataDefinitions = [new() { Key = "age", DataType = DataType.Number }]
        };
        db.Companies.Add(company);
        db.Employees.Add(new Employee
        {
            FullName = "John Doe",
            Title = "Software Developer",
            PhoneNumber = "(214) 222-2222",
            NationalPhoneNumber = phoneNumberUtil.Parse("(214) 222-2222", "US").NationalNumber.ToString(),
            Salary = 80_000,
            Birthday = new DateOnly(1980, 1, 1),
            DataValues = [new() { Definition = company.DataDefinitions[0], NumberValue = 30 }],
            Companies = [company],
            CurrentCompany = company
        });
        db.Employees.Add(new Employee
        {
            FullName = "Jane Doe",
            Title = "Software Developer",
            PhoneNumber = "+52 55 1234 5678", // Mexico
            NationalPhoneNumber = phoneNumberUtil.Parse("+52 55 1234 5678", "US").NationalNumber.ToString(),
            Salary = 90_000,
            Birthday = new DateOnly(1972, 11, 6),
            DataValues = [new() { Definition = company.DataDefinitions[0], NumberValue = 23 }],
            Companies = [company],
            CurrentCompany = company
        });
        await db.SaveChangesAsync();

        await db.Database.ExecuteSqlRawAsync(
            @"IF FULLTEXTSERVICEPROPERTY('IsFullTextInstalled') != 1
              BEGIN
                  RAISERROR('Full-Text Search is not installed', 16, 1);
              END

              IF NOT EXISTS (SELECT * FROM sys.fulltext_catalogs WHERE name = 'ftCatalog')
              BEGIN
                  CREATE FULLTEXT CATALOG ftCatalog AS DEFAULT;
              END

              IF EXISTS (SELECT * FROM sys.fulltext_indexes WHERE object_id = OBJECT_ID('Employees'))
              BEGIN
                  DROP FULLTEXT INDEX ON Employees;
              END

              CREATE FULLTEXT INDEX ON Employees
              (
                  FullName LANGUAGE 1033,
                  NationalPhoneNumber LANGUAGE 1033,
                  Title LANGUAGE 1033
              )
              KEY INDEX PK_Employees
              ON ftCatalog
              WITH (CHANGE_TRACKING = AUTO, STOPLIST = SYSTEM);

              CREATE FULLTEXT INDEX ON Companies
              (
                  Name LANGUAGE 1033,
                  Location LANGUAGE 1033
              )
              KEY INDEX PK_Companies
              ON ftCatalog
              WITH (CHANGE_TRACKING = AUTO, STOPLIST = SYSTEM);");

        return db;
    }

    private async Task ParseAndValidateQuery(string query, string expected, bool isValid)
    {
#if ENABLE_TRACING
        var tracer = new LoggingTracer(_logger, reportPerformance: true);
#else
        var tracer = NullTracer.Instance;
#endif
        var parser = new SqlQueryParser
        {
            Tracer = tracer
        };

        IQueryNode? result;
        try
        {
            result = await parser.ParseAsync(query);
        }
        catch (FormatException ex)
        {
            Assert.False(isValid, ex.Message);
            return;
        }

        Assert.NotNull(result);
        string nodes = await DebugQueryVisitor.RunAsync(result);
        _logger.LogInformation("{Nodes}", nodes);
        var context = new SqlQueryVisitorContext
        {
            Fields =
            [
                new EntityFieldInfo { Name = "field", FullName = "field", IsNumber = true }
            ]
        };
        string generatedQuery = await GenerateSqlVisitor.RunAsync(result, context);
        Assert.Equal(expected, generatedQuery);
    }
}
