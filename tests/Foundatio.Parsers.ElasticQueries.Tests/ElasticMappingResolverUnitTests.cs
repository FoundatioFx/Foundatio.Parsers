using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Parsers.ElasticQueries.Visitors;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Xunit;
using Microsoft.Extensions.Time.Testing;
using Xunit;
using MEL = Microsoft.Extensions.Logging;

namespace Foundatio.Parsers.ElasticQueries.Tests;

public class ElasticMappingResolverUnitTests : TestWithLoggingBase, IDisposable
{
    private readonly ElasticsearchClientSettings _clientSettings;
    private readonly Inferrer _inferrer;

    public ElasticMappingResolverUnitTests(ITestOutputHelper output) : base(output)
    {
        Log.DefaultLogLevel = Microsoft.Extensions.Logging.LogLevel.Trace;
        _clientSettings = new ElasticsearchClientSettings(new Uri("http://localhost:9200"));
        _inferrer = new Inferrer(_clientSettings);
    }

    public void Dispose()
    {
        (_clientSettings as IDisposable)?.Dispose();
    }

    [Fact]
    public void GetNonAnalyzedFieldName_WithTextPropertyAndKeywordSubField_ReturnsKeywordPath()
    {
        // Arrange
        var resolver = new ElasticMappingResolver(
            CreateTextWithKeywordMapping("title"), _inferrer, () => null, logger: _logger);

        // Act
        string? result = resolver.GetNonAnalyzedFieldName("title", "keyword");

        // Assert
        Assert.NotNull(result);
        Assert.Equal("title.keyword", result);
    }

    [Fact]
    public void GetAggregationsFieldName_WithTextPropertyAndKeywordSubField_ReturnsKeywordPath()
    {
        // Arrange
        var resolver = new ElasticMappingResolver(
            CreateTextWithKeywordMapping("title"), _inferrer, () => null, logger: _logger);

        // Act
        string? result = resolver.GetAggregationsFieldName("title");

        // Assert
        Assert.NotNull(result);
        Assert.Equal("title.keyword", result);
    }

    [Fact]
    public void GetSortFieldName_WithTextPropertyAndSortSubField_ReturnsSortPath()
    {
        // Arrange
        var resolver = new ElasticMappingResolver(
            CreateTextWithKeywordAndSortMapping("title"), _inferrer, () => null, logger: _logger);

        // Act
        string? result = resolver.GetSortFieldName("title");

        // Assert
        Assert.NotNull(result);
        Assert.Equal("title.sort", result);
    }

    [Fact]
    public async Task AsyncResolverHelpers_WithMappedFields_ReturnExpectedValues()
    {
        // Arrange
        var mapping = CreateTextWithKeywordAndSortMapping("title");
        mapping.Properties!.Add("created", new DateProperty());
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(
            cancellationToken => Task.FromResult<TypeMapping?>(mapping), _inferrer, logger: _logger);

        // Act + Assert
        Assert.Equal("title", await resolver.GetResolvedFieldAsync("title", TestCancellationToken));
        Assert.Equal("title.sort", await resolver.GetSortFieldNameAsync("title", TestCancellationToken));
        Assert.Equal("title.keyword", await resolver.GetAggregationsFieldNameAsync("title", TestCancellationToken));
        Assert.True(await resolver.IsPropertyAnalyzedAsync("title", TestCancellationToken));
        Assert.True(await resolver.IsDatePropertyTypeAsync("created", TestCancellationToken));
        Assert.Equal(FieldType.Date, await resolver.GetFieldTypeAsync("created", TestCancellationToken));
    }

    [Theory]
    [InlineData("query")]
    [InlineData("sort")]
    [InlineData("aggregation")]
    [InlineData("nested")]
    [InlineData("geo")]
    [InlineData("default-field")]
    [InlineData("included-default-field")]
    public async Task AsyncParserPath_WithBlockedMappingFetch_ReturnsControl(string path)
    {
        // Arrange
        var loadStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseLoad = new TaskCompletionSource<TypeMapping?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var parser = new ElasticQueryParser(configuration =>
        {
            configuration.UseMappingsWithAsyncLoader(async cancellationToken =>
            {
                loadStarted.TrySetResult();
                return await releaseLoad.Task;
            }, _inferrer);
            if (path == "nested")
                configuration.UseNested();
            if (path == "geo")
                configuration.UseGeo(location => location);
            if (path is "default-field" or "included-default-field")
                configuration.SetDefaultFields(["title"]);
            if (path == "included-default-field")
                configuration.UseIncludes(new Dictionary<string, string> { { "value", "included" } });
        });
        using var resolver = parser.Configuration.MappingResolver!;

        // Act
        Task operation = path switch
        {
            "query" => parser.BuildQueryAsync("title:value"),
            "sort" => parser.BuildSortAsync("title"),
            "aggregation" => parser.BuildAggregationsAsync("terms:title"),
            "nested" => parser.BuildQueryAsync("items.status:active"),
            "geo" => parser.BuildQueryAsync("location:41,-87"),
            "default-field" => parser.BuildQueryAsync("value"),
            "included-default-field" => parser.BuildQueryAsync("@include:value"),
            _ => throw new ArgumentOutOfRangeException(nameof(path))
        };
        await loadStarted.Task.WaitAsync(TimeSpan.FromSeconds(1), TestCancellationToken);

        // Assert
        Assert.False(operation.IsCompleted);
        releaseLoad.SetResult(CreateAsyncParserMapping());
        await operation.WaitAsync(TimeSpan.FromSeconds(1), TestCancellationToken);
    }

    [Theory]
    [InlineData("query")]
    [InlineData("sort")]
    [InlineData("aggregation")]
    [InlineData("nested")]
    [InlineData("geo")]
    [InlineData("default-field")]
    [InlineData("included-default-field")]
    public async Task AsyncParserPath_WithMissingField_UsesOneMappingFetchPerParse(string path)
    {
        // Arrange
        var unexpectedLoad = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseUnexpectedLoad = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int fetchCount = 0;
        var parser = new ElasticQueryParser(configuration =>
        {
            configuration.UseMappingsWithAsyncLoader(async cancellationToken =>
            {
                if (Interlocked.Increment(ref fetchCount) == 1)
                {
                    return new TypeMapping
                    {
                        Properties = CreateProperties(("items", new NestedProperty { Properties = new Properties() }))
                    };
                }

                unexpectedLoad.TrySetResult();
                await releaseUnexpectedLoad.Task.WaitAsync(cancellationToken);
                return null;
            }, _inferrer);
            if (path == "nested")
                configuration.UseNested();
            if (path == "geo")
                configuration.UseGeo(location => location);
            if (path is "default-field" or "included-default-field")
                configuration.SetDefaultFields(["title"]);
            if (path == "included-default-field")
                configuration.UseIncludes(new Dictionary<string, string> { { "value", "included" } });
        });
        using var resolver = parser.Configuration.MappingResolver!;

        Task operation = path switch
        {
            "query" => parser.BuildQueryAsync("title:value"),
            "sort" => parser.BuildSortAsync("title"),
            "aggregation" => parser.BuildAggregationsAsync("terms:title"),
            "nested" => parser.BuildQueryAsync("items.status:active"),
            "geo" => parser.BuildQueryAsync("location:41,-87"),
            "default-field" => parser.BuildQueryAsync("value"),
            "included-default-field" => parser.BuildQueryAsync("@include:value"),
            _ => throw new ArgumentOutOfRangeException(nameof(path))
        };

        // Act
        Task completed = await Task.WhenAny(operation, unexpectedLoad.Task, Task.Delay(TimeSpan.FromSeconds(2), TestCancellationToken));
        releaseUnexpectedLoad.TrySetResult();
        await operation.WaitAsync(TimeSpan.FromSeconds(2), TestCancellationToken);

        // Assert
        Assert.Same(operation, completed);
        Assert.False(unexpectedLoad.Task.IsCompleted);
        Assert.Equal(1, fetchCount);
    }

    [Fact]
    public async Task ParseAsync_WhenContextIsReused_DoesNotRetainPriorParseMappingMiss()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        TypeMapping serverMapping = CreateTextOnlyMapping("title");
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            return Task.FromResult<TypeMapping?>(serverMapping);
        }, _inferrer, timeProvider, _logger);
        var parser = new ElasticQueryParser(configuration => configuration.UseMappings(resolver));
        var context = new ElasticQueryVisitorContext();

        await parser.BuildQueryAsync("dynamic:value", context);
        serverMapping = CreateTextOnlyMapping("dynamic");
        timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);

        // Act
        var query = await parser.BuildQueryAsync("dynamic:value", context);

        // Assert
        Assert.Contains("match", Serialize(query));
        Assert.Equal(2, fetchCount);
    }

    [Theory]
    [InlineData("Name:abc AND name:42")]
    [InlineData("name:42 AND Name:abc")]
    public async Task BuildQueryAsync_WithDistinctExactCasedFields_PreservesNamesAndTypes(string input)
    {
        using var resolver = new ElasticMappingResolver(() => new TypeMapping
        {
            Properties = CreateProperties(("Name", new KeywordProperty()), ("name", new LongNumberProperty()))
        });
        var parser = new ElasticQueryParser(c => c.UseMappings(resolver));

        string query = Serialize(await parser.BuildQueryAsync(input));

        Assert.Contains("\"Name\":{\"value\":\"abc\"}", query);
        Assert.Contains("\"name\":{\"value\":42}", query);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetDefaultSort_WithReusedContextAfterRefresh_UsesReplacementMapping(bool parseFirst)
    {
        TypeMapping mapping = CreateTextWithKeywordMapping("title");
        using var resolver = new ElasticMappingResolver(() => mapping);
        var context = new ElasticQueryVisitorContext { MappingResolver = resolver };
        if (parseFirst)
            await new ElasticQueryParser(c => c.UseMappings(resolver)).BuildSortAsync("title", context);

        Assert.Equal("title.keyword", new TermNode { Field = "title" }.GetDefaultSort(context).Field!.Field!.Name);
        mapping = CreateTextWithKeywordAndSortMapping("title");
        resolver.RefreshMapping();

        Assert.Equal("title.sort", new TermNode { Field = "title" }.GetDefaultSort(context).Field!.Field!.Name);
    }

    [Fact]
    public async Task GetDefaultQueryAsync_WithReusedContext_DoesNotRetainMissingMapping()
    {
        var timeProvider = new FakeTimeProvider();
        TypeMapping mapping = CreateTextOnlyMapping("other");
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(_ => Task.FromResult<TypeMapping?>(mapping), timeProvider: timeProvider);
        var context = new ElasticQueryVisitorContext { MappingResolver = resolver };
        Assert.Contains("\"term\"", Serialize(await new TermNode { Field = "title", Term = "value" }.GetDefaultQueryAsync(context)));

        mapping = CreateTextOnlyMapping("title");
        timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);

        Assert.Contains("\"match\"", Serialize(await new TermNode { Field = "title", Term = "value" }.GetDefaultQueryAsync(context)));
    }

    [Fact]
    public async Task GetDefaultAggregationAsync_WithMissingField_FetchesOncePerOperation()
    {
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(_ =>
        {
            fetchCount++;
            return Task.FromResult<TypeMapping?>(CreateTextOnlyMapping("other"));
        });
        var context = new ElasticQueryVisitorContext { MappingResolver = resolver };
        var node = new GroupNode { Field = "title", HasParens = true };
        node.SetOperationType("terms");

        Assert.NotNull(await node.GetDefaultAggregationAsync(context));

        Assert.Equal(1, fetchCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ParseAsync_WhenVisitorThrows_DiscardsOperationMappings(bool formatException)
    {
        TypeMapping mapping = CreateAsyncParserMapping();
        using var resolver = new ElasticMappingResolver(() => mapping);
        var context = new ElasticQueryVisitorContext();
        var parser = new ElasticQueryParser(c => c.UseMappings(resolver).UseGeo(_ =>
            Task.FromException<string>(formatException ? new FormatException("Invalid location") : new InvalidOperationException("Unavailable location"))));

        if (formatException)
            Assert.Null(await parser.ParseAsync("location:here", context));
        else
            await Assert.ThrowsAsync<InvalidOperationException>(() => parser.ParseAsync("location:here", context));

        mapping = CreateTextWithKeywordMapping("location");
        resolver.RefreshMapping();

        Assert.Equal("location.keyword", new TermNode { Field = "location" }.GetDefaultSort(context).Field!.Field!.Name);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetDefaultQueryAsync_WithBlockedExplicitFieldLoader_ReturnsControl(bool mapped)
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<TypeMapping?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var returned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(_ =>
        {
            Interlocked.Increment(ref fetchCount);
            started.TrySetResult();
            return release.Task;
        });
        var context = new ElasticQueryVisitorContext { MappingResolver = resolver };
        var operation = Task.Run(async () =>
        {
            var query = new TermNode { Field = "title", Term = "value" }.GetDefaultQueryAsync(context);
            returned.TrySetResult();
            return await query;
        }, TestCancellationToken);

        try
        {
            await started.Task.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);
            await returned.Task.WaitAsync(TimeSpan.FromSeconds(1), TestCancellationToken);
            Assert.False(operation.IsCompleted);
        }
        finally
        {
            release.TrySetResult(CreateTextOnlyMapping(mapped ? "title" : "other"));
            await operation.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);
        }

        Assert.Equal(1, fetchCount);
    }

    [Fact]
    public async Task GeoVisitor_WithRange_PreservesSynchronousOverride()
    {
        using var resolver = new ElasticMappingResolver(CreateAsyncParserMapping);
        var context = new ElasticQueryVisitorContext { MappingResolver = resolver };
        var syncNode = new TermRangeNode { Field = "location", Min = "40,-70", Max = "30,-60" };
        var asyncNode = new TermRangeNode { Field = "location", Min = "40,-70", Max = "30,-60" };
        var visitor = new TrackingGeoVisitor();

        visitor.Visit(syncNode, context);
        await visitor.VisitAsync(asyncNode, context);

        Assert.Equal(2, visitor.VisitCount);
        Assert.NotNull(await syncNode.GetQueryAsync());
        Assert.Equal(Serialize(await syncNode.GetQueryAsync()), Serialize(await asyncNode.GetQueryAsync()));
    }

    [Fact]
    public async Task GetSortFieldsVisitor_WithDerivedOverride_DispatchesAfterAsyncMappingLoad()
    {
        var release = new TaskCompletionSource<TypeMapping?>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(_ => release.Task);
        var context = new ElasticQueryVisitorContext { MappingResolver = resolver };
        var visitor = new TrackingSortVisitor();
        var node = new TermNode { Field = "title" };

        var operation = visitor.AcceptAsync(node, context);
        Assert.False(operation.IsCompleted);
        release.SetResult(CreateTextWithKeywordMapping("title"));
        var sorts = await operation.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);

        Assert.Equal(1, visitor.VisitCount);
        Assert.Equal(SortOrder.Desc, Assert.Single(sorts).Field!.Order);
        Assert.Null(node.GetSort());
    }

    private sealed class TrackingGeoVisitor : GeoVisitor
    {
        public int VisitCount { get; private set; }

        public override void Visit(TermRangeNode node, IQueryVisitorContext context)
        {
            VisitCount++;
            base.Visit(node, context);
        }
    }

    private sealed class TrackingSortVisitor : GetSortFieldsVisitor
    {
        public int VisitCount { get; private set; }

        public override void Visit(TermNode node, IQueryVisitorContext context)
        {
            VisitCount++;
            node.IsNegated = true;
            base.Visit(node, context);
        }
    }

    [Fact]
    public async Task BuildQueryAsync_WithFieldAlias_PreservesAliasAndUsesTargetType()
    {
        // Arrange
        var mapping = CreateTextWithKeywordMapping("title");
        mapping.Properties!.Add("heading", new FieldAliasProperty { Path = "title" });
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(
            cancellationToken => Task.FromResult<TypeMapping?>(mapping), _inferrer, logger: _logger);
        var parser = new ElasticQueryParser(configuration => configuration.UseMappings(resolver));

        // Act
        var query = await parser.BuildQueryAsync("heading:value");

        // Assert
        string json = Serialize(query);
        Assert.Contains("match", json);
        Assert.Contains("heading", json);
        Assert.DoesNotContain("\"title\"", json);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task BuildQueryAsync_WithMissingNestedLeaf_UsesKnownNestedAncestorChain(bool doubleNested)
    {
        // Arrange
        int fetchCount = 0;
        IProperty nestedMapping = doubleNested
            ? new NestedProperty
            {
                Properties = CreateProperties(("child", new NestedProperty { Properties = new Properties() }))
            }
            : new NestedProperty { Properties = new Properties() };
        var mapping = new TypeMapping
        {
            Properties = CreateProperties(((doubleNested ? "parent" : "items"), nestedMapping))
        };
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            return Task.FromResult<TypeMapping?>(mapping);
        }, _inferrer, logger: _logger);
        var parser = new ElasticQueryParser(configuration => configuration.UseMappings(resolver).UseNested());
        string field = doubleNested ? "parent.child.missing" : "items.missing";

        // Act
        var query = await parser.BuildQueryAsync($"{field}:value");

        // Assert
        string json = Serialize(query);
        Assert.Contains(doubleNested ? "parent.child" : "items", json);
        Assert.Equal(1, fetchCount);
    }

    [Fact]
    public async Task BuildQueryAsync_WithRepeatedMissingField_ResolvesMappingOncePerParse()
    {
        // Arrange
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            return Task.FromResult<TypeMapping?>(new TypeMapping { Properties = new Properties() });
        }, _inferrer, logger: _logger);
        var parser = new ElasticQueryParser(configuration => configuration.UseMappings(resolver));

        // Act
        await parser.BuildQueryAsync("missing:first OR missing:second");

        // Assert
        Assert.Equal(1, fetchCount);
    }

    [Fact]
    public async Task BuildQueryAsync_WithEscapedFieldName_UsesUnescapedMappingKey()
    {
        // Arrange
        int fetchCount = 0;
        var mapping = new TypeMapping
        {
            Properties = CreateProperties(("spaced field", new TextProperty()))
        };
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            return Task.FromResult<TypeMapping?>(mapping);
        }, _inferrer, logger: _logger);
        var parser = new ElasticQueryParser(configuration => configuration.UseMappings(resolver));

        // Act
        var query = await parser.BuildQueryAsync("spaced\\ field:value");

        // Assert
        Assert.Contains("spaced field", Serialize(query));
        Assert.Equal(1, fetchCount);
    }

    [Fact]
    public async Task BuildAggregationsAsync_PreservesParentAndSelectedSubfieldMetadataSemantics()
    {
        // Arrange
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(
            cancellationToken => Task.FromResult<TypeMapping?>(CreateTextWithKeywordMapping("title")),
            _inferrer, logger: _logger);
        var parser = new ElasticQueryParser(configuration => configuration.UseMappings(resolver));

        // Act
        var termAggregation = await parser.BuildAggregationsAsync("terms:title");
        var groupAggregation = await parser.BuildAggregationsAsync("terms:(title)");

        // Assert
        Assert.Contains("\"@field_type\":\"text\"", Serialize(termAggregation));
        Assert.Contains("\"@field_type\":\"keyword\"", Serialize(groupAggregation));
    }

    [Fact]
    public async Task BuildQueryAsync_WithUnusedMissingDefaultField_DoesNotRefreshMapping()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            return Task.FromResult<TypeMapping?>(CreateTextOnlyMapping("title"));
        }, _inferrer, timeProvider, _logger);
        var parser = new ElasticQueryParser(configuration => configuration
            .UseMappings(resolver)
            .SetDefaultFields(["missing-default"]));

        // Act
        await parser.BuildQueryAsync("title:first");
        timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);
        await parser.BuildQueryAsync("title:second");

        // Assert
        Assert.Equal(1, fetchCount);
    }

    [Fact]
    public void GetNonAnalyzedFieldName_WithKeywordProperty_ReturnsBareFieldName()
    {
        // Arrange
        var props = new Properties();
        props.Add("status", new KeywordProperty());
        var codeMapping = new TypeMapping { Properties = props };
        var resolver = new ElasticMappingResolver(codeMapping, _inferrer, () => null, logger: _logger);

        // Act
        string? result = resolver.GetNonAnalyzedFieldName("status", "keyword");

        // Assert
        Assert.NotNull(result);
        Assert.Equal("status", result);
    }

    [Fact]
    public void GetNonAnalyzedFieldName_WithTextPropertyWithoutSubFields_ReturnsBareFieldName()
    {
        // Arrange
        var resolver = new ElasticMappingResolver(
            CreateTextOnlyMapping("body"), _inferrer, () => null, logger: _logger);

        // Act
        string? result = resolver.GetNonAnalyzedFieldName("body", "keyword");

        // Assert
        Assert.NotNull(result);
        Assert.Equal("body", result);
    }

    [Fact]
    public void GetMapping_WithAliasMissingPath_ReturnsNullConsistently()
    {
        // Arrange
        var properties = CreateProperties(("alias", new FieldAliasProperty()));
        using var resolver = new ElasticMappingResolver(() => new TypeMapping { Properties = properties }, _inferrer, logger: _logger);

        // Act
        var first = resolver.GetMapping("alias", followAlias: true);
        var cached = resolver.GetMapping("alias", followAlias: true);

        // Assert
        Assert.Null(first);
        Assert.Null(cached);
    }

    [Fact]
    public void FieldMapping_LegacyConstructor_RemainsAvailable()
    {
        // Arrange
        var property = new KeywordProperty();

        // Act
        var mapping = new FieldMapping("name", property, DateTime.UtcNow, 1);

        // Assert
        Assert.Equal("name", mapping.FullPath);
        Assert.Same(property, mapping.Property);
    }

    [Fact]
    public void RefreshMapping_WhenCalled_ClearsCachedMappings()
    {
        // Arrange
        int serverFetchCount = 0;
        var resolver = new ElasticMappingResolver(() =>
        {
            int callNumber = Interlocked.Increment(ref serverFetchCount);
            return callNumber <= 1
                ? CreateTextOnlyMapping("name")
                : CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);

        // Act
        string? beforeRefresh = resolver.GetNonAnalyzedFieldName("name", "keyword");
        resolver.RefreshMapping();
        string? afterRefresh = resolver.GetNonAnalyzedFieldName("name", "keyword");

        // Assert
        Assert.NotNull(beforeRefresh);
        Assert.NotNull(afterRefresh);
        Assert.Equal("name", beforeRefresh);
        Assert.Equal("name.keyword", afterRefresh);
        Assert.True(serverFetchCount >= 2, "Server mapping should have been fetched at least twice");
    }

    [Fact]
    public void RefreshMapping_ClearsFoundCacheEntries_ForcesReResolution()
    {
        // Arrange
        int serverFetchCount = 0;
        var resolver = new ElasticMappingResolver(() =>
        {
            int callNumber = Interlocked.Increment(ref serverFetchCount);
            return callNumber == 1
                ? CreateTextOnlyMapping("name")
                : CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);

        // Act
        string? first = resolver.GetNonAnalyzedFieldName("name", "keyword");
        resolver.RefreshMapping();
        string? second = resolver.GetNonAnalyzedFieldName("name", "keyword");

        // Assert
        Assert.NotNull(first);
        Assert.NotNull(second);
        Assert.Equal("name", first);
        Assert.Equal("name.keyword", second);
    }

    [Fact]
    public void GetNonAnalyzedFieldName_WithCodeAndServerMerge_ReturnsKeywordSubField()
    {
        // Arrange
        var resolver = new ElasticMappingResolver(
            CreateTextWithKeywordMapping("name"), _inferrer,
            () => CreateTextOnlyMapping("name"), logger: _logger);
        resolver.RefreshMapping();

        // Act
        string? result = resolver.GetNonAnalyzedFieldName("name", "keyword");

        // Assert
        Assert.NotNull(result);
        Assert.Equal("name.keyword", result);
    }

    [Fact]
    public void GetNonAnalyzedFieldName_AfterRefreshAndServerMappingChange_ReturnsUpdatedKeywordPath()
    {
        // Arrange
        int callCount = 0;
        var resolver = new ElasticMappingResolver(
            CreateTextOnlyMapping("name"), _inferrer, () =>
            {
                int callNumber = Interlocked.Increment(ref callCount);
                return callNumber <= 1 ? null : CreateTextWithKeywordMapping("name");
            }, logger: _logger);

        // Act
        string? initial = resolver.GetNonAnalyzedFieldName("name", "keyword");
        resolver.RefreshMapping();
        string? updated = resolver.GetNonAnalyzedFieldName("name", "keyword");

        // Assert
        Assert.NotNull(initial);
        Assert.NotNull(updated);
        Assert.Equal("name", initial);
        Assert.Equal("name.keyword", updated);
    }

    [Fact]
    public async Task ConcurrentGetMappingAndRefreshMapping_UnderContention_AlwaysReturnsKeywordPath()
    {
        // Arrange
        var resolver = new ElasticMappingResolver(
            CreateTextWithKeywordMapping("name"), _inferrer, () =>
            {
                Thread.Yield();
                return CreateTextWithKeywordMapping("name");
            }, logger: _logger);
        const int iterations = 200;
        using var barrier = new Barrier(3);

        // Act
        var readerTask = Task.Run(() =>
        {
            barrier.SignalAndWait(TestCancellationToken);
            for (int i = 0; i < iterations; i++)
            {
                string? result = resolver.GetNonAnalyzedFieldName("name", "keyword");
                Assert.NotNull(result);
                Assert.Equal("name.keyword", result);
            }
        }, TestCancellationToken);

        var aggregationReaderTask = Task.Run(() =>
        {
            barrier.SignalAndWait(TestCancellationToken);
            for (int i = 0; i < iterations; i++)
            {
                string? result = resolver.GetAggregationsFieldName("name");
                Assert.NotNull(result);
                Assert.Equal("name.keyword", result);
            }
        }, TestCancellationToken);

        var refreshTask = Task.Run(() =>
        {
            barrier.SignalAndWait(TestCancellationToken);
            for (int i = 0; i < iterations; i++)
            {
                resolver.RefreshMapping();
                Thread.Yield();
            }
        }, TestCancellationToken);

        // Assert
        await Task.WhenAll(readerTask, aggregationReaderTask, refreshTask);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RefreshMapping_DuringInFlightRefresh_DiscardsSupersededResult(bool throwException)
    {
        // Arrange
        using var fetchStarted = new ManualResetEventSlim(false);
        using var releaseFetch = new ManualResetEventSlim(false);
        int fetchCount = 0;
        TypeMapping serverMapping = CreateTextWithKeywordMapping("name");
        using var resolver = new ElasticMappingResolver(() =>
        {
            int callNumber = Interlocked.Increment(ref fetchCount);
            TypeMapping capturedMapping = serverMapping;
            if (callNumber == 2)
            {
                fetchStarted.Set();
                releaseFetch.Wait(TimeSpan.FromSeconds(30));
                if (throwException)
                    throw new InvalidOperationException("Elasticsearch is unavailable");
            }

            return capturedMapping;
        }, _inferrer, logger: _logger);

        Assert.True(resolver.GetMapping("name")?.Found);
        var staleLookup = Task.Run(() => resolver.GetMapping("idx.keyword-000001"));
        Assert.True(fetchStarted.Wait(TimeSpan.FromSeconds(10), TestCancellationToken));

        serverMapping = CreateDynamicCustomFieldMapping("name", "keyword-000001", new KeywordProperty());
        resolver.RefreshMapping();

        // Act
        FieldMapping? staleResult;
        FieldMapping? refreshedResult;
        try
        {
            staleResult = await staleLookup;
            refreshedResult = resolver.GetMapping("idx.keyword-000001");
        }
        finally
        {
            releaseFetch.Set();
        }

        // Assert
        Assert.False(staleResult?.Found);
        Assert.True(refreshedResult?.Found);
        Assert.Equal(3, fetchCount);
    }

    [Fact]
    public async Task RefreshMapping_DuringAsyncRefresh_DiscardsSupersededResult()
    {
        // Arrange
        var fetchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFetch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int fetchCount = 0;
        TypeMapping serverMapping = CreateTextWithKeywordMapping("name");
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
        {
            int callNumber = Interlocked.Increment(ref fetchCount);
            TypeMapping capturedMapping = serverMapping;
            if (callNumber == 2)
            {
                fetchStarted.TrySetResult();
                await releaseFetch.Task.WaitAsync(cancellationToken);
            }

            return capturedMapping;
        }, _inferrer, logger: _logger);

        Assert.True((await resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken))?.Found);
        var staleLookup = resolver.GetMappingAsync("idx.keyword-000001", cancellationToken: TestCancellationToken).AsTask();
        await fetchStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);

        serverMapping = CreateDynamicCustomFieldMapping("name", "keyword-000001", new KeywordProperty());
        resolver.RefreshMapping();

        // Act
        FieldMapping? staleResult;
        FieldMapping? refreshedResult;
        try
        {
            staleResult = await staleLookup;
            refreshedResult = await resolver.GetMappingAsync("idx.keyword-000001", cancellationToken: TestCancellationToken);
        }
        finally
        {
            releaseFetch.TrySetResult();
        }

        // Assert
        Assert.False(staleResult?.Found);
        Assert.True(refreshedResult?.Found);
        Assert.Equal(3, fetchCount);
    }

    [Fact]
    public void GetMapping_WithResolvedField_DoesNotRefetchServerMapping()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, timeProvider: timeProvider, logger: _logger);

        // Act
        resolver.GetNonAnalyzedFieldName("name", "keyword");
        int afterColdStart = fetchCount;

        timeProvider.Advance(TimeSpan.FromSeconds(30));
        resolver.GetNonAnalyzedFieldName("name", "keyword");

        // Assert
        Assert.Equal(1, afterColdStart);
        Assert.Equal(afterColdStart, fetchCount);
    }

    [Fact]
    public void GetMapping_WithUnknownFieldOnColdStart_FetchesServerMappingOnce()
    {
        // Arrange
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);

        // Act
        var mapping = resolver.GetMapping("missing");

        // Assert
        Assert.False(mapping?.Found);
        Assert.Equal(1, fetchCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetMapping_WithUnchangedServerRevision_PreservesResolvedFields(bool asynchronous)
    {
        var timeProvider = new FakeTimeProvider();
        int fetches = 0;
        TypeMapping Load()
        {
            fetches++;
            return CreateTextWithKeywordMapping("name");
        }

        using var resolver = asynchronous
            ? ElasticMappingResolver.CreateWithAsyncLoader(_ => Task.FromResult<TypeMapping?>(Load()), _inferrer, timeProvider)
            : new ElasticMappingResolver(Load, _inferrer, timeProvider);
        resolver.ServerMappingRevisionResolver = _ => "index-uuid:1";

        var original = await ResolveAsync("name.keyword");
        Assert.True(original?.Found);
        for (int i = 0; i < 3; i++)
        {
            Assert.False((await ResolveAsync("missing"))?.Found);
            Assert.Same(original, await ResolveAsync("name.keyword"));
            Assert.False((await ResolveAsync("another-missing"))?.Found);
            Assert.Equal(i + 2, fetches);
            timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);
        }

        async ValueTask<FieldMapping?> ResolveAsync(string field) => asynchronous
            ? await resolver.GetMappingAsync(field, cancellationToken: TestCancellationToken)
            : resolver.GetMapping(field);
    }

    [Theory]
    [InlineData("index-uuid:2", false)]
    [InlineData("new-index-uuid:1", false)]
    [InlineData("INDEX-UUID:1", false)]
    [InlineData(null, false)]
    [InlineData("", false)]
    [InlineData("index-uuid:1", true)]
    public async Task GetMapping_WithChangedOrInvalidatedServerRevision_RebuildsMapping(string? revision, bool explicitRefresh)
    {
        var mapping = CreateTextWithKeywordMapping("name");
        string? currentRevision = "index-uuid:1";
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(_ => Task.FromResult<TypeMapping?>(mapping), _inferrer);
        resolver.ServerMappingRevisionResolver = _ => currentRevision;
        var original = await resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken);

        mapping = new TypeMapping { Properties = CreateProperties(("name", new KeywordProperty()), ("new-field", new BooleanProperty())) };
        currentRevision = revision;
        if (explicitRefresh)
            resolver.RefreshMapping();

        Assert.True((await resolver.GetMappingAsync("new-field", cancellationToken: TestCancellationToken))?.Found);
        var updated = await resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken);
        Assert.NotSame(original, updated);
        Assert.IsType<KeywordProperty>(updated?.Property);
    }

    [Fact]
    public void GetMapping_WithoutServerRevision_RebuildsMutatedMapping()
    {
        var mapping = CreateTextWithKeywordMapping("name");
        using var resolver = new ElasticMappingResolver(() => mapping, _inferrer);
        var original = resolver.GetMapping("name");

        mapping.Properties!["name"] = new KeywordProperty();
        mapping.Properties.Add("new-field", new BooleanProperty());

        Assert.True(resolver.GetMapping("new-field")?.Found);
        Assert.NotSame(original, resolver.GetMapping("name"));
        Assert.IsType<KeywordProperty>(resolver.GetMappingProperty("name"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetMapping_WithFailingServerRevisionResolver_PreservesMappingAndRetries(bool asynchronous)
    {
        var timeProvider = new FakeTimeProvider();
        var mapping = CreateTextWithKeywordMapping("name");
        using var resolver = asynchronous
            ? ElasticMappingResolver.CreateWithAsyncLoader(_ => Task.FromResult<TypeMapping?>(mapping), _inferrer, timeProvider)
            : new ElasticMappingResolver(() => mapping, _inferrer, timeProvider);
        bool fail = false;
        resolver.ServerMappingRevisionResolver = _ => fail ? throw new InvalidOperationException("Revision unavailable") : "index-uuid:1";
        var original = await ResolveAsync("name");

        fail = true;
        mapping = new TypeMapping { Properties = CreateProperties(("new-field", new BooleanProperty())) };
        Assert.False((await ResolveAsync("new-field"))?.Found);
        Assert.Same(original, await ResolveAsync("name"));

        fail = false;
        resolver.ServerMappingRevisionResolver = _ => "index-uuid:2";
        timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);
        Assert.True((await ResolveAsync("new-field"))?.Found);

        async ValueTask<FieldMapping?> ResolveAsync(string field) => asynchronous
            ? await resolver.GetMappingAsync(field, cancellationToken: TestCancellationToken)
            : resolver.GetMapping(field);
    }

    [Fact]
    public void GetMapping_WithChangedResolvedField_RequiresExplicitRefresh()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        var serverMapping = CreateTextWithKeywordMapping("name");
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            return serverMapping;
        }, _inferrer, timeProvider: timeProvider, logger: _logger);

        Assert.IsType<TextProperty>(resolver.GetMappingProperty("name"));
        serverMapping = new TypeMapping { Properties = CreateProperties(("name", new KeywordProperty())) };
        timeProvider.Advance(TimeSpan.FromHours(1));

        // Act
        var staleProperty = resolver.GetMappingProperty("name");
        resolver.RefreshMapping();
        var refreshedProperty = resolver.GetMappingProperty("name");

        // Assert
        Assert.IsType<TextProperty>(staleProperty);
        Assert.IsType<KeywordProperty>(refreshedProperty);
        Assert.Equal(2, fetchCount);
    }

    [Fact]
    public void RefreshMapping_WhenCalled_RefetchesServerMapping()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, timeProvider: timeProvider, logger: _logger);

        resolver.GetNonAnalyzedFieldName("name", "keyword");
        int afterColdStart = fetchCount;

        // Act
        resolver.RefreshMapping();
        resolver.GetNonAnalyzedFieldName("name", "keyword");

        // Assert
        Assert.Equal(afterColdStart + 1, fetchCount);
    }

    [Fact]
    public void IsNestedPropertyType_WithNestedFieldCreatedAfterColdStartFetch_ReturnsTrue()
    {
        // Arrange - a dynamic template creates idx.nested-000001 only after the first document is indexed,
        // which is always after the resolver has already loaded the mapping at least once.
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var serverMapping = CreateTextWithKeywordMapping("field1");
        using var resolver = new ElasticMappingResolver(() => serverMapping, _inferrer, timeProvider: timeProvider, logger: _logger);

        Assert.Equal("field1.keyword", resolver.GetNonAnalyzedFieldName("field1", "keyword"));

        // Act
        timeProvider.Advance(TimeSpan.FromSeconds(1));
        serverMapping = CreateDynamicCustomFieldMapping("field1", "nested-000001", new NestedProperty { Properties = CreateProperties(("value", new KeywordProperty())) });

        // Assert
        Assert.True(resolver.IsNestedPropertyType("idx.nested-000001"));
        Assert.Equal("idx.nested-000001.value", resolver.GetResolvedField("idx.nested-000001.value"));
    }

    [Fact]
    public void GetSortFieldName_WithKeywordSubFieldCreatedAfterColdStartFetch_ReturnsKeywordSubField()
    {
        // Arrange - sorting on a text field without resolving its keyword sub field produces an
        // "Fielddata is disabled" error from Elasticsearch, so a stale mapping is a hard failure here.
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var serverMapping = CreateTextWithKeywordMapping("field1");
        using var resolver = new ElasticMappingResolver(() => serverMapping, _inferrer, timeProvider: timeProvider, logger: _logger);

        resolver.GetNonAnalyzedFieldName("field1", "keyword");

        // Act
        timeProvider.Advance(TimeSpan.FromSeconds(1));
        serverMapping = CreateDynamicCustomFieldMapping("field1", "string-000001",
            new TextProperty { Fields = CreateProperties(("keyword", new KeywordProperty { IgnoreAbove = 256 })) });

        // Assert
        Assert.Equal("idx.string-000001.keyword", resolver.GetSortFieldName("idx.string-000001"));
    }

    [Fact]
    public void GetMapping_WithUnmappedFieldWithinUnmappedRefreshInterval_DoesNotRefetchServerMapping()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, timeProvider: timeProvider, logger: _logger);

        resolver.GetMapping("name");
        Assert.Equal(1, fetchCount);

        // Act
        resolver.GetMapping("missing_one");
        int afterFirstMiss = fetchCount;

        timeProvider.Advance(TimeSpan.FromSeconds(1));
        resolver.GetMapping("missing_two");

        // Assert
        Assert.Equal(2, afterFirstMiss);
        Assert.Equal(afterFirstMiss, fetchCount);
    }

    [Fact]
    public void GetMapping_WithContinuousDistinctMisses_AttemptsAtMostOncePerRefreshInterval()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, timeProvider: timeProvider, logger: _logger);

        Assert.True(resolver.GetMapping("name")?.Found);

        // Act - twelve five-second windows model one minute of continuous attacker-controlled misses.
        for (int interval = 0; interval < 12; interval++)
        {
            for (int miss = 0; miss < 25; miss++)
                Assert.False(resolver.GetMapping($"missing_{interval}_{miss}")?.Found);

            if (interval < 11)
                timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);
        }

        // Assert - one cold-start fetch plus at most twelve automatic reload attempts.
        Assert.Equal(13, fetchCount);
    }

    [Fact]
    public void GetMapping_WhenTimeProviderTimestampStartsAtZero_ThrottlesRepeatedMisses()
    {
        // Arrange
        var timeProvider = new ZeroOriginTimeProvider();
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, timeProvider, _logger);

        Assert.True(resolver.GetMapping("name")?.Found);

        // Act
        Assert.False(resolver.GetMapping("missing1")?.Found);
        Assert.False(resolver.GetMapping("missing2")?.Found);

        // Assert
        Assert.Equal(2, fetchCount);

        timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);
        Assert.False(resolver.GetMapping("missing3")?.Found);
        Assert.Equal(3, fetchCount);
    }

    [Fact]
    public void GetMapping_WithNewFieldAfterUnrelatedMiss_RefreshesAtUnmappedFieldInterval()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        var serverMapping = CreateTextWithKeywordMapping("name");
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            return serverMapping;
        }, _inferrer, timeProvider: timeProvider, logger: _logger);

        Assert.True(resolver.GetMapping("name")?.Found);
        Assert.False(resolver.GetMapping("typo")?.Found);

        serverMapping = CreateDynamicCustomFieldMapping("name", "keyword-000001", new KeywordProperty());
        timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);

        // Act
        var mapping = resolver.GetMapping("idx.keyword-000001");

        // Assert
        Assert.True(mapping?.Found);
        Assert.Equal(3, fetchCount);
    }

    [Fact]
    public void GetMapping_WithCachedMissAfterFieldIsCreated_ResolvesFieldOnNextLookup()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var serverMapping = CreateTextWithKeywordMapping("name");
        using var resolver = new ElasticMappingResolver(() => serverMapping, _inferrer, timeProvider: timeProvider, logger: _logger);

        var beforeCreate = resolver.GetMapping("idx.keyword-000001");
        Assert.NotNull(beforeCreate);
        Assert.False(beforeCreate.Found);

        // Act
        serverMapping = CreateDynamicCustomFieldMapping("name", "keyword-000001", new KeywordProperty());
        timeProvider.Advance(TimeSpan.FromSeconds(10));
        var afterCreate = resolver.GetMapping("idx.keyword-000001");

        // Assert
        Assert.NotNull(afterCreate);
        Assert.True(afterCreate.Found);
        Assert.Equal("idx.keyword-000001", afterCreate.FullPath);
    }

    [Fact]
    public void RefreshMapping_WithNewlyCreatedField_ResolvesFieldWithoutWaitingForThrottle()
    {
        // Arrange - arm the unmapped field throttle before the field exists.
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var serverMapping = CreateTextWithKeywordMapping("name");
        using var resolver = new ElasticMappingResolver(() => serverMapping, _inferrer, timeProvider: timeProvider, logger: _logger);

        Assert.False(resolver.GetMapping("name.missing")!.Found);
        Assert.False(resolver.GetMapping("idx.keyword-000001")!.Found);

        serverMapping = CreateDynamicCustomFieldMapping("name", "keyword-000001", new KeywordProperty());
        Assert.False(resolver.GetMapping("idx.keyword-000001")!.Found);

        // Act
        resolver.RefreshMapping();
        var mapping = resolver.GetMapping("idx.keyword-000001");

        // Assert
        Assert.NotNull(mapping);
        Assert.True(mapping.Found);
    }

    [Fact]
    public void GetMapping_WhenServerMappingFuncThrows_DoesNotRefetchOnEveryLookup()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            throw new InvalidOperationException("Elasticsearch is unavailable");
        }, _inferrer, timeProvider: timeProvider, logger: _logger);

        // Act
        for (int i = 0; i < 25; i++)
            Assert.False(resolver.GetMapping($"field_{i}")!.Found);

        // Assert - the failed cold start also arms the miss throttle, so one lookup cannot immediately retry.
        Assert.Equal(1, fetchCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void GetMapping_WithContinuousFailedRefreshes_AttemptsAtMostOncePerRefreshInterval(bool throwException)
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        bool failRefresh = false;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            if (!failRefresh)
                return CreateTextWithKeywordMapping("name");

            if (throwException)
                throw new InvalidOperationException("Elasticsearch is unavailable");

            return null;
        }, _inferrer, timeProvider, _logger);

        Assert.True(resolver.GetMapping("name")?.Found);
        failRefresh = true;

        // Act
        for (int interval = 0; interval < 12; interval++)
        {
            for (int miss = 0; miss < 25; miss++)
                Assert.False(resolver.GetMapping($"missing_{interval}_{miss}")?.Found);

            Assert.True(resolver.GetMapping("name")?.Found);
            if (interval < 11)
                timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);
        }

        // Assert - failures preserve the known mapping and obey the same ceiling as successful reloads.
        Assert.Equal(13, fetchCount);
    }

    [Fact]
    public void RefreshMapping_WithinMissCooldown_PerformsUnthrottledHardRefresh()
    {
        // Arrange
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, new FakeTimeProvider(DateTimeOffset.UtcNow), _logger);

        // Act
        Assert.True(resolver.GetMapping("name")?.Found); // cold start
        Assert.False(resolver.GetMapping("missing")?.Found); // automatic miss reload
        resolver.RefreshMapping();
        Assert.True(resolver.GetMapping("name")?.Found); // explicit hard refresh

        // Assert
        Assert.Equal(3, fetchCount);
    }

    [Fact]
    public void RefreshMapping_AfterTargetRecreation_DiscardsLastKnownGoodMapping()
    {
        // Arrange
        TypeMapping? serverMapping = CreateTextOnlyMapping("name");
        using var resolver = new ElasticMappingResolver(() => serverMapping, _inferrer,
            new FakeTimeProvider(DateTimeOffset.UtcNow), _logger);

        Assert.Equal("name", resolver.GetNonAnalyzedFieldName("name", "keyword"));

        // Automatic failure during the deletion gap retains mapping A.
        serverMapping = null;
        Assert.False(resolver.GetMapping("missing")?.Found);
        Assert.Equal("name", resolver.GetNonAnalyzedFieldName("name", "keyword"));

        // Act - deletion invalidation discards A, and recreation invalidation bypasses the failed-miss cooldown.
        resolver.RefreshMapping();
        Assert.False(resolver.GetMapping("name")?.Found);

        serverMapping = CreateTextWithKeywordMapping("name");
        resolver.RefreshMapping();
        string? recreatedField = resolver.GetNonAnalyzedFieldName("name", "keyword");

        // Assert
        Assert.Equal("name.keyword", recreatedField);
    }

    [Fact]
    public void GetMapping_WhenAutomaticRefreshReturnsNull_PreservesLastKnownGoodMapping()
    {
        // Arrange
        int fetchCount = 0;
        TypeMapping? serverMapping = CreateTextWithKeywordMapping("name");
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            return serverMapping;
        }, _inferrer, new FakeTimeProvider(DateTimeOffset.UtcNow), _logger);

        Assert.True(resolver.GetMapping("name")?.Found);
        serverMapping = null;

        // Act
        Assert.False(resolver.GetMapping("missing")?.Found);
        var knownMapping = resolver.GetMapping("name");

        // Assert
        Assert.True(knownMapping?.Found);
        Assert.Equal(2, fetchCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void GetMapping_AfterFailedMissRefresh_RetriesAfterInterval(bool throwException)
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        bool failRefresh = false;
        TypeMapping serverMapping = CreateTextWithKeywordMapping("name");
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            if (failRefresh)
            {
                if (throwException)
                    throw new InvalidOperationException("Elasticsearch is unavailable");

                return null;
            }

            return serverMapping;
        }, _inferrer, timeProvider, _logger);

        Assert.True(resolver.GetMapping("name")?.Found);
        failRefresh = true;
        Assert.False(resolver.GetMapping("missing")?.Found);

        serverMapping = CreateDynamicCustomFieldMapping("name", "keyword-000001", new KeywordProperty());
        failRefresh = false;

        // Act
        Assert.False(resolver.GetMapping("idx.keyword-000001")?.Found);
        timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);
        var mapping = resolver.GetMapping("idx.keyword-000001");

        // Assert
        Assert.True(mapping?.Found);
        Assert.Equal(3, fetchCount);
    }

    [Fact]
    public void GetMapping_WithFailedMissRefresh_AttemptsOneReload()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        bool serverUnavailable = false;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            if (serverUnavailable)
                throw new InvalidOperationException("Elasticsearch is unavailable");

            return CreateTextWithKeywordMapping("name");
        }, _inferrer, timeProvider: timeProvider, logger: _logger);

        Assert.True(resolver.GetMapping("name")?.Found);
        serverUnavailable = true;

        // Act
        var mapping = resolver.GetMapping("missing");

        // Assert
        Assert.False(mapping?.Found);
        Assert.Equal(2, fetchCount);
    }

    [Fact]
    public async Task GetMappingAsync_WithConcurrentInitialLookups_SharesOneFetch()
    {
        // Arrange
        var fetchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFetch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            fetchStarted.TrySetResult();
            await releaseFetch.Task.WaitAsync(cancellationToken);
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);

        // Act
        var lookups = Enumerable.Range(0, 100)
            .Select(_ => resolver.GetMappingAsync("name").AsTask())
            .ToArray();
        await fetchStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);

        // Assert
        Assert.Equal(1, Volatile.Read(ref fetchCount));
        Assert.All(lookups, task => Assert.False(task.IsCompleted));

        releaseFetch.TrySetResult();
        await Task.WhenAll(lookups);

        Assert.Equal(1, fetchCount);
        Assert.All(lookups, task => Assert.True(task.Result?.Found));
    }

    [Fact]
    public async Task GetMappingAsync_WithAsyncOnlyLoader_StartsLoadInline()
    {
        // Arrange
        int callerThread = Environment.CurrentManagedThreadId;
        int loaderThread = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(cancellationToken =>
        {
            loaderThread = Environment.CurrentManagedThreadId;
            return Task.FromResult<TypeMapping?>(CreateTextWithKeywordMapping("name"));
        }, _inferrer, logger: _logger);

        // Act
        var mapping = await resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken);

        // Assert
        Assert.True(mapping?.Found);
        Assert.Equal(callerThread, loaderThread);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetMapping_WithBothLoaders_UsesLoaderMatchingCaller(bool typed)
    {
        // Arrange
        int syncFetches = 0;
        int asyncFetches = 0;
        int? syncFetchThread = null;
        TypeMapping? Load()
        {
            syncFetches++;
            syncFetchThread = Environment.CurrentManagedThreadId;
            return CreateTextOnlyMapping("title");
        }
        Task<TypeMapping?> LoadAsync(CancellationToken cancellationToken)
        {
            asyncFetches++;
            return Task.FromResult<TypeMapping?>(CreateTextOnlyMapping("title"));
        }
        using var resolver = typed
            ? ElasticMappingResolver.CreateWithLoaders<object>(_ => { }, _inferrer, Load, LoadAsync, logger: _logger)
            : ElasticMappingResolver.CreateWithLoaders(Load, LoadAsync, _inferrer, logger: _logger);

        // Act
        int callerThread = Environment.CurrentManagedThreadId;
        var synchronous = resolver.GetMapping("title");
        resolver.RefreshMapping();
        var asynchronous = await resolver.GetMappingAsync("title", cancellationToken: TestCancellationToken);

        // Assert
        Assert.True(synchronous?.Found);
        Assert.True(asynchronous?.Found);
        Assert.Equal(callerThread, syncFetchThread);
        Assert.Equal(1, syncFetches);
        Assert.Equal(1, asyncFetches);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetMapping_WithBothLoadersDuringAsyncLoad_DoesNotWaitForAsyncLoad(bool reload)
    {
        // Arrange
        var releaseAsyncLoad = new TaskCompletionSource<TypeMapping?>();
        var serverMapping = CreateTextOnlyMapping("title");
        int fetches = 0;
        using var resolver = ElasticMappingResolver.CreateWithLoaders(() =>
        {
            fetches++;
            return serverMapping;
        }, _ => releaseAsyncLoad.Task, _inferrer, logger: _logger);
        resolver.MappingRefreshWaitTimeout = TimeSpan.FromSeconds(1);
        if (reload)
            Assert.True(resolver.GetMapping("title")?.Found);

        serverMapping = CreateTextOnlyMapping("dynamic");
        fetches = 0;
        var asynchronous = resolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken).AsTask();
        Assert.False(asynchronous.IsCompleted);

        // Act
        var synchronous = resolver.GetMapping("dynamic");

        // Assert
        Assert.True(synchronous?.Found);
        Assert.True((await asynchronous.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken))?.Found);

        // The late asynchronous result finishes on the releasing thread and must not replace the published mapping.
        await Task.Run(() => releaseAsyncLoad.SetResult(CreateTextOnlyMapping("other")), TestCancellationToken);
        Assert.True(resolver.GetMapping("dynamic")?.Found);
        Assert.Equal(1, fetches);
    }

    [Fact]
    public async Task GetMapping_WithBothLoadersAndConcurrentCallersDuringAsyncLoad_LoadsSynchronouslyOnce()
    {
        // Arrange
        var releaseAsyncLoad = new TaskCompletionSource<TypeMapping?>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseLoad = new ManualResetEventSlim();
        int fetches = 0;
        using var resolver = ElasticMappingResolver.CreateWithLoaders(() =>
        {
            Interlocked.Increment(ref fetches);
            releaseLoad.Wait(TimeSpan.FromSeconds(5), TestCancellationToken);
            return CreateTextOnlyMapping("title");
        }, _ => releaseAsyncLoad.Task, _inferrer, logger: _logger);
        resolver.MappingRefreshWaitTimeout = TimeSpan.FromSeconds(5);
        var asynchronous = resolver.GetMappingAsync("title", cancellationToken: TestCancellationToken).AsTask();
        using var callersReady = new CountdownEvent(4);

        // Act
        var callers = Enumerable.Range(0, 4).Select(_ => Task.Factory.StartNew(() =>
        {
            callersReady.Signal();
            return resolver.GetMapping("title");
        }, TestCancellationToken, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();
        callersReady.Wait(TimeSpan.FromSeconds(5), TestCancellationToken);
        await Task.Delay(100, TestCancellationToken);
        releaseLoad.Set();
        var mappings = await Task.WhenAll(callers).WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);

        // Assert
        Assert.All(mappings, mapping => Assert.True(mapping?.Found));
        Assert.True((await asynchronous)?.Found);
        Assert.Equal(1, fetches);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetMapping_WithBothLoadersAndFailedSynchronousLoad_UsesAsyncResult(bool throwException)
    {
        // Arrange
        var releaseAsyncLoad = new TaskCompletionSource<TypeMapping?>(TaskCreationOptions.RunContinuationsAsynchronously);
        int fetches = 0;
        int asyncFetches = 0;
        using var resolver = ElasticMappingResolver.CreateWithLoaders(() =>
        {
            fetches++;
            return throwException ? throw new InvalidOperationException("Mapping unavailable") : null;
        }, _ =>
        {
            asyncFetches++;
            return releaseAsyncLoad.Task;
        }, _inferrer, logger: _logger);
        resolver.MappingRefreshWaitTimeout = TimeSpan.FromMilliseconds(100);
        var asynchronous = resolver.GetMappingAsync("title", cancellationToken: TestCancellationToken).AsTask();

        // Act
        var timedOut = resolver.GetMapping("title");
        var timedOutAgain = resolver.GetMapping("title");
        bool completedByFailure = asynchronous.IsCompleted;
        releaseAsyncLoad.SetResult(CreateTextOnlyMapping("title"));

        // Assert
        Assert.False(timedOut?.Found);
        Assert.False(timedOutAgain?.Found);
        Assert.False(completedByFailure);
        Assert.True((await asynchronous.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken))?.Found);
        Assert.True(resolver.GetMapping("title")?.Found);
        Assert.Equal(1, fetches);
        Assert.Equal(1, asyncFetches);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetMapping_WithBothLoadersAndFailedAsyncLoad_UsesSynchronousResult(bool reload)
    {
        // Arrange
        var releaseAsyncLoad = new TaskCompletionSource<TypeMapping?>();
        var serverMapping = CreateTextOnlyMapping("title");
        bool failAsyncLoad = false;
        using var resolver = ElasticMappingResolver.CreateWithLoaders(() =>
        {
            if (failAsyncLoad)
            {
                var failure = new Thread(() => releaseAsyncLoad.SetException(new InvalidOperationException("Mapping unavailable")));
                failure.Start();
                failure.Join();
            }

            return serverMapping;
        }, _ => releaseAsyncLoad.Task, _inferrer, logger: _logger);
        if (reload)
            Assert.True(resolver.GetMapping("title")?.Found);

        serverMapping = CreateTextOnlyMapping("dynamic");
        failAsyncLoad = true;
        var asynchronous = resolver.GetMappingAsync("dynamic", cancellationToken: TestCancellationToken).AsTask();

        // Act
        var synchronous = resolver.GetMapping("dynamic");

        // Assert
        Assert.True(synchronous?.Found);
        Assert.True((await asynchronous.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken))?.Found);
    }

    [Fact]
    public async Task GetMapping_WithBothLoadersFailing_ThrottlesNextLoad()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider();
        var releaseAsyncLoad = new TaskCompletionSource<TypeMapping?>(TaskCreationOptions.RunContinuationsAsynchronously);
        int fetches = 0;
        using var resolver = ElasticMappingResolver.CreateWithLoaders(() =>
        {
            fetches++;
            releaseAsyncLoad.TrySetResult(null);
            return null;
        }, _ => releaseAsyncLoad.Task, _inferrer, timeProvider, _logger);
        var asynchronous = resolver.GetMappingAsync("title", cancellationToken: TestCancellationToken).AsTask();

        // Act
        var synchronous = resolver.GetMapping("title");
        var throttled = resolver.GetMapping("title");
        int fetchesBeforeInterval = fetches;
        timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);
        resolver.GetMapping("title");

        // Assert
        Assert.False(synchronous?.Found);
        Assert.False(throttled?.Found);
        Assert.False((await asynchronous.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken))?.Found);
        Assert.Equal(1, fetchesBeforeInterval);
        Assert.Equal(2, fetches);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetMapping_WithBothLoadersRunning_DiscardsResultsAfterRefreshOrDispose(bool dispose)
    {
        // Arrange
        var releaseAsyncLoad = new TaskCompletionSource<TypeMapping?>();
        int fetches = 0;
        ElasticMappingResolver? resolver = null;
        resolver = ElasticMappingResolver.CreateWithLoaders(() =>
        {
            if (++fetches > 1)
                return CreateTextOnlyMapping("current");

            if (dispose)
                resolver!.Dispose();
            else
                resolver!.RefreshMapping();

            return CreateTextOnlyMapping("stale");
        }, _ => releaseAsyncLoad.Task, _inferrer, logger: _logger);
        using var _ = resolver;
        var asynchronous = resolver.GetMappingAsync("stale", cancellationToken: TestCancellationToken).AsTask();

        // Act
        var synchronous = resolver.GetMapping("stale");
        await Task.Run(() => releaseAsyncLoad.SetResult(CreateTextOnlyMapping("stale")), TestCancellationToken);

        // Assert
        Assert.False(synchronous?.Found);
        Assert.False((await asynchronous.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken))?.Found);
        Assert.Equal(!dispose, resolver.GetMapping("current")?.Found);
    }

    [Fact]
    public async Task GetMapping_WithBothLoadersAndTimeProvider_ThrottlesMissingFieldReloads()
    {
        // Arrange
        var timeProvider = new FakeTimeProvider();
        int fetches = 0;
        TypeMapping? Load()
        {
            fetches++;
            return CreateTextOnlyMapping("title");
        }
        using var resolver = ElasticMappingResolver.CreateWithLoaders(Load, _ => Task.FromResult(Load()), _inferrer, timeProvider, _logger);
        Assert.True(resolver.GetMapping("title")?.Found);

        // Act
        resolver.GetMapping("missing");
        await resolver.GetMappingAsync("missing", cancellationToken: TestCancellationToken);
        int throttledFetches = fetches;
        timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);
        await resolver.GetMappingAsync("missing", cancellationToken: TestCancellationToken);

        // Assert
        Assert.Equal(2, throttledFetches);
        Assert.Equal(3, fetches);
    }

    [Fact]
    public async Task CreateWithLoaders_WithCodeMapping_CombinesCodeAndServerMappings()
    {
        // Arrange
        var serverMapping = CreateTextOnlyMapping("title");
        using var resolver = ElasticMappingResolver.CreateWithLoaders<object>(map => map.Properties(p => p.Keyword("code")), _inferrer,
            () => serverMapping, _ => Task.FromResult<TypeMapping?>(serverMapping), logger: _logger);

        // Act & Assert
        Assert.IsType<KeywordProperty>(resolver.GetMappingProperty("code"));
        Assert.IsType<TextProperty>(resolver.GetMappingProperty("title"));
        resolver.RefreshMapping();
        Assert.IsType<KeywordProperty>((await resolver.GetMappingAsync("code", cancellationToken: TestCancellationToken))?.Property);
        Assert.IsType<TextProperty>((await resolver.GetMappingAsync("title", cancellationToken: TestCancellationToken))?.Property);
    }

    [Fact]
    public void CreateWithLoaders_WithNullLoader_ThrowsArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>(() => ElasticMappingResolver.CreateWithLoaders(null!, _ => Task.FromResult<TypeMapping?>(null)));
        Assert.Throws<ArgumentNullException>(() => ElasticMappingResolver.CreateWithLoaders(() => null, null!));
        Assert.Throws<ArgumentNullException>(() => ElasticMappingResolver.CreateWithLoaders<object>(_ => { }, _inferrer, null!, _ => Task.FromResult<TypeMapping?>(null)));
        Assert.Throws<ArgumentNullException>(() => ElasticMappingResolver.CreateWithLoaders<object>(_ => { }, _inferrer, () => null, null!));
    }

    [Fact]
    public async Task GetMappingAsync_WithConcurrentMissingFields_SharesOneFetch()
    {
        // Arrange
        var fetchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFetch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
        {
            if (Interlocked.Increment(ref fetchCount) > 1)
            {
                fetchStarted.TrySetResult();
                await releaseFetch.Task.WaitAsync(cancellationToken);
            }

            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);
        Assert.True((await resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken))?.Found);

        // Act
        var lookups = Enumerable.Range(0, 100)
            .Select(index => resolver.GetMappingAsync($"missing_{index}", cancellationToken: TestCancellationToken).AsTask())
            .ToArray();
        await fetchStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);

        // Assert
        Assert.Equal(2, Volatile.Read(ref fetchCount));
        Assert.All(lookups, task => Assert.False(task.IsCompleted));
        releaseFetch.TrySetResult();
        await Task.WhenAll(lookups);

        Assert.Equal(2, fetchCount);
        Assert.All(lookups, task => Assert.False(task.Result?.Found));
    }

    [Fact]
    public async Task GetMappingAsync_WhenCallerCancels_DoesNotCancelSharedFetch()
    {
        // Arrange
        var fetchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFetch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            fetchStarted.TrySetResult();
            await releaseFetch.Task.WaitAsync(cancellationToken);
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);
        using var cancellationSource = new CancellationTokenSource();

        // Act
        var cancelledLookup = resolver.GetMappingAsync("name", cancellationToken: cancellationSource.Token).AsTask();
        await fetchStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);
        cancellationSource.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelledLookup);

        var joiningLookup = resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken).AsTask();
        Assert.False(joiningLookup.IsCompleted);
        releaseFetch.TrySetResult();

        // Assert
        var mapping = await joiningLookup;
        Assert.True(mapping?.Found);
        Assert.Equal(1, fetchCount);
    }

    [Fact]
    public async Task GetMappingAsync_WhenAlreadyCancelled_DoesNotStartSharedFetch()
    {
        // Arrange
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            return Task.FromResult<TypeMapping?>(CreateTextWithKeywordMapping("name"));
        }, _inferrer, logger: _logger);
        using var cancellationSource = new CancellationTokenSource();
        cancellationSource.Cancel();

        // Act
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            resolver.GetMappingAsync("name", cancellationToken: cancellationSource.Token).AsTask());

        // Assert
        Assert.Equal(0, fetchCount);
        Assert.True((await resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken))?.Found);
        Assert.Equal(1, fetchCount);
    }

    [Fact]
    public async Task GetMappingAsync_WhenMissingFieldLookupIsAlreadyCancelled_DoesNotStartRefresh()
    {
        // Arrange
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            return Task.FromResult<TypeMapping?>(CreateTextWithKeywordMapping("name"));
        }, _inferrer, logger: _logger);
        Assert.True((await resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken))?.Found);
        using var cancellationSource = new CancellationTokenSource();
        cancellationSource.Cancel();

        // Act
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            resolver.GetMappingAsync("missing", cancellationToken: cancellationSource.Token).AsTask());

        // Assert
        Assert.Equal(1, fetchCount);
    }

    [Fact]
    public async Task Dispose_DuringAsyncFetch_CancelsResolverLifetimeLoad()
    {
        // Arrange
        var fetchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var fetchCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
        {
            fetchStarted.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                fetchCancelled.TrySetResult();
                throw;
            }

            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);
        var lookup = resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken).AsTask();
        await fetchStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);

        // Act
        resolver.Dispose();

        // Assert
        await fetchCancelled.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);
        Assert.False((await lookup)?.Found);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetMappingAsync_WithContinuousFailedRefreshes_AttemptsAtMostOncePerRefreshInterval(bool throwException)
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        bool failRefresh = false;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            if (!failRefresh)
                return Task.FromResult<TypeMapping?>(CreateTextWithKeywordMapping("name"));

            return throwException
                ? Task.FromException<TypeMapping?>(new InvalidOperationException("Elasticsearch is unavailable"))
                : Task.FromResult<TypeMapping?>(null);
        }, _inferrer, timeProvider, _logger);

        Assert.True((await resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken))?.Found);
        failRefresh = true;

        // Act - twelve five-second windows model one minute of continuous attacker-controlled misses.
        for (int interval = 0; interval < 12; interval++)
        {
            for (int miss = 0; miss < 25; miss++)
                Assert.False((await resolver.GetMappingAsync($"missing_{interval}_{miss}", cancellationToken: TestCancellationToken))?.Found);

            Assert.True((await resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken))?.Found);
            if (interval < 11)
                timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);
        }

        // Assert - one cold start plus at most twelve automatic attempts, including null and exceptions.
        Assert.Equal(13, fetchCount);
    }

    [Fact]
    public async Task GetMappingAsync_WithCachedKnownField_CompletesSynchronously()
    {
        // Arrange
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            return Task.FromResult<TypeMapping?>(CreateTextWithKeywordMapping("name"));
        }, _inferrer, logger: _logger);
        Assert.True((await resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken))?.Found);

        // Act
        var cachedLookup = resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken);

        // Assert
        Assert.True(cachedLookup.IsCompletedSuccessfully);
        Assert.True((await cachedLookup)?.Found);
        Assert.Equal(1, fetchCount);
    }

    [Fact]
    public async Task GetMappingAsync_WithCachedKnownFieldDuringBlockedRefresh_CompletesSynchronously()
    {
        // Arrange
        var refreshStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseRefresh = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
        {
            if (Interlocked.Increment(ref fetchCount) > 1)
            {
                refreshStarted.TrySetResult();
                await releaseRefresh.Task.WaitAsync(cancellationToken);
            }

            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);
        Assert.True((await resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken))?.Found);
        var blockedMiss = resolver.GetMappingAsync("missing", cancellationToken: TestCancellationToken).AsTask();
        await refreshStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);

        // Act
        var cachedLookup = resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken);

        // Assert
        Assert.True(cachedLookup.IsCompletedSuccessfully);
        Assert.True((await cachedLookup)?.Found);
        releaseRefresh.TrySetResult();
        Assert.False((await blockedMiss)?.Found);
    }

    [Fact]
    public async Task GetMapping_WithConcurrentSyncAndAsyncLookups_SharesOneFetch()
    {
        // Arrange
        var fetchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFetch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            fetchStarted.TrySetResult();
            await releaseFetch.Task.WaitAsync(cancellationToken);
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);

        // Act
        var asyncLookup = resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken).AsTask();
        await fetchStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);
        var syncLookup = Task.Run(() => resolver.GetMapping("name"), TestCancellationToken);

        Assert.False(asyncLookup.IsCompleted);
        Assert.False(syncLookup.IsCompleted);
        releaseFetch.TrySetResult();

        // Assert
        Assert.True((await asyncLookup)?.Found);
        Assert.True((await syncLookup)?.Found);
        Assert.Equal(1, fetchCount);
    }

    [Fact]
    public async Task GetMapping_WithAsyncOnlyLoaderAndSynchronizationContext_DoesNotDeadlock()
    {
        // Arrange
        Task<FieldMapping?> lookup = RunWithNonPumpingSynchronizationContext(() =>
        {
            using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
            {
                await Task.Yield();
                return CreateTextWithKeywordMapping("name");
            }, _inferrer, logger: _logger);

            return resolver.GetMapping("name");
        });

        // Act
        var mapping = await lookup.WaitAsync(TimeSpan.FromSeconds(2), TestCancellationToken);

        // Assert
        Assert.True(mapping?.Found);
    }

    [Fact]
    public async Task GetMapping_WhenAsyncOwnerUsesSynchronizationContext_SynchronousJoinerDoesNotDeadlock()
    {
        // Arrange
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            await Task.Yield();
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);
        resolver.MappingRefreshWaitTimeout = TimeSpan.FromSeconds(2);

        // Act
        var result = await RunWithNonPumpingSynchronizationContext(() =>
        {
            var asyncLookup = resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken).AsTask();
            var syncLookup = resolver.GetMapping("name");
            return (Async: asyncLookup, Sync: syncLookup);
        }).WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);

        // Assert
        Assert.True(result.Sync?.Found);
        Assert.True((await result.Async)?.Found);
        Assert.Equal(1, fetchCount);
    }

    [Fact]
    public async Task GetMapping_WhenAsyncOwnerUsesSingleThreadTaskScheduler_SynchronousJoinerDoesNotDeadlock()
    {
        // Arrange
        int fetchCount = 0;
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
        {
            Interlocked.Increment(ref fetchCount);
            await Task.Yield();
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);
        resolver.MappingRefreshWaitTimeout = TimeSpan.FromSeconds(2);
        var scheduler = new ConcurrentExclusiveSchedulerPair(TaskScheduler.Default, maxConcurrencyLevel: 1);

        // Act
        var lookup = Task.Factory.StartNew(() =>
        {
            var asyncLookup = resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken).AsTask();
            var syncLookup = resolver.GetMapping("name");
            return (Async: asyncLookup, Sync: syncLookup);
        }, CancellationToken.None, TaskCreationOptions.DenyChildAttach, scheduler.ExclusiveScheduler);
        var result = await lookup.WaitAsync(TimeSpan.FromSeconds(5), TestCancellationToken);
        scheduler.Complete();

        // Assert
        Assert.True(result.Sync?.Found);
        Assert.True((await result.Async)?.Found);
        Assert.Equal(1, fetchCount);
        await scheduler.Completion.WaitAsync(TimeSpan.FromSeconds(2), TestCancellationToken);
    }

    [Fact]
    public async Task GetDefaultQuery_WithAsyncOnlyMappingLoaderAndSynchronizationContext_DoesNotDeadlock()
    {
        // Arrange
        Task<Query?> queryTask = RunWithNonPumpingSynchronizationContext(() =>
        {
            using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
            {
                await Task.Yield();
                return CreateTextWithKeywordMapping("name");
            }, _inferrer, logger: _logger);
            var context = new ElasticQueryVisitorContext
            {
                DefaultFields = ["name"],
                MappingResolver = resolver
            };

#pragma warning disable CS0618 // Exercise the synchronous compatibility API.
            return new TermNode { Term = "value" }.GetDefaultQuery(context);
#pragma warning restore CS0618
        });

        // Act
        var query = await queryTask.WaitAsync(TimeSpan.FromSeconds(2), TestCancellationToken);

        // Assert
        Assert.NotNull(query);
    }

    [Fact]
    public async Task Parse_WithAsyncOnlyMappingLoaderAndSynchronizationContext_DoesNotDeadlock()
    {
        // Arrange
        Task<IQueryNode?> parseTask = RunWithNonPumpingSynchronizationContext(() =>
        {
            using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
            {
                await Task.Yield();
                return CreateTextWithKeywordMapping("name");
            }, _inferrer, logger: _logger);
            var parser = new ElasticQueryParser(configuration => configuration.UseMappings(resolver));

            return parser.Parse("name:value", new ElasticQueryVisitorContext());
        });

        // Act
        var query = await parseTask.WaitAsync(TimeSpan.FromSeconds(2), TestCancellationToken);

        // Assert
        Assert.NotNull(query);
    }

    [Fact]
    public async Task Parse_WithAsyncOnlyMappingLoaderAndSingleThreadTaskScheduler_DoesNotDeadlock()
    {
        // Arrange
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
        {
            await Task.Yield();
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);
        var parser = new ElasticQueryParser(configuration => configuration.UseMappings(resolver));
        var scheduler = new ConcurrentExclusiveSchedulerPair(TaskScheduler.Default, maxConcurrencyLevel: 1);

        // Act
        var parseTask = Task.Factory.StartNew(
            () => parser.Parse("name:value", new ElasticQueryVisitorContext()),
            CancellationToken.None,
            TaskCreationOptions.DenyChildAttach,
            scheduler.ExclusiveScheduler);
        var query = await parseTask.WaitAsync(TimeSpan.FromSeconds(2), TestCancellationToken);
        scheduler.Complete();

        // Assert
        Assert.NotNull(query);
        await scheduler.Completion.WaitAsync(TimeSpan.FromSeconds(2), TestCancellationToken);
    }

    [Fact]
    public async Task GetMappingAsync_WhenJoinTimesOut_LaterCallerStillJoinsSharedFetch()
    {
        // Arrange
        var fetchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFetch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int fetchCount = 0;
        TypeMapping serverMapping = CreateTextWithKeywordMapping("name");
        using var resolver = ElasticMappingResolver.CreateWithAsyncLoader(async cancellationToken =>
        {
            if (Interlocked.Increment(ref fetchCount) > 1)
            {
                fetchStarted.TrySetResult();
                await releaseFetch.Task.WaitAsync(cancellationToken);
            }

            return serverMapping;
        }, _inferrer, logger: _logger);
        Assert.True((await resolver.GetMappingAsync("name", cancellationToken: TestCancellationToken))?.Found);
        serverMapping = CreateDynamicCustomFieldMapping("name", "keyword-000001", new KeywordProperty());

        var inFlightLookup = resolver.GetMappingAsync("idx.keyword-000001", cancellationToken: TestCancellationToken).AsTask();
        await fetchStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);

        // Act
        resolver.MappingRefreshWaitTimeout = TimeSpan.FromMilliseconds(50);
        var timedOut = await resolver.GetMappingAsync("idx.keyword-000001", cancellationToken: TestCancellationToken);

        resolver.MappingRefreshWaitTimeout = TimeSpan.FromSeconds(30);
        var joiningLookup = resolver.GetMappingAsync("idx.keyword-000001", cancellationToken: TestCancellationToken).AsTask();
        Assert.False(joiningLookup.IsCompleted);
        releaseFetch.TrySetResult();

        // Assert
        Assert.False(timedOut?.Found);
        Assert.True((await inFlightLookup)?.Found);
        Assert.True((await joiningLookup)?.Found);
        Assert.Equal(2, fetchCount);
    }

    [Fact]
    public async Task GetMapping_WithConcurrentUnmappedLookups_FetchesServerMappingOnce()
    {
        // Arrange
        using var fetchStarted = new ManualResetEventSlim(false);
        using var releaseFetch = new ManualResetEventSlim(false);
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            if (Interlocked.Increment(ref fetchCount) > 1)
            {
                fetchStarted.Set();
                releaseFetch.Wait(TimeSpan.FromSeconds(30));
            }

            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);

        resolver.GetMapping("name");
        int afterColdStart = fetchCount;

        // Act
        var lookups = Enumerable.Range(0, 100)
            .Select(i => Task.Run(() => resolver.GetMapping($"missing{i}")))
            .ToArray();
        Assert.True(fetchStarted.Wait(TimeSpan.FromSeconds(10), TestCancellationToken));
        releaseFetch.Set();
        await Task.WhenAll(lookups);

        // Assert
        Assert.Equal(1, afterColdStart);
        Assert.Equal(afterColdStart + 1, fetchCount);
        Assert.All(lookups, t => Assert.False(t.Result!.Found));
    }

    [Fact]
    public async Task GetMapping_WithCachedKnownFieldDuringBlockedRefresh_ReturnsImmediately()
    {
        // Arrange
        using var fetchStarted = new ManualResetEventSlim(false);
        using var releaseFetch = new ManualResetEventSlim(false);
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            if (Interlocked.Increment(ref fetchCount) > 1)
            {
                fetchStarted.Set();
                releaseFetch.Wait(TimeSpan.FromSeconds(30));
            }

            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);

        Assert.True(resolver.GetMapping("name")?.Found);
        var blockedMiss = Task.Run(() => resolver.GetMapping("missing"));
        Assert.True(fetchStarted.Wait(TimeSpan.FromSeconds(10), TestCancellationToken));

        // Act
        var cachedLookup = Task.Run(() => resolver.GetMapping("name"));

        // Assert
        try
        {
            var cachedMapping = await cachedLookup.WaitAsync(TimeSpan.FromSeconds(1), TestCancellationToken);
            Assert.True(cachedMapping?.Found);
        }
        finally
        {
            releaseFetch.Set();
            await blockedMiss;
        }
    }

    [Fact]
    public async Task GetMapping_WhenAnotherCallerPublishesNewerMapping_UsesNewerMapping()
    {
        // Arrange
        using var timeProvider = new BlockingTimeProvider();
        TypeMapping serverMapping = CreateTextWithKeywordMapping("name");
        using var resolver = new ElasticMappingResolver(() => serverMapping, _inferrer, timeProvider, _logger);

        Assert.False(resolver.GetMapping("idx.keyword-000001")!.Found);
        serverMapping = CreateDynamicCustomFieldMapping("name", "keyword-000001", new KeywordProperty());
        timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);

        timeProvider.BlockNextTimestampRead();
        var staleLookup = Task.Run(() => resolver.GetMapping("idx.keyword-000001"));
        Assert.True(timeProvider.WaitUntilBlocked(TimeSpan.FromSeconds(10)));

        // Act
        var freshLookup = resolver.GetMapping("idx.keyword-000001");
        timeProvider.ReleaseTimestampRead();
        var result = await staleLookup;

        // Assert
        Assert.True(freshLookup?.Found);
        Assert.True(result?.Found);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetMapping_WithConcurrentFailedMissRefresh_AttemptsOnce(bool throwException)
    {
        // Arrange
        using var fetchStarted = new ManualResetEventSlim(false);
        using var releaseFetch = new ManualResetEventSlim(false);
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            int callNumber = Interlocked.Increment(ref fetchCount);
            if (callNumber == 1)
                return CreateTextWithKeywordMapping("name");

            fetchStarted.Set();
            releaseFetch.Wait(TimeSpan.FromSeconds(30));
            if (throwException)
                throw new InvalidOperationException("Elasticsearch is unavailable");

            return null;
        }, _inferrer, logger: _logger);

        Assert.True(resolver.GetMapping("name")?.Found);

        // Act
        var lookups = Enumerable.Range(0, 100)
            .Select(i => Task.Run(() => resolver.GetMapping($"missing{i}")))
            .ToArray();
        Assert.True(fetchStarted.Wait(TimeSpan.FromSeconds(10), TestCancellationToken));
        releaseFetch.Set();
        await Task.WhenAll(lookups);

        // Assert
        Assert.Equal(2, fetchCount);
        Assert.All(lookups, task => Assert.False(task.Result?.Found));
        Assert.True(resolver.GetMapping("name")?.Found);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetMapping_WithConcurrentFailedInitialFetch_AttemptsOnce(bool throwException)
    {
        // Arrange
        using var fetchStarted = new ManualResetEventSlim(false);
        using var releaseFetch = new ManualResetEventSlim(false);
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            fetchStarted.Set();
            releaseFetch.Wait(TimeSpan.FromSeconds(30));
            if (throwException)
                throw new InvalidOperationException("Elasticsearch is unavailable");

            return null;
        }, _inferrer, logger: _logger);

        // Act
        var lookups = Enumerable.Range(0, 100)
            .Select(i => Task.Run(() => resolver.GetMapping($"field{i}")))
            .ToArray();
        Assert.True(fetchStarted.Wait(TimeSpan.FromSeconds(10), TestCancellationToken));
        releaseFetch.Set();
        await Task.WhenAll(lookups);

        // Assert
        Assert.Equal(1, fetchCount);
        Assert.All(lookups, task => Assert.False(task.Result?.Found));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void GetMapping_WhenInitialLoadFails_DoesNotCacheCodeOnlyResult(bool throwException)
    {
        // Arrange
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        var codeMapping = new TypeMapping
        {
            Properties = CreateProperties(("value", new TextProperty()))
        };
        using var resolver = new ElasticMappingResolver(codeMapping, _inferrer, () =>
        {
            if (Interlocked.Increment(ref fetchCount) == 1)
            {
                if (throwException)
                    throw new InvalidOperationException("Elasticsearch is unavailable");

                return null;
            }

            return new TypeMapping
            {
                Properties = CreateProperties(("value", new KeywordProperty()))
            };
        }, timeProvider, _logger);

        Assert.IsType<TextProperty>(resolver.GetMapping("value")?.Property);
        timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);

        // Act
        var recovered = resolver.GetMapping("value");

        // Assert
        Assert.IsType<KeywordProperty>(recovered?.Property);
        Assert.Equal(2, fetchCount);
    }

    [Fact]
    public async Task GetMapping_WithConcurrentSuccessfulInitialFetch_AttemptsOnce()
    {
        // Arrange
        using var fetchStarted = new ManualResetEventSlim(false);
        using var releaseFetch = new ManualResetEventSlim(false);
        using var callersStarted = new CountdownEvent(20);
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            fetchStarted.Set();
            releaseFetch.Wait(TimeSpan.FromSeconds(30));
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger);

        // Act
        var lookups = Enumerable.Range(0, 20)
            .Select(_ => Task.Factory.StartNew(() =>
            {
                callersStarted.Signal();
                return resolver.GetMapping("name");
            }, TestCancellationToken, TaskCreationOptions.LongRunning, TaskScheduler.Default))
            .ToArray();
        try
        {
            Assert.True(fetchStarted.Wait(TimeSpan.FromSeconds(10), TestCancellationToken));
            Assert.True(callersStarted.Wait(TimeSpan.FromSeconds(10), TestCancellationToken));
        }
        finally
        {
            releaseFetch.Set();
        }
        await Task.WhenAll(lookups);

        // Assert
        Assert.Equal(1, fetchCount);
        Assert.All(lookups, task => Assert.True(task.Result?.Found));
    }

    [Fact]
    public async Task GetMapping_WhenInitialFetchOutlastsJoinTimeout_WaitsOnlyOnce()
    {
        // Arrange
        using var fetchStarted = new ManualResetEventSlim(false);
        using var releaseFetch = new ManualResetEventSlim(false);
        using var resolver = new ElasticMappingResolver(() =>
        {
            fetchStarted.Set();
            releaseFetch.Wait(TimeSpan.FromSeconds(30));
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, logger: _logger)
        {
            MappingRefreshWaitTimeout = TimeSpan.FromSeconds(1)
        };

        var initialLookup = Task.Run(() => resolver.GetMapping("name"));
        Assert.True(fetchStarted.Wait(TimeSpan.FromSeconds(10), TestCancellationToken));

        // Act
        FieldMapping? timedOutLookup;
        var stopwatch = Stopwatch.StartNew();
        try
        {
            timedOutLookup = resolver.GetMapping("missing");
        }
        finally
        {
            stopwatch.Stop();
            releaseFetch.Set();
            await initialLookup;
        }

        // Assert
        Assert.False(timedOutLookup?.Found);
        Assert.True(stopwatch.Elapsed < TimeSpan.FromMilliseconds(1750),
            $"Lookup waited {stopwatch.Elapsed} even though the configured join timeout was {resolver.MappingRefreshWaitTimeout}.");
    }

    [Fact]
    public async Task GetMapping_WithLookupDuringFetchThatOutlastedJoinTimeout_StillJoinsInFlightFetch()
    {
        // Arrange - a lookup that gives up joining an in-flight fetch reports the field as unmapped, but that
        // must not stop later lookups from joining the same fetch and getting the real answer.
        var fetchStarted = new ManualResetEventSlim(false);
        var releaseFetch = new ManualResetEventSlim(false);
        int fetchCount = 0;
        var serverMapping = CreateTextWithKeywordMapping("name");
        using var resolver = new ElasticMappingResolver(() =>
        {
            if (Interlocked.Increment(ref fetchCount) > 1)
            {
                fetchStarted.Set();
                releaseFetch.Wait(TimeSpan.FromSeconds(30));
            }

            return serverMapping;
        }, _inferrer, logger: _logger);

        resolver.GetMapping("name");
        serverMapping = CreateDynamicCustomFieldMapping("name", "keyword-000001", new KeywordProperty());

        var inFlightFetch = Task.Run(() => resolver.GetMapping("idx.keyword-000001"));
        Assert.True(fetchStarted.Wait(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken));

        // Act - this lookup gives up joining the in-flight fetch
        resolver.MappingRefreshWaitTimeout = TimeSpan.FromMilliseconds(50);
        var timedOutLookup = resolver.GetMapping("idx.keyword-000001");

        // Act - a later lookup, still while that same fetch is running, must join it rather than be served
        // the unmapped result the timed out lookup just produced
        resolver.MappingRefreshWaitTimeout = TimeSpan.FromSeconds(30);
        var joiningLookup = Task.Run(() => resolver.GetMapping("idx.keyword-000001"));
        await Task.Delay(200, TestContext.Current.CancellationToken);
        releaseFetch.Set();

        // Assert
        Assert.NotNull(timedOutLookup);
        Assert.False(timedOutLookup.Found);

        var joined = await joiningLookup;
        Assert.NotNull(joined);
        Assert.True(joined.Found);
        Assert.Equal("idx.keyword-000001", joined.FullPath);

        var completed = await inFlightFetch;
        Assert.NotNull(completed);
        Assert.True(completed.Found);
    }

    [Fact]
    public void MappingRefreshWaitTimeout_ByDefault_ExceedsTypicalMappingFetchLatency()
    {
        // Arrange + Act
        using var resolver = new ElasticMappingResolver(() => CreateTextWithKeywordMapping("name"), _inferrer, logger: _logger);

        // Assert
        Assert.Equal(TimeSpan.FromSeconds(30), resolver.MappingRefreshWaitTimeout);
        Assert.Equal(TimeSpan.FromSeconds(5), resolver.UnmappedFieldRefreshInterval);
    }

    [Theory]
    [InlineData("keyword")]
    [InlineData("date")]
    [InlineData("long")]
    [InlineData("boolean")]
    [InlineData("ip")]
    public void GetMapping_WithMultiFieldOnNonTextProperty_ResolvesSubField(string propertyType)
    {
        // Arrange - every Elasticsearch property type can carry multi-fields, not just text. Resolving them
        // for text only silently reports "field.subfield" as unmapped for every other type.
        var property = CreateProperty(propertyType);

        var subFields = new Properties();
        subFields.Add("sort", new KeywordProperty());
        SetMultiFields(property, subFields);

        var properties = new Properties();
        properties.Add("code", property);
        using var resolver = new ElasticMappingResolver(() => new TypeMapping { Properties = properties }, _inferrer, logger: _logger);

        // Act
        var parent = resolver.GetMapping("code");
        var subField = resolver.GetMapping("code.sort");

        // Assert
        Assert.NotNull(parent);
        Assert.True(parent.Found);
        Assert.NotNull(subField);
        Assert.True(subField.Found);
        Assert.Equal("code.sort", subField.FullPath);
        Assert.IsType<KeywordProperty>(subField.Property);
    }


    [Theory]
    [InlineData("keyword")]
    [InlineData("date")]
    [InlineData("long")]
    [InlineData("boolean")]
    [InlineData("ip")]
    public void GetMapping_WithCodeDeclaredMultiFieldOnNonTextServerProperty_ResolvesSubField(string propertyType)
    {
        // Arrange - the server reports the property without the multi-field the code mapping declares.
        // Merging has to layer the code declared sub-field on for every property type, not just text.
        IProperty codeProperty = CreateProperty(propertyType);
        var codeSubFields = new Properties();
        codeSubFields.Add("sort", new KeywordProperty());
        SetMultiFields(codeProperty, codeSubFields);

        var codeProperties = new Properties();
        codeProperties.Add("code", codeProperty);

        var serverProperties = new Properties();
        serverProperties.Add("code", CreateProperty(propertyType));

        using var resolver = new ElasticMappingResolver(new TypeMapping { Properties = codeProperties }, _inferrer,
            () => new TypeMapping { Properties = serverProperties }, logger: _logger);

        // Act
        var subField = resolver.GetMapping("code.sort");

        // Assert
        Assert.NotNull(subField);
        Assert.True(subField.Found);
        Assert.Equal("code.sort", subField.FullPath);
        Assert.IsType<KeywordProperty>(subField.Property);
    }

    [Fact]
    public void GetMapping_WithCodeAndServerMappings_DoesNotMutateServerMapping()
    {
        // Arrange - the merged view must not be written back into the mapping the callback returned,
        // otherwise a caller that caches or shares that instance sees it grow sub-fields over time.
        var codeProperty = new KeywordProperty();
        var codeSubFields = new Properties();
        codeSubFields.Add("sort", new KeywordProperty());
        codeProperty.Fields = codeSubFields;

        var codeProperties = new Properties();
        codeProperties.Add("code", codeProperty);

        var serverProperty = new KeywordProperty();
        var serverProperties = new Properties();
        serverProperties.Add("code", serverProperty);

        using var resolver = new ElasticMappingResolver(new TypeMapping { Properties = codeProperties }, _inferrer,
            () => new TypeMapping { Properties = serverProperties }, logger: _logger);

        // Act
        var subField = resolver.GetMapping("code.sort");

        // Assert
        Assert.True(subField?.Found);
        Assert.Null(serverProperty.Fields);
    }

    [Fact]
    public void GetMapping_WithIncompatibleCodeAndServerParentTypes_DoesNotFabricateChildField()
    {
        // Arrange - the server mapping is authoritative about whether a field is a container or a leaf.
        var codeMapping = new TypeMapping
        {
            Properties = CreateProperties(("value", new ObjectProperty
            {
                Properties = CreateProperties(("child", new KeywordProperty()))
            }))
        };
        var serverMapping = new TypeMapping
        {
            Properties = CreateProperties(("value", new KeywordProperty()))
        };
        using var resolver = new ElasticMappingResolver(codeMapping, _inferrer, () => serverMapping, logger: _logger);

        // Act
        var mapping = resolver.GetMapping("value.child");

        // Assert
        Assert.False(mapping?.Found);
        Assert.Equal("value.child", mapping?.FullPath);
    }

    [Fact]
    public void GetMapping_WithIncompatibleCodeAndServerScalarTypes_DoesNotFabricateChildField()
    {
        // Arrange - a server scalar with a different type must not inherit code-only multi-fields.
        var codeMapping = new TypeMapping
        {
            Properties = CreateProperties(("value", new TextProperty
            {
                Fields = CreateProperties(("keyword", new KeywordProperty()))
            }))
        };
        var serverMapping = new TypeMapping
        {
            Properties = CreateProperties(("value", new KeywordProperty()))
        };
        using var resolver = new ElasticMappingResolver(codeMapping, _inferrer, () => serverMapping, logger: _logger);

        // Act
        var mapping = resolver.GetMapping("value.keyword");

        // Assert
        Assert.False(mapping?.Found);
        Assert.Equal("value.keyword", mapping?.FullPath);
    }

    [Fact]
    public void GetNonAnalyzedFieldName_WithCodeDeclaredKeywordSubField_UsesCodeDeclaredSubField()
    {
        // Arrange - sorting on an analyzed field fails unless the non analyzed sub-field is found, and the
        // sub-field may only be declared in code.
        var codeProperty = new TextProperty();
        var codeSubFields = new Properties();
        codeSubFields.Add("keyword", new KeywordProperty());
        codeProperty.Fields = codeSubFields;

        var codeProperties = new Properties();
        codeProperties.Add("name", codeProperty);

        var serverProperties = new Properties();
        serverProperties.Add("name", new TextProperty());

        using var resolver = new ElasticMappingResolver(new TypeMapping { Properties = codeProperties }, _inferrer,
            () => new TypeMapping { Properties = serverProperties }, logger: _logger);

        // Act
        string? resolved = resolver.GetNonAnalyzedFieldName("name");

        // Assert
        Assert.Equal("name.keyword", resolved);
    }

    [Fact]
    public void GetMapping_WithSharedServerPropertyInstanceAndDistinctCodeSubFields_DoesNotLeakSubFieldsAcrossFields()
    {
        // Arrange - reusing one IProperty instance for several fields is legal, so merged children must be
        // keyed by field name. Keying them by property instance makes one field's code declared sub-field
        // resolve under the other field's name.
        var alphaCode = new KeywordProperty { Fields = CreateProperties(("alpha_only", new KeywordProperty())) };
        var betaCode = new KeywordProperty { Fields = CreateProperties(("beta_only", new KeywordProperty())) };
        var codeMapping = new TypeMapping { Properties = CreateProperties(("alpha", alphaCode), ("beta", betaCode)) };

        var shared = new KeywordProperty();
        var serverMapping = new TypeMapping { Properties = CreateProperties(("alpha", shared), ("beta", shared)) };

        using var resolver = new ElasticMappingResolver(codeMapping, _inferrer, () => serverMapping, logger: _logger);

        // Act
        var alphaOwn = resolver.GetMapping("alpha.alpha_only");
        var betaOwn = resolver.GetMapping("beta.beta_only");
        var alphaLeaked = resolver.GetMapping("alpha.beta_only");
        var betaLeaked = resolver.GetMapping("beta.alpha_only");

        // Assert
        Assert.True(alphaOwn?.Found);
        Assert.True(betaOwn?.Found);
        Assert.False(alphaLeaked?.Found);
        Assert.False(betaLeaked?.Found);
    }

    [Fact]
    public void GetMapping_WithManyDistinctMisses_KeepsKnownFieldsResolvable()
    {
        // Arrange - many caller-controlled misses should share one throttled reload attempt without affecting
        // successful resolutions.
        var properties = new Properties();
        properties.Add("name", new KeywordProperty());
        properties.Add("status", new KeywordProperty());
        properties.Add("created", new DateProperty());
        properties.Add("count", new LongNumberProperty());
        string[] realFields = ["name", "status", "created", "count"];
        int fetchCount = 0;

        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            return new TypeMapping { Properties = properties };
        }, _inferrer,
            new FakeTimeProvider(DateTimeOffset.UtcNow), _logger);
        resolver.UnmappedFieldRefreshInterval = TimeSpan.FromHours(1);

        foreach (string realField in realFields)
            Assert.True(resolver.GetMapping(realField)?.Found);
        int afterColdStart = fetchCount;

        // Act
        for (int i = 0; i < 100; i++)
            Assert.False(resolver.GetMapping($"missing{i}")?.Found);

        // Assert
        Assert.Equal(afterColdStart + 1, fetchCount);

        foreach (string realField in realFields)
            Assert.True(resolver.GetMapping(realField)?.Found);
    }

    [Fact]
    public void UnmappedFieldRefreshInterval_WithNegativeValue_ThrowsArgumentOutOfRangeException()
    {
        // Arrange
        using var resolver = new ElasticMappingResolver(() => null, _inferrer, new FakeTimeProvider(DateTimeOffset.UtcNow), _logger);

        // Act
        var exception = Record.Exception(() => resolver.UnmappedFieldRefreshInterval = TimeSpan.FromSeconds(-1));

        // Assert
        var argumentException = Assert.IsType<ArgumentOutOfRangeException>(exception);
        Assert.Equal("value", argumentException.ParamName);
    }

    [Fact]
    public void UnmappedFieldRefreshInterval_WithZero_ThrowsArgumentOutOfRangeException()
    {
        // Arrange
        using var resolver = new ElasticMappingResolver(() => null, _inferrer, new FakeTimeProvider(DateTimeOffset.UtcNow), _logger);

        // Act
        var exception = Record.Exception(() => resolver.UnmappedFieldRefreshInterval = TimeSpan.Zero);

        // Assert
        var argumentException = Assert.IsType<ArgumentOutOfRangeException>(exception);
        Assert.Equal("value", argumentException.ParamName);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void MappingRefreshWaitTimeout_WithNonPositiveValue_ThrowsArgumentOutOfRangeException(int seconds)
    {
        // Arrange - a zero or negative wait would silently resolve fields as unmapped while a reload that
        // could resolve them is already running.
        using var resolver = new ElasticMappingResolver(() => null, _inferrer, new FakeTimeProvider(DateTimeOffset.UtcNow), _logger);

        // Act
        var exception = Record.Exception(() => resolver.MappingRefreshWaitTimeout = TimeSpan.FromSeconds(seconds));

        // Assert
        var argumentException = Assert.IsType<ArgumentOutOfRangeException>(exception);
        Assert.Equal("value", argumentException.ParamName);
    }

    [Fact]
    public void MappingRefreshWaitTimeout_WithInfiniteTimeSpan_ThrowsArgumentOutOfRangeException()
    {
        // Arrange
        using var resolver = new ElasticMappingResolver(() => CreateTextWithKeywordMapping("name"), _inferrer, new FakeTimeProvider(DateTimeOffset.UtcNow), _logger);

        // Act
        var exception = Record.Exception(() => resolver.MappingRefreshWaitTimeout = Timeout.InfiniteTimeSpan);

        // Assert
        var argumentException = Assert.IsType<ArgumentOutOfRangeException>(exception);
        Assert.Equal("value", argumentException.ParamName);
    }

    [Fact]
    public void MappingRefreshWaitTimeout_WithValueExceedingSupportedLimit_ThrowsArgumentOutOfRangeException()
    {
        // Arrange - a value a semaphore cannot accept was previously clamped silently on every wait, so the
        // configured timeout and the effective one disagreed.
        using var resolver = new ElasticMappingResolver(() => null, _inferrer, new FakeTimeProvider(DateTimeOffset.UtcNow), _logger);

        // Act
        var exception = Record.Exception(() => resolver.MappingRefreshWaitTimeout = TimeSpan.FromDays(30));

        // Assert
        var argumentException = Assert.IsType<ArgumentOutOfRangeException>(exception);
        Assert.Equal("value", argumentException.ParamName);
    }

    [Fact]
    public void GetMapping_AfterFailedColdStart_RetriesOnceIntervalElapses()
    {
        // Arrange - a cold start that failed must not permanently mark the mapping as loaded, otherwise a
        // resolver created while the cluster was unreachable never fetches the mapping again.
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        bool serverUnavailable = true;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            if (serverUnavailable)
                throw new InvalidOperationException("Elasticsearch is unavailable");

            return CreateTextWithKeywordMapping("name");
        }, _inferrer, timeProvider, _logger);

        Assert.False(resolver.GetMapping("name")?.Found);
        Assert.Equal(1, fetchCount);

        // Act
        serverUnavailable = false;
        timeProvider.Advance(resolver.UnmappedFieldRefreshInterval);

        // Assert
        Assert.True(resolver.GetMapping("name")?.Found);
    }

    [Fact]
    public void NullInstance_WhenResolvingAnyField_ReportsFieldAsUnmapped()
    {
        // Arrange - the shared null resolver never has a mapping, so every field resolves to its own name
        // and callers fall back to the raw field name instead of failing.
        var resolver = ElasticMappingResolver.NullInstance;

        // Act
        var mapping = resolver.GetMapping("name");

        // Assert
        Assert.NotNull(mapping);
        Assert.False(mapping.Found);
        Assert.Equal("name", mapping.FullPath);
    }

    [Fact]
    public void SynchronousMappingApis_WithNullLoader_RemainUnambiguousAndThrowInvalidOperationException()
    {
        // Arrange - a resolver constructed with neither a code mapping nor a server mapping callback is a
        // configuration error and must fail loudly rather than reporting every field as unmapped.
        using var constructedResolver = new ElasticMappingResolver(null!, _inferrer, logger: _logger);
        using var createdResolver = ElasticMappingResolver.Create(null!, _inferrer, _logger);
        var configuration = new ElasticQueryParserConfiguration().UseMappings(null!, _inferrer);
        using var configuredResolver = configuration.MappingResolver!;

        // Act
        var constructorException = Record.Exception(() => constructedResolver.GetMapping("name"));
        var factoryException = Record.Exception(() => createdResolver.GetMapping("name"));
        var configurationException = Record.Exception(() => configuredResolver.GetMapping("name"));

        // Assert
        Assert.IsType<InvalidOperationException>(constructorException);
        Assert.IsType<InvalidOperationException>(factoryException);
        Assert.IsType<InvalidOperationException>(configurationException);
    }

    [Theory]
    [InlineData("text", true)]
    [InlineData("keyword", false)]
    [InlineData("long", false)]
    [InlineData("date", false)]
    public void IsPropertyAnalyzed_ForPropertyType_ReportsWhetherFieldIsAnalyzed(string propertyType, bool expected)
    {
        // Arrange
        var properties = new Properties();
        properties.Add("field", propertyType == "text" ? new TextProperty() : CreateProperty(propertyType));
        using var resolver = new ElasticMappingResolver(() => new TypeMapping { Properties = properties }, _inferrer, logger: _logger);

        // Act
        bool analyzed = resolver.IsPropertyAnalyzed("field");

        // Assert
        Assert.Equal(expected, analyzed);
    }

    [Fact]
    public void PropertyTypePredicates_ForMatchingAndNonMatchingFields_ReportPropertyCategory()
    {
        // Arrange
        var properties = new Properties();
        properties.Add("location", new GeoPointProperty());
        properties.Add("count", new LongNumberProperty());
        properties.Add("enabled", new BooleanProperty());
        properties.Add("created", new DateProperty());
        properties.Add("name", new KeywordProperty());
        using var resolver = new ElasticMappingResolver(() => new TypeMapping { Properties = properties }, _inferrer, logger: _logger);

        // Act & Assert
        Assert.True(resolver.IsGeoPropertyType("location"));
        Assert.False(resolver.IsGeoPropertyType("name"));

        Assert.True(resolver.IsNumericPropertyType("count"));
        Assert.False(resolver.IsNumericPropertyType("name"));

        Assert.True(resolver.IsBooleanPropertyType("enabled"));
        Assert.False(resolver.IsBooleanPropertyType("name"));

        Assert.True(resolver.IsDatePropertyType("created"));
        Assert.False(resolver.IsDatePropertyType("name"));
    }

    private static IProperty CreateProperty(string propertyType)
    {
        return propertyType switch
        {
            "keyword" => new KeywordProperty(),
            "date" => new DateProperty(),
            "long" => new LongNumberProperty(),
            "boolean" => new BooleanProperty(),
            "ip" => new IpProperty(),
            _ => throw new ArgumentOutOfRangeException(nameof(propertyType))
        };
    }

    private static void SetMultiFields(IProperty property, Properties fields)
    {
        switch (property)
        {
            case KeywordProperty p: p.Fields = fields; break;
            case DateProperty p: p.Fields = fields; break;
            case LongNumberProperty p: p.Fields = fields; break;
            case BooleanProperty p: p.Fields = fields; break;
            case IpProperty p: p.Fields = fields; break;
            default: throw new ArgumentOutOfRangeException(nameof(property));
        }
    }

    [Fact]
    public void GetMapping_WithCodeSubPropertyUnderServerNestedProperty_ResolvesCodeSubProperty()
    {
        // Arrange - the server mapping only knows the sub fields that have actually been indexed, so
        // code declared sub properties of a nested property must still be merged in.
        var codeMapping = new TypeMapping
        {
            Properties = CreateProperties(("items", new NestedProperty { Properties = CreateProperties(("code_only", new KeywordProperty())) }))
        };
        var serverMapping = new TypeMapping
        {
            Properties = CreateProperties(("items", new NestedProperty { Properties = CreateProperties(("server_only", new KeywordProperty())) }))
        };
        using var resolver = new ElasticMappingResolver(codeMapping, _inferrer, () => serverMapping, logger: _logger);

        // Act
        var codeOnly = resolver.GetMapping("items.code_only");
        var serverOnly = resolver.GetMapping("items.server_only");

        // Assert
        Assert.NotNull(codeOnly);
        Assert.True(codeOnly.Found);
        Assert.IsType<KeywordProperty>(codeOnly.Property);
        Assert.NotNull(serverOnly);
        Assert.True(serverOnly.Found);
        Assert.True(resolver.IsNestedPropertyType("items"));
    }

    [Fact]
    public void GetResolvedField_WithPropertyInstanceSharedByMultipleFields_ResolvesEachFieldName()
    {
        // Arrange - reusing a single IProperty instance for multiple fields is legal and used to make
        // every one of those fields resolve to the name of the first one.
        var shared = new KeywordProperty();
        var serverMapping = new TypeMapping { Properties = CreateProperties(("alpha", shared), ("beta", shared)) };
        using var resolver = new ElasticMappingResolver(() => serverMapping, _inferrer, logger: _logger);

        // Act
        string? alpha = resolver.GetResolvedField("alpha");
        string? beta = resolver.GetResolvedField("beta");

        // Assert
        Assert.Equal("alpha", alpha);
        Assert.Equal("beta", beta);
    }

    [Fact]
    public void GetResolvedField_WithMissingTextSubField_PreservesOriginalPath()
    {
        // Arrange
        var serverMapping = new TypeMapping { Properties = CreateProperties(("body", new TextProperty())) };
        using var resolver = new ElasticMappingResolver(() => serverMapping, _inferrer, logger: _logger);

        // Act
        string? resolved = resolver.GetResolvedField("body.keyword");

        // Assert
        Assert.Equal("body.keyword", resolved);
    }

    [Fact]
    public void GetMapping_WithDifferentFieldCasing_ResolvesCanonicalNameFromEverySpelling()
    {
        // Arrange - resolution falls back to an ordinal ignore case name comparison, so every spelling of a
        // mapped field must resolve to the same canonical path, including repeat lookups that hit the cache.
        var serverMapping = new TypeMapping { Properties = CreateProperties(("MixedCase", new KeywordProperty())) };
        using var resolver = new ElasticMappingResolver(() => serverMapping, _inferrer, logger: _logger);

        // Act
        var exact = resolver.GetMapping("MixedCase");
        var lower = resolver.GetMapping("mixedcase");
        var upper = resolver.GetMapping("MIXEDCASE");

        // Assert
        Assert.True(exact?.Found);
        Assert.True(lower?.Found);
        Assert.True(upper?.Found);
        Assert.Equal("MixedCase", exact!.FullPath);
        Assert.Equal("MixedCase", lower!.FullPath);
        Assert.Equal("MixedCase", upper!.FullPath);
        Assert.IsType<KeywordProperty>(exact.Property);
    }

    [Fact]
    public void GetMapping_WithAlias_FollowsToTargetOnFreshAndCachedLookups()
    {
        // Arrange
        var serverMapping = new TypeMapping
        {
            Properties = CreateProperties(
            ("alias", new FieldAliasProperty { Path = "target" }),
            ("target", new KeywordProperty()))
        };
        using var resolver = new ElasticMappingResolver(() => serverMapping, _inferrer, logger: _logger);

        // Act
        var followed = resolver.GetMapping("alias", followAlias: true);
        var cachedFollowed = resolver.GetMapping("alias", followAlias: true);
        var unfollowed = resolver.GetMapping("alias");

        // Assert
        Assert.NotNull(followed);
        Assert.True(followed.Found);
        Assert.Equal("target", followed.FullPath);
        Assert.IsType<KeywordProperty>(followed.Property);

        Assert.NotNull(cachedFollowed);
        Assert.True(cachedFollowed.Found);
        Assert.Equal("target", cachedFollowed.FullPath);
        Assert.IsType<KeywordProperty>(cachedFollowed.Property);

        Assert.NotNull(unfollowed);
        Assert.True(unfollowed.Found);
        Assert.IsType<FieldAliasProperty>(unfollowed.Property);
    }

    [Fact]
    public void Dispose_OnNullInstance_IsNoOpAndInstanceRemainsUsable()
    {
        // Arrange - NullInstance is shared process wide, so disposing it must not poison it for other consumers.
        var resolver = ElasticMappingResolver.NullInstance;
        Assert.False(resolver.GetMapping("name")?.Found);

        // Act
        resolver.Dispose();

        // Assert
        Assert.False(resolver.GetMapping("name")?.Found);
    }

    [Fact]
    public void GetMapping_WithSuppressedReloads_LogsAtMostOneWarningPerWarningInterval()
    {
        // Arrange - a flood of lookups against fields missing from a current mapping is throttled; the
        // resulting warnings must be rate limited so query traffic cannot flood the log.
        var capturingLogger = new CapturingLogger();
        var timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int fetchCount = 0;
        using var resolver = new ElasticMappingResolver(() =>
        {
            Interlocked.Increment(ref fetchCount);
            return CreateTextWithKeywordMapping("name");
        }, _inferrer, timeProvider, capturingLogger);

        // A reload interval longer than the warning rate limit window keeps every later miss suppressed,
        // making the warning cadence deterministic.
        resolver.UnmappedFieldRefreshInterval = TimeSpan.FromMinutes(5);

        Assert.True(resolver.GetMapping("name")?.Found);

        // Act - the first miss reloads and arms the throttle; every later miss is suppressed by it.
        Assert.False(resolver.GetMapping("missing1")?.Found);
        resolver.GetMapping("missing2");
        int warningsAfterFirstSuppression = CountUnresolvedFieldWarnings(capturingLogger);

        resolver.GetMapping("missing3");
        timeProvider.Advance(TimeSpan.FromSeconds(45));
        resolver.GetMapping("missing4");

        timeProvider.Advance(TimeSpan.FromSeconds(16));
        resolver.GetMapping("missing5");

        // Assert
        Assert.Equal(2, fetchCount);
        Assert.Equal(1, warningsAfterFirstSuppression);
        Assert.Equal(2, CountUnresolvedFieldWarnings(capturingLogger));
    }

    private static int CountUnresolvedFieldWarnings(CapturingLogger logger)
    {
        return logger.Entries.Count(e => e.Level == MEL.LogLevel.Warning && e.Message.Contains("Unable to resolve mapping for field"));
    }

    private static Properties CreateProperties(params (string Name, IProperty Property)[] properties)
    {
        var props = new Properties();
        foreach ((string name, var property) in properties)
            props.Add(name, property);

        return props;
    }

    private sealed class ZeroOriginTimeProvider : TimeProvider
    {
        private long _timestamp;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Read(ref _timestamp);

        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddTicks(GetTimestamp());

        public void Advance(TimeSpan value) => Interlocked.Add(ref _timestamp, value.Ticks);
    }

    /// <summary>
    /// Builds a mapping containing the original field plus an <c>idx.&lt;name&gt;</c> custom field of the
    /// kind created at runtime by an <c>idx.*</c> dynamic template.
    /// </summary>
    private static TypeMapping CreateDynamicCustomFieldMapping(string existingFieldName, string customFieldName, IProperty customField)
    {
        var mapping = CreateTextWithKeywordMapping(existingFieldName);
        mapping.Properties!.Add("idx", new ObjectProperty { Properties = CreateProperties((customFieldName, customField)) });

        return mapping;
    }

    private static TypeMapping CreateAsyncParserMapping()
    {
        var items = new Properties { { "status", new KeywordProperty() } };
        var mapping = CreateTextWithKeywordAndSortMapping("title");
        mapping.Properties!.Add("items", new NestedProperty { Properties = items });
        mapping.Properties.Add("location", new GeoPointProperty());
        return mapping;
    }

    private static TypeMapping CreateTextWithKeywordMapping(string fieldName)
    {
        var subFields = new Properties();
        subFields.Add("keyword", new KeywordProperty { IgnoreAbove = 256 });

        var props = new Properties();
        props.Add(fieldName, new TextProperty { Fields = subFields });

        return new TypeMapping { Properties = props };
    }

    private static TypeMapping CreateTextWithKeywordAndSortMapping(string fieldName)
    {
        var subFields = new Properties();
        subFields.Add("keyword", new KeywordProperty { IgnoreAbove = 256 });
        subFields.Add("sort", new KeywordProperty { IgnoreAbove = 256 });

        var props = new Properties();
        props.Add(fieldName, new TextProperty { Fields = subFields });

        return new TypeMapping { Properties = props };
    }

    private static TypeMapping CreateTextOnlyMapping(string fieldName)
    {
        var props = new Properties();
        props.Add(fieldName, new TextProperty());

        return new TypeMapping { Properties = props };
    }

    [Fact]
    public void GetFieldType_WithUnsignedLongProperty_ReturnsLong()
    {
        var mapping = new TypeMapping
        {
            Properties = new Properties
            {
                { "counter", new UnsignedLongNumberProperty() }
            }
        };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var result = resolver.GetFieldType("counter");

        Assert.Equal(FieldType.Long, result);
    }

    [Fact]
    public void GetFieldType_WithDateNanosProperty_ReturnsDateNanos()
    {
        var mapping = new TypeMapping
        {
            Properties = new Properties
            {
                { "timestamp", new DateNanosProperty() }
            }
        };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var result = resolver.GetFieldType("timestamp");

        Assert.Equal(FieldType.DateNanos, result);
    }

    [Fact]
    public void GetFieldType_WithSearchAsYouTypeProperty_ReturnsSearchAsYouType()
    {
        var mapping = new TypeMapping
        {
            Properties = new Properties
            {
                { "suggest", new SearchAsYouTypeProperty() }
            }
        };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var result = resolver.GetFieldType("suggest");

        Assert.Equal(FieldType.SearchAsYouType, result);
    }

    [Fact]
    public void GetFieldType_WithConstantKeywordProperty_ReturnsConstantKeyword()
    {
        var mapping = new TypeMapping
        {
            Properties = new Properties
            {
                { "tenant", new ConstantKeywordProperty() }
            }
        };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var result = resolver.GetFieldType("tenant");

        Assert.Equal(FieldType.ConstantKeyword, result);
    }

    [Fact]
    public void GetFieldType_WithFlattenedProperty_ReturnsFlattened()
    {
        var mapping = new TypeMapping
        {
            Properties = new Properties
            {
                { "labels", new FlattenedProperty() }
            }
        };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var result = resolver.GetFieldType("labels");

        Assert.Equal(FieldType.Flattened, result);
    }

    [Fact]
    public void GetFieldType_WithJoinProperty_ReturnsJoin()
    {
        var mapping = new TypeMapping
        {
            Properties = new Properties
            {
                { "relation", new JoinProperty() }
            }
        };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var result = resolver.GetFieldType("relation");

        Assert.Equal(FieldType.Join, result);
    }

    [Fact]
    public async Task BuildQueryAsync_WithMultiLevelNesting_UsesDeepestNestedPath()
    {
        var grandchildProps = new Properties
        {
            { "name", new KeywordProperty() }
        };
        var childProps = new Properties
        {
            { "child", new NestedProperty { Properties = grandchildProps } }
        };
        var rootProps = new Properties
        {
            { "parent", new NestedProperty { Properties = childProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested());

        var query = await parser.BuildQueryAsync("parent.child.name:test",
            new ElasticQueryVisitorContext { UseScoring = true });

        Assert.NotNull(query);
        string json = SerializeQuery(query);
        Assert.Contains("\"path\":\"parent.child\"", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithNestedFilter_AppliesFilterPerChild()
    {
        var nestedChildProps = new Properties
        {
            { "status", new KeywordProperty() },
            { "priority", new KeywordProperty() },
            { "visible", new BooleanProperty() }
        };
        var rootProps = new Properties
        {
            { "items", new NestedProperty { Properties = nestedChildProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        int filterCallCount = 0;
        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested()
            .UseNestedFilter((path, orig, resolved, ctx) =>
            {
                Interlocked.Increment(ref filterCallCount);
                return path is "items"
                    ? (Query)new TermQuery("items.visible", true)
                    : null;
            }));

        var query = await parser.BuildQueryAsync("items.status:active AND items.priority:high",
            new ElasticQueryVisitorContext { UseScoring = true });

        Assert.NotNull(query);
        Assert.True(filterCallCount >= 2, $"Filter should be called per child, got {filterCallCount} calls");

        string json = SerializeQuery(query);
        Assert.Contains("items.visible", json);
        Assert.Contains("\"path\":\"items\"", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithOrQueryAndDistinctFilters_PreservesPerChildFilters()
    {
        var nestedChildProps = new Properties
        {
            { "status", new KeywordProperty() },
            { "priority", new KeywordProperty() },
            { "status_filter", new KeywordProperty() },
            { "priority_filter", new KeywordProperty() }
        };
        var rootProps = new Properties
        {
            { "items", new NestedProperty { Properties = nestedChildProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested()
            .UseNestedFilter((path, orig, resolved, ctx) =>
            {
                if (path is not "items")
                    return null;

                return resolved switch
                {
                    "items.status" => (Query)new TermQuery("items.status_filter", "A"),
                    "items.priority" => (Query)new TermQuery("items.priority_filter", "B"),
                    _ => null
                };
            }));

        var query = await parser.BuildQueryAsync("items.status:active OR items.priority:high",
            new ElasticQueryVisitorContext { UseScoring = true });

        Assert.NotNull(query);
        string json = SerializeQuery(query);

        Assert.Contains("items.status_filter", json);
        Assert.Contains("items.priority_filter", json);
        Assert.Contains("\"path\":\"items\"", json);
        Assert.Contains("should", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithMixedNestedLevels_ProducesCorrelatedNestedChain()
    {
        var grandchildProps = new Properties
        {
            { "name", new KeywordProperty() }
        };
        var childProps = new Properties
        {
            { "name", new KeywordProperty() },
            { "child", new NestedProperty { Properties = grandchildProps } }
        };
        var rootProps = new Properties
        {
            { "parent", new NestedProperty { Properties = childProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested());

        var query = await parser.BuildQueryAsync("parent.name:Bob AND parent.child.name:Alice",
            new ElasticQueryVisitorContext { UseScoring = true });

        Assert.NotNull(query);
        string json = SerializeQuery(query);

        Assert.Contains("\"path\":\"parent\"", json);
        Assert.Contains("\"path\":\"parent.child\"", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithNegatedChildInMultiLevel_ProducesCorrelatedNegation()
    {
        var grandchildProps = new Properties
        {
            { "name", new KeywordProperty() }
        };
        var childProps = new Properties
        {
            { "name", new KeywordProperty() },
            { "child", new NestedProperty { Properties = grandchildProps } }
        };
        var rootProps = new Properties
        {
            { "parent", new NestedProperty { Properties = childProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested());

        var query = await parser.BuildQueryAsync("parent.name:Bob AND NOT parent.child.name:Alice",
            new ElasticQueryVisitorContext { UseScoring = true });

        Assert.NotNull(query);
        string json = SerializeQuery(query);

        Assert.Contains("\"path\":\"parent\"", json);
        Assert.Contains("\"path\":\"parent.child\"", json);
        Assert.Contains("must_not", json);
        Assert.Contains("Bob", json);
        Assert.Contains("Alice", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithSiblingNestedPaths_FoldsIntoSharedParent()
    {
        var childAProps = new Properties
        {
            { "name", new KeywordProperty() }
        };
        var childBProps = new Properties
        {
            { "name", new KeywordProperty() }
        };
        var rootProps = new Properties
        {
            { "parent", new NestedProperty
                {
                    Properties = new Properties
                    {
                        { "childA", new NestedProperty { Properties = childAProps } },
                        { "childB", new NestedProperty { Properties = childBProps } }
                    }
                }
            }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested());

        var query = await parser.BuildQueryAsync("parent.childA.name:X AND parent.childB.name:Y",
            new ElasticQueryVisitorContext { UseScoring = true });

        Assert.NotNull(query);
        string json = SerializeQuery(query);

        Assert.Contains("\"path\":\"parent\"", json);
        Assert.Contains("\"path\":\"parent.childA\"", json);
        Assert.Contains("\"path\":\"parent.childB\"", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithNegatedNestedField_WrapsMustNotOutsideNestedQuery()
    {
        var itemProps = new Properties
        {
            { "status", new KeywordProperty() }
        };
        var rootProps = new Properties
        {
            { "title", new KeywordProperty() },
            { "items", new NestedProperty { Properties = itemProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested());

        var query = await parser.BuildQueryAsync("title:Hello AND NOT items.status:archived",
            new ElasticQueryVisitorContext { UseScoring = true });

        Assert.NotNull(query);
        string json = SerializeQuery(query);

        Assert.Contains("\"path\":\"items\"", json);
        Assert.Contains("must_not", json);
        Assert.Contains("items.status", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithNegatedNestedFieldAndFilter_AppliesFilterBeforeNegating()
    {
        var itemProps = new Properties
        {
            { "status", new KeywordProperty() },
            { "visible", new BooleanProperty() }
        };
        var rootProps = new Properties
        {
            { "title", new KeywordProperty() },
            { "items", new NestedProperty { Properties = itemProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested()
            .UseNestedFilter((path, orig, resolved, ctx) =>
                path is "items" ? (Query)new TermQuery("items.visible", true) : null));

        var query = await parser.BuildQueryAsync("title:Hello AND NOT items.status:archived",
            new ElasticQueryVisitorContext { UseScoring = true });

        Assert.NotNull(query);
        string json = SerializeQuery(query);

        Assert.Contains("\"path\":\"items\"", json);
        Assert.Contains("must_not", json);
        Assert.Contains("items.status", json);
        Assert.Contains("items.visible", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithOrGroupMixedLevels_PreservesBranchBoundaries()
    {
        var grandchildProps = new Properties
        {
            { "name", new KeywordProperty() }
        };
        var childProps = new Properties
        {
            { "name", new KeywordProperty() },
            { "child", new NestedProperty { Properties = grandchildProps } }
        };
        var rootProps = new Properties
        {
            { "parent", new NestedProperty { Properties = childProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested());

        var query = await parser.BuildQueryAsync(
            "(parent.name:Bob AND parent.child.name:Alice) OR (parent.name:Sue AND parent.child.name:Charlie)",
            new ElasticQueryVisitorContext { UseScoring = true });

        Assert.NotNull(query);
        string json = SerializeQuery(query);

        Assert.Contains("Bob", json);
        Assert.Contains("Alice", json);
        Assert.Contains("Sue", json);
        Assert.Contains("Charlie", json);
        Assert.Contains("\"path\":\"parent\"", json);
        Assert.Contains("\"path\":\"parent.child\"", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithExplicitNestedGroupAndDeeperChild_WrapsChildInNestedQuery()
    {
        var grandchildProps = new Properties
        {
            { "name", new KeywordProperty() }
        };
        var childProps = new Properties
        {
            { "name", new KeywordProperty() },
            { "child", new NestedProperty { Properties = grandchildProps } }
        };
        var rootProps = new Properties
        {
            { "parent", new NestedProperty { Properties = childProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested());

        var query = await parser.BuildQueryAsync("parent:(parent.child.name:Alice)",
            new ElasticQueryVisitorContext { UseScoring = true });

        Assert.NotNull(query);
        string json = SerializeQuery(query);

        Assert.Contains("\"path\":\"parent\"", json);
        Assert.Contains("\"path\":\"parent.child\"", json);
        Assert.Contains("Alice", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithDefaultFieldNestedAndFilter_AppliesNestedWrapperWithFilter()
    {
        var itemProps = new Properties
        {
            { "status", new KeywordProperty() },
            { "visible", new BooleanProperty() }
        };
        var rootProps = new Properties
        {
            { "items", new NestedProperty { Properties = itemProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .SetDefaultFields(["items.status"])
            .UseMappings(resolver)
            .UseNested()
            .UseNestedFilter((path, orig, resolved, ctx) =>
                path is "items" ? (Query)new TermQuery("items.visible", true) : null));

        var query = await parser.BuildQueryAsync("active",
            new ElasticQueryVisitorContext { UseScoring = true });

        Assert.NotNull(query);
        string json = SerializeQuery(query);

        Assert.Contains("\"path\":\"items\"", json);
        Assert.Contains("items.status", json);
        Assert.Contains("items.visible", json);
        Assert.Contains("\"filter\"", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithMultipleDefaultFieldsAndDistinctFilters_AppliesPerFieldFilter()
    {
        var itemProps = new Properties
        {
            { "status", new KeywordProperty() },
            { "priority", new KeywordProperty() }
        };
        var rootProps = new Properties
        {
            { "items", new NestedProperty { Properties = itemProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested()
            .SetDefaultFields(["items.status", "items.priority"])
            .UseNestedFilter((path, field, originalField, ctx) =>
            {
                if (field == "items.status")
                    return Task.FromResult<Query?>(new TermQuery("items.type", "status_filter"));
                if (field == "items.priority")
                    return Task.FromResult<Query?>(new TermQuery("items.type", "priority_filter"));
                return Task.FromResult<Query?>(null);
            }));

        var result = await parser.BuildQueryAsync("active");

        Assert.NotNull(result);
        string json = SerializeQuery(result);

        Assert.Contains("nested", json);
        Assert.Contains("status_filter", json);
        Assert.Contains("priority_filter", json);
        Assert.Contains("items.status", json);
        Assert.Contains("items.priority", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithExplicitNestedGroupAndNegatedDeeperChild_ProducesCorrelatedNegation()
    {
        var grandchildProps = new Properties
        {
            { "name", new KeywordProperty() }
        };
        var childProps = new Properties
        {
            { "name", new KeywordProperty() },
            { "child", new NestedProperty { Properties = grandchildProps } }
        };
        var rootProps = new Properties
        {
            { "parent", new NestedProperty { Properties = childProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested());

        var result = await parser.BuildQueryAsync("parent:(parent.name:Bob AND NOT parent.child.name:Alice)");

        Assert.NotNull(result);
        string json = SerializeQuery(result);

        Assert.Contains("\"path\":\"parent\"", json);
        Assert.Contains("Bob", json);
        Assert.Contains("Alice", json);
        Assert.Contains("must_not", json);
        Assert.Contains("\"path\":\"parent.child\"", json);
    }

    private string SerializeQuery(Query query)
    {
        var client = new ElasticsearchClient(_clientSettings);
        using var stream = new System.IO.MemoryStream();
        client.RequestResponseSerializer.Serialize(query, stream);
        return System.Text.Encoding.UTF8.GetString(stream.ToArray());
    }

    private string Serialize<T>(T value)
    {
        var client = new ElasticsearchClient(_clientSettings);
        using var stream = new System.IO.MemoryStream();
        client.RequestResponseSerializer.Serialize(value, stream);
        return System.Text.Encoding.UTF8.GetString(stream.ToArray());
    }

    [Fact]
    public async Task BuildSortAsync_WithMultiLevelNestedField_ProducesHierarchicalNestedSort()
    {
        var grandchildProps = new Properties
        {
            { "score", new IntegerNumberProperty() }
        };
        var childProps = new Properties
        {
            { "child", new NestedProperty { Properties = grandchildProps } }
        };
        var rootProps = new Properties
        {
            { "parent", new NestedProperty { Properties = childProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested());

        var sorts = await parser.BuildSortAsync("-parent.child.score");

        Assert.NotNull(sorts);
        var sortList = sorts.ToList();
        Assert.Single(sortList);

        string json = Serialize(sortList);
        Assert.Contains("parent.child.score", json);
        Assert.Contains("desc", json);
        Assert.Contains("\"path\":\"parent\"", json);
        Assert.Contains("\"path\":\"parent.child\"", json);
    }

    [Fact]
    public async Task BuildSortAsync_WithUnsignedLongField_UsesLongUnmappedType()
    {
        var mapping = new TypeMapping
        {
            Properties = new Properties
            {
                { "counter", new UnsignedLongNumberProperty() }
            }
        };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c.UseMappings(resolver));

        var sorts = await parser.BuildSortAsync("-counter");

        Assert.NotNull(sorts);
        var sortList = sorts.ToList();
        Assert.Single(sortList);

        string json = Serialize(sortList);
        Assert.Contains("counter", json);
        Assert.Contains("desc", json);
        Assert.Contains("long", json);
    }

    [Fact]
    public async Task BuildSortAsync_WithMultiLevelNestedFieldAndFilter_AppliesFilterOnInnermost()
    {
        var grandchildProps = new Properties
        {
            { "score", new IntegerNumberProperty() }
        };
        var childProps = new Properties
        {
            { "child", new NestedProperty { Properties = grandchildProps } }
        };
        var rootProps = new Properties
        {
            { "parent", new NestedProperty { Properties = childProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested()
            .UseNestedFilter((path, field, originalField, ctx) =>
                Task.FromResult<Query?>((Query)new TermQuery($"{path}.active", true))));

        var sorts = await parser.BuildSortAsync("-parent.child.score");

        Assert.NotNull(sorts);
        var sortList = sorts.ToList();
        Assert.Single(sortList);

        string json = Serialize(sortList);
        Assert.Contains("\"path\":\"parent\"", json);
        Assert.Contains("\"path\":\"parent.child\"", json);
        Assert.Contains("\"filter\"", json);
    }

    [Fact]
    public async Task BuildAggregationsAsync_WithMultiLevelNestedField_ProducesHierarchicalNestedAggregation()
    {
        var grandchildProps = new Properties
        {
            { "name", new KeywordProperty() }
        };
        var childProps = new Properties
        {
            { "child", new NestedProperty { Properties = grandchildProps } }
        };
        var rootProps = new Properties
        {
            { "parent", new NestedProperty { Properties = childProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested());

        var aggs = await parser.BuildAggregationsAsync("terms:parent.child.name");

        Assert.NotNull(aggs);
        string json = Serialize(aggs);

        Assert.Contains("nested_parent", json);
        Assert.Contains("\"path\":\"parent\"", json);
        Assert.Contains("nested_parent.child", json);
        Assert.Contains("\"path\":\"parent.child\"", json);
    }

    [Fact]
    public async Task BuildAggregationsAsync_WithParentAndChildLevelAggs_PreservesBothUnderSameWrapper()
    {
        var grandchildProps = new Properties
        {
            { "name", new KeywordProperty() }
        };
        var childProps = new Properties
        {
            { "name", new KeywordProperty() },
            { "child", new NestedProperty { Properties = grandchildProps } }
        };
        var rootProps = new Properties
        {
            { "parent", new NestedProperty { Properties = childProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested());

        var aggs = await parser.BuildAggregationsAsync("terms:parent.name terms:parent.child.name");

        Assert.NotNull(aggs);
        string json = Serialize(aggs);

        Assert.Contains("nested_parent", json);
        Assert.Contains("\"path\":\"parent\"", json);
        Assert.Contains("nested_parent.child", json);
        Assert.Contains("\"path\":\"parent.child\"", json);
        Assert.Contains("terms_parent.name", json);
        Assert.Contains("terms_parent.child.name", json);
    }

    [Fact]
    public async Task BuildAggregationsAsync_WithFilteredParentAndChildAggs_DoesNotOverwrite()
    {
        var grandchildProps = new Properties
        {
            { "status", new KeywordProperty() }
        };
        var childProps = new Properties
        {
            { "name", new KeywordProperty() },
            { "child", new NestedProperty { Properties = grandchildProps } }
        };
        var rootProps = new Properties
        {
            { "parent", new NestedProperty { Properties = childProps } }
        };
        var mapping = new TypeMapping { Properties = rootProps };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c
            .UseMappings(resolver)
            .UseNested()
            .UseNestedFilter((path, field, originalField, ctx) =>
                Task.FromResult<Query?>((Query)new TermQuery($"{path}.active", true))));

        var aggs = await parser.BuildAggregationsAsync("terms:parent.name terms:parent.child.status");

        Assert.NotNull(aggs);
        string json = Serialize(aggs);

        Assert.Contains("terms_parent.name", json);
        Assert.Contains("terms_parent.child.status", json);
    }

    [Fact]
    public async Task BuildQueryAsync_WithUnsignedLongValueExceedingInt64Max_PreservesAsString()
    {
        var mapping = new TypeMapping
        {
            Properties = new Properties
            {
                { "counter", new UnsignedLongNumberProperty() }
            }
        };
        var resolver = new ElasticMappingResolver(mapping, _inferrer, () => null, logger: _logger);

        var parser = new ElasticQueryParser(c => c.UseMappings(resolver));

        var query = await parser.BuildQueryAsync("counter:18446744073709551615");

        Assert.NotNull(query);
        string json = SerializeQuery(query);
        Assert.Contains("counter", json);
        Assert.Contains("18446744073709551615", json);
    }

    private sealed class BlockingTimeProvider : TimeProvider, IDisposable
    {
        private readonly ManualResetEventSlim _timestampReadBlocked = new(false);
        private readonly ManualResetEventSlim _releaseTimestampRead = new(false);
        private long _timestamp;
        private int _blockNextTimestampRead;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddTicks(Volatile.Read(ref _timestamp));

        public override long GetTimestamp()
        {
            if (Interlocked.Exchange(ref _blockNextTimestampRead, 0) == 1)
            {
                _timestampReadBlocked.Set();
                _releaseTimestampRead.Wait(TimeSpan.FromSeconds(30));
            }

            return Volatile.Read(ref _timestamp);
        }

        public void Advance(TimeSpan value) => Interlocked.Add(ref _timestamp, value.Ticks);

        public void BlockNextTimestampRead()
        {
            _timestampReadBlocked.Reset();
            _releaseTimestampRead.Reset();
            Volatile.Write(ref _blockNextTimestampRead, 1);
        }

        public bool WaitUntilBlocked(TimeSpan timeout) => _timestampReadBlocked.Wait(timeout);

        public void ReleaseTimestampRead() => _releaseTimestampRead.Set();

        public void Dispose()
        {
            _releaseTimestampRead.Set();
            _timestampReadBlocked.Dispose();
            _releaseTimestampRead.Dispose();
        }
    }

    private sealed class NonPumpingSynchronizationContext : SynchronizationContext
    {
        public override void Post(SendOrPostCallback d, object? state)
        {
        }
    }

    private static Task<T> RunWithNonPumpingSynchronizationContext<T>(Func<T> action)
    {
        var completion = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        var thread = new Thread(() =>
        {
            SynchronizationContext.SetSynchronizationContext(new NonPumpingSynchronizationContext());

            try
            {
                completion.TrySetResult(action());
            }
            catch (Exception ex)
            {
                completion.TrySetException(ex);
            }
        })
        {
            IsBackground = true
        };

        thread.Start();
        return completion.Task;
    }

    private sealed class CapturingLogger : MEL.ILogger
    {
        public List<(MEL.LogLevel Level, string Message)> Entries { get; } = new();
        private readonly object _lock = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(MEL.LogLevel logLevel) => true;

        public void Log<TState>(MEL.LogLevel logLevel, MEL.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (_lock)
                Entries.Add((logLevel, formatter(state, exception)));
        }
    }
}
