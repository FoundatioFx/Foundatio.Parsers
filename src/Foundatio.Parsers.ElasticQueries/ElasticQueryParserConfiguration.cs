using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Foundatio.Parsers.ElasticQueries.Visitors;
using Foundatio.Parsers.LuceneQueries;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Foundatio.Parsers.ElasticQueries;

/// <summary>
/// Resolves an optional filter to inject inside nested queries, aggregations, and sorts.
/// Called for each nested field node that is not inside an explicit nested group, and once
/// for each explicit nested group node during visitor traversal.
/// Return null to skip filtering for a given field.
/// </summary>
/// <param name="nestedPath">The detected nested mapping path (e.g., "resellers").</param>
/// <param name="originalField">The field name before alias resolution (from GetOriginalField()).</param>
/// <param name="resolvedField">The field name after alias resolution (the current node.Field).</param>
/// <param name="context">The visitor context, providing Data dictionary for arbitrary state.</param>
public delegate Task<Query?> NestedFilterResolver(
    string nestedPath,
    string originalField,
    string resolvedField,
    IQueryVisitorContext context
);

public class ElasticQueryParserConfiguration
{
    private ILogger _logger = NullLogger.Instance;
    private int? _nestedPriority;

    public ElasticQueryParserConfiguration()
    {
        AddQueryVisitor(new CombineQueriesVisitor(), 10000);
        AddSortVisitor(new TermToFieldVisitor(), 0);
        AddAggregationVisitor(new AssignOperationTypeVisitor(), 0);
        AddAggregationVisitor(new CombineAggregationsVisitor(), 10000);
        AddVisitor(new FieldResolverQueryVisitor((field, context) => FieldResolver is not null ? FieldResolver(field, context) : Task.FromResult<string?>(null)), 10);
        AddVisitor(new MappingValidationVisitor(), 20);
        AddVisitor(new ValidationVisitor(), 30);
    }

    public ILoggerFactory LoggerFactory { get; private set; } = NullLoggerFactory.Instance;
    public string[]? DefaultFields { get; private set; }
    public QueryFieldResolver? FieldResolver { get; private set; }
    public IncludeResolver? IncludeResolver { get; private set; }
    public NestedFilterResolver? NestedFilterResolver { get; private set; }
    public RuntimeFieldResolver? RuntimeFieldResolver { get; private set; }
    public bool? EnableRuntimeFieldResolver { get; private set; }
    public ElasticMappingResolver? MappingResolver { get; private set; }
    public QueryValidationOptions? ValidationOptions { get; private set; }
    public Func<string, Task<string>>? GeoLocationResolver { get; private set; }
    public ChainedQueryVisitor SortVisitor { get; } = new ChainedQueryVisitor();
    public ChainedQueryVisitor QueryVisitor { get; } = new ChainedQueryVisitor();
    public ChainedQueryVisitor AggregationVisitor { get; } = new ChainedQueryVisitor();

    public ElasticQueryParserConfiguration SetLoggerFactory(ILoggerFactory loggerFactory)
    {
        LoggerFactory = loggerFactory ?? NullLoggerFactory.Instance;
        _logger = LoggerFactory.CreateLogger<ElasticQueryParserConfiguration>();

        return this;
    }

    public ElasticQueryParserConfiguration SetDefaultFields(string[] fields)
    {
        DefaultFields = fields;
        return this;
    }

    public ElasticQueryParserConfiguration UseFieldResolver(QueryFieldResolver? resolver, int priority = 10)
    {
        FieldResolver = resolver;
        ReplaceVisitor<FieldResolverQueryVisitor>(new FieldResolverQueryVisitor(resolver), priority);
        // Equal priorities preserve insertion order, so mapping validation follows the replacement resolver.
        ReplaceVisitor<MappingValidationVisitor>(new MappingValidationVisitor(), Math.Max(20, priority));

        return this;
    }

    public ElasticQueryParserConfiguration UseFieldMap(IDictionary<string, string>? fields, int priority = 10)
    {
        if (fields is not null)
            return UseFieldResolver(fields.ToHierarchicalFieldResolver(), priority);

        return UseFieldResolver(null);
    }

    public ElasticQueryParserConfiguration UseGeo(Func<string, string> resolveGeoLocation, int priority = 200)
    {
        return UseGeo(location => Task.FromResult(resolveGeoLocation(location)), priority);
    }

    public ElasticQueryParserConfiguration UseGeo(Func<string, Task<string>>? resolveGeoLocation, int priority = 200)
    {
        GeoLocationResolver = resolveGeoLocation;
        return AddVisitor(new GeoVisitor(resolveGeoLocation), priority);
    }

    /// <summary>Expands named includes in queries, aggregations, and sorts.</summary>
    /// <remarks>Aggregations use a priority of -1 when <paramref name="priority"/> is 0 or higher, because includes must expand before operation types are assigned.</remarks>
    public ElasticQueryParserConfiguration UseIncludes(IncludeResolver includeResolver, ShouldSkipIncludeFunc? shouldSkipInclude = null, int priority = 0)
    {
        IncludeResolver = includeResolver;

        var includeVisitor = new IncludeVisitor(shouldSkipInclude);
        QueryVisitor.AddVisitor(includeVisitor, priority);
        // AssignOperationTypeVisitor runs at priority 0, and anything expanded after it is silently dropped.
        AggregationVisitor.AddVisitor(includeVisitor, Math.Min(priority, -1));
        SortVisitor.AddVisitor(includeVisitor, priority);

        return this;
    }

    public ElasticQueryParserConfiguration UseOptInRuntimeFieldResolver(RuntimeFieldResolver fieldResolver)
    {
        EnableRuntimeFieldResolver = false;
        RuntimeFieldResolver = fieldResolver;

        return this;
    }

    public ElasticQueryParserConfiguration UseRuntimeFieldResolver(RuntimeFieldResolver fieldResolver)
    {
        RuntimeFieldResolver = fieldResolver;

        return this;
    }

    public ElasticQueryParserConfiguration UseIncludes(Func<string, string?> resolveInclude, ShouldSkipIncludeFunc? shouldSkipInclude = null, int priority = 0)
    {
        return UseIncludes(name => Task.FromResult(resolveInclude(name)), shouldSkipInclude, priority);
    }

    public ElasticQueryParserConfiguration UseIncludes(IDictionary<string, string> includes, ShouldSkipIncludeFunc? shouldSkipInclude = null, int priority = 0)
    {
        return UseIncludes(name => includes.ContainsKey(name) ? includes[name] : null, shouldSkipInclude, priority);
    }

    public ElasticQueryParserConfiguration SetValidationOptions(QueryValidationOptions options)
    {
        ValidationOptions = options;
        return this;
    }

    public ElasticQueryParserConfiguration UseNested(int priority = 300)
    {
        _nestedPriority = priority;
        RemoveVisitor<NestedVisitor>();

        return AddVisitor(new NestedVisitor(NestedFilterResolver), priority);
    }

    public ElasticQueryParserConfiguration UseNestedFilter(NestedFilterResolver? resolver)
    {
        NestedFilterResolver = resolver;
        if (_nestedPriority.HasValue)
        {
            RemoveVisitor<NestedVisitor>();
            AddVisitor(new NestedVisitor(resolver), _nestedPriority.Value);
        }

        return this;
    }

    public ElasticQueryParserConfiguration UseNestedFilter(
        Func<string, string, string, IQueryVisitorContext, Query?>? resolver)
    {
        if (resolver is null)
            return UseNestedFilter((NestedFilterResolver?)null);

        return UseNestedFilter((path, orig, resolved, ctx) =>
            Task.FromResult(resolver(path, orig, resolved, ctx)));
    }

    public ElasticQueryParserConfiguration AddVisitor(IChainableQueryVisitor visitor, int priority = 0)
    {
        QueryVisitor.AddVisitor(visitor, priority);
        AggregationVisitor.AddVisitor(visitor, priority);
        SortVisitor.AddVisitor(visitor, priority);

        return this;
    }

    public ElasticQueryParserConfiguration RemoveVisitor<T>() where T : IChainableQueryVisitor
    {
        QueryVisitor.RemoveVisitor<T>();
        AggregationVisitor.RemoveVisitor<T>();
        SortVisitor.RemoveVisitor<T>();

        return this;
    }

    public ElasticQueryParserConfiguration ReplaceVisitor<T>(IChainableQueryVisitor visitor, int? newPriority = null) where T : IChainableQueryVisitor
    {
        QueryVisitor.ReplaceVisitor<T>(visitor, newPriority);
        AggregationVisitor.ReplaceVisitor<T>(visitor, newPriority);
        SortVisitor.ReplaceVisitor<T>(visitor, newPriority);

        return this;
    }

    public ElasticQueryParserConfiguration AddVisitorBefore<T>(IChainableQueryVisitor visitor)
    {
        QueryVisitor.AddVisitorBefore<T>(visitor);
        AggregationVisitor.AddVisitorBefore<T>(visitor);
        SortVisitor.AddVisitorBefore<T>(visitor);

        return this;
    }

    public ElasticQueryParserConfiguration AddVisitorAfter<T>(IChainableQueryVisitor visitor)
    {
        QueryVisitor.AddVisitorAfter<T>(visitor);
        AggregationVisitor.AddVisitorAfter<T>(visitor);
        SortVisitor.AddVisitorAfter<T>(visitor);

        return this;
    }

    public ElasticQueryParserConfiguration AddQueryVisitor(IChainableQueryVisitor visitor, int priority = 0)
    {
        QueryVisitor.AddVisitor(visitor, priority);

        return this;
    }

    public ElasticQueryParserConfiguration RemoveQueryVisitor<T>() where T : IChainableQueryVisitor
    {
        QueryVisitor.RemoveVisitor<T>();

        return this;
    }

    public ElasticQueryParserConfiguration ReplaceQueryVisitor<T>(IChainableQueryVisitor visitor, int? newPriority = null) where T : IChainableQueryVisitor
    {
        QueryVisitor.ReplaceVisitor<T>(visitor, newPriority);

        return this;
    }

    public ElasticQueryParserConfiguration AddQueryVisitorBefore<T>(IChainableQueryVisitor visitor)
    {
        QueryVisitor.AddVisitorBefore<T>(visitor);

        return this;
    }

    public ElasticQueryParserConfiguration AddQueryVisitorAfter<T>(IChainableQueryVisitor visitor)
    {
        QueryVisitor.AddVisitorAfter<T>(visitor);

        return this;
    }

    public ElasticQueryParserConfiguration AddSortVisitor(IChainableQueryVisitor visitor, int priority = 0)
    {
        SortVisitor.AddVisitor(visitor, priority);

        return this;
    }

    public ElasticQueryParserConfiguration RemoveSortVisitor<T>() where T : IChainableQueryVisitor
    {
        SortVisitor.RemoveVisitor<T>();

        return this;
    }

    public ElasticQueryParserConfiguration ReplaceSortVisitor<T>(IChainableQueryVisitor visitor, int? newPriority = null) where T : IChainableQueryVisitor
    {
        SortVisitor.ReplaceVisitor<T>(visitor, newPriority);

        return this;
    }

    public ElasticQueryParserConfiguration AddSortVisitorBefore<T>(IChainableQueryVisitor visitor)
    {
        SortVisitor.AddVisitorBefore<T>(visitor);

        return this;
    }

    public ElasticQueryParserConfiguration AddSortVisitorAfter<T>(IChainableQueryVisitor visitor)
    {
        SortVisitor.AddVisitorAfter<T>(visitor);

        return this;
    }

    public ElasticQueryParserConfiguration AddAggregationVisitor(IChainableQueryVisitor visitor, int priority = 0)
    {
        AggregationVisitor.AddVisitor(visitor, priority);

        return this;
    }

    public ElasticQueryParserConfiguration RemoveAggregationVisitor<T>() where T : IChainableQueryVisitor
    {
        AggregationVisitor.RemoveVisitor<T>();

        return this;
    }

    public ElasticQueryParserConfiguration ReplaceAggregationVisitor<T>(IChainableQueryVisitor visitor, int? newPriority = null) where T : IChainableQueryVisitor
    {
        AggregationVisitor.ReplaceVisitor<T>(visitor, newPriority);

        return this;
    }

    public ElasticQueryParserConfiguration AddAggregationVisitorBefore<T>(IChainableQueryVisitor visitor)
    {
        AggregationVisitor.AddVisitorBefore<T>(visitor);

        return this;
    }

    public ElasticQueryParserConfiguration AddAggregationVisitorAfter<T>(IChainableQueryVisitor visitor)
    {
        AggregationVisitor.AddVisitorAfter<T>(visitor);

        return this;
    }

    public ElasticQueryParserConfiguration UseMappings<T>(Action<TypeMappingDescriptor<T>> mappingBuilder, ElasticsearchClient client, string index) where T : class
    {
        MappingResolver = ElasticMappingResolver.Create<T>(mappingBuilder, client, index, logger: _logger);

        return this;
    }

    public ElasticQueryParserConfiguration UseMappings<T>(Action<TypeMappingDescriptor<T>> mappingBuilder, Inferrer inferrer, Func<TypeMapping?> getMapping) where T : class
    {
        MappingResolver = ElasticMappingResolver.Create<T>(mappingBuilder, inferrer, getMapping, logger: _logger);

        return this;
    }

    /// <summary>Uses code mappings and an asynchronous server loader for field resolution.</summary>
    /// <remarks>The application owns <see cref="MappingResolver"/> and should dispose it when no longer used. The loader must enforce a finite timeout.</remarks>
    public ElasticQueryParserConfiguration UseMappingsWithAsyncLoader<T>(Action<TypeMappingDescriptor<T>> mappingBuilder, Inferrer inferrer,
        Func<CancellationToken, Task<TypeMapping?>> getMappingAsync) where T : class
    {
        MappingResolver = ElasticMappingResolver.CreateWithAsyncLoader(mappingBuilder, inferrer, getMappingAsync, logger: _logger);

        return this;
    }

    public ElasticQueryParserConfiguration UseMappings<T>(ElasticsearchClient client)
    {
        MappingResolver = ElasticMappingResolver.Create<T>(client, logger: _logger);

        return this;
    }

    public ElasticQueryParserConfiguration UseMappings(ElasticsearchClient client, string index)
    {
        MappingResolver = ElasticMappingResolver.Create(client, index, logger: _logger);

        return this;
    }

    public ElasticQueryParserConfiguration UseMappings(Func<TypeMapping?> getMapping, Inferrer? inferrer = null)
    {
        MappingResolver = ElasticMappingResolver.Create(getMapping, inferrer, logger: _logger);

        return this;
    }

    /// <summary>Uses an asynchronous server loader for field resolution.</summary>
    /// <remarks>The application owns <see cref="MappingResolver"/>. Its lifetime token cancels shared loads; an individual lookup's token cancels only that wait.</remarks>
    public ElasticQueryParserConfiguration UseMappingsWithAsyncLoader(Func<CancellationToken, Task<TypeMapping?>> getMappingAsync, Inferrer? inferrer = null)
    {
        MappingResolver = ElasticMappingResolver.CreateWithAsyncLoader(getMappingAsync, inferrer, logger: _logger);

        return this;
    }

    public ElasticQueryParserConfiguration UseMappings(ElasticMappingResolver resolver)
    {
        MappingResolver = resolver;

        return this;
    }
}
