using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.Metadata.Ecma335;
using System.Reflection.PortableExecutable;
using Xunit;

namespace Foundatio.Parsers.LuceneQueries.Tests.Reference;

/// <summary>
/// Finds every string an assembly's code holds: string literals and <see cref="InlineDataAttribute"/> values. For a
/// test assembly that includes every query its tests name, without the tests having to list them anywhere else.
/// </summary>
public static class AssemblyStrings
{
    private const BindingFlags AllMethods = BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;

    public static IReadOnlyCollection<string> Find(Assembly assembly)
    {
        var strings = new SortedSet<string>(StringComparer.Ordinal);

        using var stream = File.OpenRead(assembly.Location);
        using var portableExecutable = new PEReader(stream);
        var metadata = portableExecutable.GetMetadataReader();
        for (var handle = metadata.GetNextHandle(default(UserStringHandle)); !handle.IsNil; handle = metadata.GetNextHandle(handle))
            strings.Add(metadata.GetUserString(handle));

        var inlineData = assembly.GetTypes()
            .SelectMany(type => type.GetMethods(AllMethods))
            .SelectMany(method => method.CustomAttributes)
            .Where(attribute => attribute.AttributeType == typeof(InlineDataAttribute));

        foreach (var attribute in inlineData)
        {
            if (attribute.ConstructorArguments is not [{ Value: IEnumerable<CustomAttributeTypedArgument> values }])
                continue;

            strings.UnionWith(values.Select(value => value.Value).OfType<string>());
        }

        return strings;
    }
}
