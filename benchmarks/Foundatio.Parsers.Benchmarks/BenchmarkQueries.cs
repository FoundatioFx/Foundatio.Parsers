namespace Foundatio.Parsers.Benchmarks;

internal static class BenchmarkQueries
{
    public const string Typical = "type:error (status:open OR status:regressed) date:[now-7d TO now] -tag:ignored";

    /// <summary><c>id:(1 OR 2 OR 3)</c></summary>
    public static string FieldGroup(int valueCount)
    {
        return $"id:({String.Join(" OR ", Enumerable.Range(1, valueCount))})";
    }

    /// <summary><c>id:((1) OR (2) OR (3))</c></summary>
    public static string FieldGroupWithParenthesizedValues(int valueCount)
    {
        return $"id:({String.Join(" OR ", Enumerable.Range(1, valueCount).Select(value => $"({value})"))})";
    }

    /// <summary><c>id:1 OR id:2 OR id:3</c></summary>
    public static string OrList(int clauseCount)
    {
        return String.Join(" OR ", Enumerable.Range(1, clauseCount).Select(value => $"id:{value}"));
    }

    /// <summary><c>id:1 AND id:2 OR id:3 AND id:4</c></summary>
    public static string MixedAndOr(int clauseCount)
    {
        return String.Concat(Enumerable.Range(1, clauseCount).Select(value => value switch
        {
            1 => $"id:{value}",
            _ when value % 2 is 0 => $" AND id:{value}",
            _ => $" OR id:{value}"
        }));
    }

    /// <summary><c>+id:1 -id:2 +id:3 -id:4</c></summary>
    public static string RequiredAndExcluded(int clauseCount)
    {
        return String.Join(" ", Enumerable.Range(1, clauseCount).Select(value => value % 2 is 1 ? $"+id:{value}" : $"-id:{value}"));
    }

    /// <summary><c>id:1 OR NOT id:2 OR id:3 OR NOT id:4</c></summary>
    public static string OrNot(int clauseCount)
    {
        return String.Join(" OR ", Enumerable.Range(1, clauseCount).Select(value => value % 2 is 1 ? $"id:{value}" : $"NOT id:{value}"));
    }
}
