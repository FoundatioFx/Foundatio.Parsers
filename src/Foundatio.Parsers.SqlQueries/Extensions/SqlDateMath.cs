using System;
using System.Globalization;
using System.Linq;
using System.Linq.Dynamic.Core;
using System.Text;
using System.Text.RegularExpressions;

namespace Foundatio.Parsers.SqlQueries.Extensions;

/// <summary>
/// Converts dates relative to <c>now</c> to Dynamic LINQ. Operations apply from left to right, as in Elasticsearch.
/// </summary>
internal static partial class SqlDateMath
{
    public static bool IsRelative(string term) => term.StartsWith("now", StringComparison.OrdinalIgnoreCase);

    public static bool HasRounding(string term) => IsRelative(term) && term.Contains('/');

    /// <param name="term">The date math, such as <c>now-1d/d</c>.</param>
    /// <param name="now">The Dynamic LINQ expression for the current date.</param>
    /// <param name="isDateOnly">Whether <paramref name="now"/> is a <see cref="DateOnly"/>.</param>
    /// <param name="isUpperLimit">Whether rounding goes to the end of the period, or null where a rounded date is not supported.</param>
    public static string ToDynamicLinq(string term, string now, bool isDateOnly, bool? isUpperLimit)
    {
        var match = ExpressionRegex().Match(term);
        string[] operations = match.Groups["operation"].Captures.Select(c => c.Value).ToArray();
        if (!match.Success || (isDateOnly && operations.Any(o => o[^1] is 'h' or 'H' or 'm' or 's')))
            throw new NotSupportedException("Invalid date operation.");

        if (HasRounding(term))
            return Evaluate(operations, now, isDateOnly, isUpperLimit ?? throw new NotSupportedException("Date rounding is only supported for a date field."));

        var builder = new StringBuilder(now);
        foreach (string operation in operations)
        {
            string method = operation[^1] switch
            {
                'y' => "AddYears",
                'M' => "AddMonths",
                'w' or 'd' => "AddDays",
                'h' or 'H' => "AddHours",
                'm' => "AddMinutes",
                _ => "AddSeconds"
            };

            builder.Append(CultureInfo.InvariantCulture, $".{method}({GetAmount(operation)})");
        }

        return builder.ToString();
    }

    private static string Evaluate(string[] operations, string now, bool isDateOnly, bool isUpperLimit)
    {
        object current = DynamicExpressionParser.ParseLambda(isDateOnly ? typeof(DateOnly) : typeof(DateTime), now).Compile().DynamicInvoke()!;
        var date = current is DateOnly day ? day.ToDateTime(TimeOnly.MinValue) : (DateTime)current;
        foreach (string operation in operations)
            date = operation[0] is '/' ? Round(date, operation[^1], isUpperLimit) : Add(date, GetAmount(operation), operation[^1]);

        return isDateOnly
            ? String.Create(CultureInfo.InvariantCulture, $"DateOnly({date.Year}, {date.Month}, {date.Day})")
            : String.Create(CultureInfo.InvariantCulture, $"DateTime({date.Ticks}, DateTimeKind.{date.Kind})");
    }

    private static int GetAmount(string operation)
    {
        int amount = operation.Length is 2 ? 1 : Int32.Parse(operation.AsSpan(1, operation.Length - 2), NumberStyles.None, CultureInfo.InvariantCulture);
        if (operation[^1] is 'w')
            amount = checked(amount * 7);

        return operation[0] is '-' ? -amount : amount;
    }

    private static DateTime Add(DateTime date, int amount, char unit)
    {
        return unit switch
        {
            'y' => date.AddYears(amount),
            'M' => date.AddMonths(amount),
            'w' or 'd' => date.AddDays(amount),
            'h' or 'H' => date.AddHours(amount),
            'm' => date.AddMinutes(amount),
            _ => date.AddSeconds(amount)
        };
    }

    private static DateTime Round(DateTime date, char unit, bool isUpperLimit)
    {
        var start = unit switch
        {
            'y' => date.Date.AddDays(1 - date.DayOfYear),
            'M' => date.Date.AddDays(1 - date.Day),
            'w' => date.Date.AddDays(-(((int)date.DayOfWeek + 6) % 7)),
            'd' => date.Date,
            'h' or 'H' => date.AddTicks(-(date.Ticks % TimeSpan.TicksPerHour)),
            'm' => date.AddTicks(-(date.Ticks % TimeSpan.TicksPerMinute)),
            _ => date.AddTicks(-(date.Ticks % TimeSpan.TicksPerSecond))
        };

        return isUpperLimit ? Add(start, unit is 'w' ? 7 : 1, unit).AddTicks(-1) : start;
    }

    [GeneratedRegex("^(?i:now)(?<operation>[+-][0-9]{0,9}[yMwdhHms]|/[yMwdhHms])*$", RegexOptions.CultureInvariant | RegexOptions.ExplicitCapture)]
    private static partial Regex ExpressionRegex();
}
