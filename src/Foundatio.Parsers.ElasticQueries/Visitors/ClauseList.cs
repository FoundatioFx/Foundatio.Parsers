using System.Collections;
using System.Collections.Generic;
using System.Linq;
using Elastic.Clients.Elasticsearch.QueryDsl;

namespace Foundatio.Parsers.ElasticQueries.Visitors;

/// <summary>
/// A list that can be extended at both ends without copying it or changing the original. Every clause of
/// <c>a OR b OR c</c> is one level deeper in the tree, so copying the list at every level would make long lists slow.
/// </summary>
internal sealed class ClauseList : ICollection<Query>
{
    // The clauses are the ones from _first in order, followed by the ones from _last in reverse order.
    private Link? _first;
    private Link? _last;

    private ClauseList(Link? first, Link? last, int count)
    {
        _first = first;
        _last = last;
        Count = count;
    }

    public int Count { get; private set; }

    public bool IsReadOnly => false;

    /// <summary>Joins two lists by adding the shorter one to the longer one.</summary>
    public static ClauseList Concat(ICollection<Query> left, ICollection<Query> right)
    {
        int count = left.Count + right.Count;
        if (left.Count > right.Count)
        {
            var start = left as ClauseList ?? Create(left);
            return new ClauseList(start._first, AddLinks(start._last, right), count);
        }

        var end = right as ClauseList ?? Create(right);
        return new ClauseList(AddLinks(end._first, left.Reverse()), end._last, count);
    }

    public void Add(Query item) => ReplaceWith([.. this, item]);

    public bool Remove(Query item)
    {
        var clauses = this.ToList();
        bool isRemoved = clauses.Remove(item);
        ReplaceWith(clauses);

        return isRemoved;
    }

    public void Clear() => ReplaceWith([]);

    public bool Contains(Query item) => Enumerable.Contains(this, item, EqualityComparer<Query>.Default);

    public void CopyTo(Query[] array, int arrayIndex)
    {
        foreach (var clause in this)
            array[arrayIndex++] = clause;
    }

    public IEnumerator<Query> GetEnumerator()
    {
        for (var link = _first; link is not null; link = link.Next)
            yield return link.Clause;

        if (_last is null)
            yield break;

        var addedLast = new Stack<Query>();
        for (var link = _last; link is not null; link = link.Next)
            addedLast.Push(link.Clause);

        foreach (var clause in addedLast)
            yield return clause;
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    private static ClauseList Create(ICollection<Query> clauses) => new(AddLinks(null, clauses.Reverse()), null, clauses.Count);

    private static Link? AddLinks(Link? link, IEnumerable<Query> clauses)
    {
        foreach (var clause in clauses)
            link = new Link(clause, link);

        return link;
    }

    // Links are never changed, because other lists can contain them.
    private void ReplaceWith(ICollection<Query> clauses)
    {
        var list = Create(clauses);
        _first = list._first;
        _last = null;
        Count = list.Count;
    }

    private sealed class Link(Query clause, Link? next)
    {
        public Query Clause { get; } = clause;
        public Link? Next { get; } = next;
    }
}
