using System.Collections;
using System.Collections.Generic;
using System.Linq;
using Elastic.Clients.Elasticsearch.QueryDsl;

namespace Foundatio.Parsers.ElasticQueries.Visitors;

/// <summary>
/// A list that can be extended at the front without copying it or changing the original. Every clause of
/// <c>a OR b OR c</c> is one level deeper in the tree, so copying the list at every level would make long lists slow.
/// </summary>
internal sealed class ClauseList : ICollection<Query>
{
    private Link? _first;

    private ClauseList(Link? first, int count)
    {
        _first = first;
        Count = count;
    }

    public int Count { get; private set; }

    public bool IsReadOnly => false;

    public static ClauseList Prepend(Query clause, ICollection<Query> clauses)
    {
        var rest = clauses as ClauseList ?? Create(clauses);

        return new ClauseList(new Link(clause, rest._first), rest.Count + 1);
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
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    private static ClauseList Create(IEnumerable<Query> clauses)
    {
        var list = new ClauseList(null, 0);
        foreach (var clause in clauses.Reverse())
            list = new ClauseList(new Link(clause, list._first), list.Count + 1);

        return list;
    }

    // Links are never changed, because other lists can contain them.
    private void ReplaceWith(IEnumerable<Query> clauses)
    {
        var list = Create(clauses);
        _first = list._first;
        Count = list.Count;
    }

    private sealed class Link(Query clause, Link? next)
    {
        public Query Clause { get; } = clause;
        public Link? Next { get; } = next;
    }
}
