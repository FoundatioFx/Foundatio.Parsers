using System;
using System.Collections.Generic;
using System.Text;
using Foundatio.Parsers.LuceneQueries.Extensions;

namespace Foundatio.Parsers.LuceneQueries.Nodes;

public class GroupNode : QueryNodeBase, IFieldQueryWithProximityAndBoostNode
{
    private IQueryNode? _left;
    public IQueryNode? Left
    {
        get => _left;
        set
        {
            _left = value;
            if (_left != null)
                _left.Parent = this;
        }
    }

    private IQueryNode? _right;
    public IQueryNode? Right
    {
        get => _right;
        set
        {
            _right = value;
            if (_right != null)
                _right.Parent = this;
        }
    }

    public GroupOperator Operator { get; set; } = GroupOperator.Default;
    public bool HasParens { get; set; }
    public string? Field { get; set; }
    public string? UnescapedField => Field?.Unescape();
    public bool? IsNegated { get; set; }
    public string? Prefix { get; set; }
    public string? Boost { get; set; }
    public string? UnescapedBoost => Boost?.Unescape();
    public string? Proximity { get; set; }
    public string? UnescapedProximity => Proximity?.Unescape();

    public GroupNode CopyTo(GroupNode target)
    {
        // A clause list nests one group per clause, so groups are copied in a loop to avoid a stack overflow.
        var pending = new Stack<(GroupNode Source, GroupNode Target)>();
        pending.Push((this, target));
        while (pending.TryPop(out var item))
        {
            if (item.Source.Left is not null)
                item.Target.Left = CopyChild(item.Source.Left);

            if (item.Source.Right is not null)
                item.Target.Right = CopyChild(item.Source.Right);

            item.Source.CopyPropertiesTo(item.Target);
        }

        return target;

        IQueryNode CopyChild(IQueryNode child)
        {
            // Derived groups can override Clone.
            if (child.GetType() != typeof(GroupNode))
                return child.Clone();

            var copy = new GroupNode();
            pending.Push(((GroupNode)child, copy));

            return copy;
        }
    }

    private void CopyPropertiesTo(GroupNode target)
    {
        target.Operator = Operator;
        target.HasParens = HasParens;

        if (Field != null)
            target.Field = Field;

        if (IsNegated.HasValue)
            target.IsNegated = IsNegated;

        if (Boost != null)
            target.Boost = Boost;

        if (Proximity != null)
            target.Proximity = Proximity;

        if (Prefix != null)
            target.Prefix = Prefix;

        foreach (var kvp in Data)
            target.Data.Add(kvp.Key, kvp.Value);
    }

    public override string ToString()
    {
        return ToString(GroupOperator.Default);
    }

    public string ToString(GroupOperator defaultOperator)
    {
        var builder = new StringBuilder();
        var pending = new Stack<(IQueryNode? Node, string? Text)>();
        pending.Push((this, null));
        while (pending.TryPop(out var item))
        {
            if (item.Node is GroupNode group)
                group.AppendTo(builder, pending, defaultOperator);
            else
                builder.Append(item.Text ?? item.Node?.ToString());
        }

        return builder.ToString();
    }

    private void AppendTo(StringBuilder builder, Stack<(IQueryNode? Node, string? Text)> pending, GroupOperator defaultOperator)
    {
        if (Left is null && Right is null)
            return;

        if (IsNegated is true)
            builder.Append("NOT ");

        builder.Append(Prefix);

        if (!String.IsNullOrEmpty(Field))
            builder.Append(Field).Append(':');

        if (HasParens)
            builder.Append('(');

        // The last item pushed is written first, so the rest of the group is pushed in reverse.
        if (Boost is not null)
            pending.Push((null, "^" + Boost));

        if (Proximity is not null)
            pending.Push((null, "~" + Proximity));

        if (HasParens)
            pending.Push((null, ")"));

        if (Right is not null)
            pending.Push((Right, null));

        if (Left is null)
            return;

        if (Right is not null)
        {
            var op = Operator is GroupOperator.Default ? defaultOperator : Operator;
            pending.Push((null, op switch { GroupOperator.And => " AND ", GroupOperator.Or => " OR ", _ => " " }));
        }

        pending.Push((Left, null));
    }

    public override IQueryNode Clone()
    {
        var clone = new GroupNode();
        CopyTo(clone);

        return clone;
    }

    public override IEnumerable<IQueryNode> Children
    {
        get
        {
            var children = new List<IQueryNode>();
            if (Left != null)
                children.Add(Left);
            if (Right != null)
                children.Add(Right);

            return children;
        }
    }
}

public enum GroupOperator
{
    Default,
    And,
    Or
}
