using System.Collections;
using System.Linq.Expressions;
using System.Text.Json.Nodes;
using SyncFlow.Core.Models;
using SyncFlow.Core.ReadModel;

namespace SyncFlow.Core.SchemaManagement.Classes;

public sealed class DynamicEntityRow
{
    public Guid Id { get; init; }
    public string TypeName { get; init; } = string.Empty;
    public int SchemaVersion { get; init; }
    public DateTime UpdatedAt { get; init; }
    public JsonObject Data { get; init; } = new();

    public T? Get<T>(string field) => Data[field] is JsonValue v && v.TryGetValue<T>(out var x) ? x : default;
}

public sealed class DynamicQueryProvider : IQueryProvider
{
    private readonly Func<IQueryable<DynamicEntityRow>> _sourceFactory;

    public DynamicQueryProvider(Func<IQueryable<DynamicEntityRow>> sourceFactory)
        => _sourceFactory = sourceFactory;

    public IQueryable CreateQuery(Expression expression)
        => new DynamicQueryable<DynamicEntityRow>(this, expression);

    public IQueryable<TElement> CreateQuery<TElement>(Expression expression)
        => new DynamicQueryable<TElement>(this, expression);

    public object? Execute(Expression expression)
        => Execute<object?>(expression);

    public TResult Execute<TResult>(Expression expression)
    {
        var source = _sourceFactory();
        var rewritten = new ReplaceRootVisitor(source).Visit(expression)!;
        return source.Provider.Execute<TResult>(rewritten);
    }

    private sealed class ReplaceRootVisitor : ExpressionVisitor
    {
        private readonly IQueryable _source;

        public ReplaceRootVisitor(IQueryable source) => _source = source;

        protected override Expression VisitConstant(ConstantExpression node)
        {
            if (typeof(IDynamicQueryableMarker).IsAssignableFrom(node.Type))
                return Expression.Constant(_source);

            return base.VisitConstant(node);
        }
    }
}

internal interface IDynamicQueryableMarker { }

public sealed class DynamicQueryable<T> : IQueryable<T>, IDynamicQueryableMarker
{
    public DynamicQueryable(IQueryProvider provider, Expression? expression = null)
    {
        Provider = provider;
        Expression = expression ?? Expression.Constant(this);
    }

    public Type ElementType => typeof(T);
    public Expression Expression { get; }
    public IQueryProvider Provider { get; }

    public IEnumerator<T> GetEnumerator() => Provider.Execute<IEnumerable<T>>(Expression).GetEnumerator();
    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}

public sealed class DynamicLinqService
{
    private readonly Func<IQueryable<DynamicEntityRow>> _sourceFactory;

    public DynamicLinqService(Func<IQueryable<DynamicEntityRow>> sourceFactory)
    {
        _sourceFactory = sourceFactory;
    }

    public DynamicLinqService(ProjectionCache<DynamicEntityRow> projectionCache)
    {
        _sourceFactory = () => projectionCache.AsQueryable();
    }

    [Obsolete("Use the ProjectionCache<DynamicEntityRow>-based constructor or pass IQueryable<DynamicEntityRow>.")]
    public DynamicLinqService(Func<string, IEnumerable<SyncEntity>> reader)
    {
        _sourceFactory = () => throw new InvalidOperationException(
            "This overload is legacy. Use the ProjectionCache-based constructor.");
    }

    public IQueryable<DynamicEntityRow> Query(string typeName)
    {
        var source = _sourceFactory();

        return new DynamicQueryable<DynamicEntityRow>(
            new DynamicQueryProvider(() => source.Where(x => x.TypeName == typeName)));
    }
}