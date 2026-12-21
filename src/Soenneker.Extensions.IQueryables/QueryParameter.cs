using System.Linq.Expressions;

namespace Soenneker.Extensions.IQueryables;

internal static class QueryParameter<T>
{
    internal static readonly ParameterExpression Instance = Expression.Parameter(typeof(T), "x");
}
