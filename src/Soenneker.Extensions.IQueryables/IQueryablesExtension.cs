using System.Diagnostics.CodeAnalysis;
using Soenneker.Dtos.Filters.ExactMatch;
using Soenneker.Dtos.Filters.Range;
using Soenneker.Dtos.Options.OrderBy;
using Soenneker.Dtos.RequestDataOptions;
using Soenneker.Enums.SortDirections;
using Soenneker.Extensions.String;
using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Contracts;
using System.Globalization;
using System.Linq;
using System.Linq.Expressions;
using System.Reflection;
using System.Threading;
using System.Text.Json.Serialization;

namespace Soenneker.Extensions.IQueryables;

// ReSharper disable once UnusedType.Global
// ReSharper disable once InconsistentNaming
/// <summary>
/// Builds deferred filtering, search, and ordering expressions from runtime field names.
/// </summary>
public static class IQueryablesExtension
{
    private static readonly SearchValues<char> _fieldCharacters =
        SearchValues.Create("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_.");

    private const int _propertyChainCacheCapacity = 1024;
    private static int _chainCount;
    private static int _orderingCount;
    private static readonly ConcurrentDictionary<(Type, string, MethodInfo), (MethodInfo Method, UnaryExpression Selector)> _orderings = new();
    private static readonly ConcurrentDictionary<(Type, string), (MemberExpression Member, BinaryExpression? HasValue)> _memberCache = new();

    /// <summary> Type → (segment → PropertyInfo), case-insensitive, includes CLR names and [JsonPropertyName]. </summary>
    private static readonly ConcurrentDictionary<Type, Dictionary<string, PropertyInfo>> _propertyMapCache = new();

    private static readonly MethodInfo _miOrderBy = ((Func<IQueryable<int>, Expression<Func<int, int>>, IOrderedQueryable<int>>)Queryable.OrderBy<int, int>).Method.GetGenericMethodDefinition();
    private static readonly MethodInfo _miOrderByDesc = ((Func<IQueryable<int>, Expression<Func<int, int>>, IOrderedQueryable<int>>)Queryable.OrderByDescending<int, int>).Method.GetGenericMethodDefinition();
    private static readonly MethodInfo _miThenBy = ((Func<IOrderedQueryable<int>, Expression<Func<int, int>>, IOrderedQueryable<int>>)Queryable.ThenBy<int, int>).Method.GetGenericMethodDefinition();
    private static readonly MethodInfo _miThenByDesc = ((Func<IOrderedQueryable<int>, Expression<Func<int, int>>, IOrderedQueryable<int>>)Queryable.ThenByDescending<int, int>).Method.GetGenericMethodDefinition();

    private static readonly MethodInfo _stringContains =
        typeof(string).GetMethod(nameof(string.Contains), new[] { typeof(string) })!;

    /// <summary>
    /// Adds an equality predicate for a property selected by name.
    /// </summary>
    /// <typeparam name="T">The sequence element or result type.</typeparam>
    /// <param name="source">The source sequence or query.</param>
    /// <param name="field">The property name used to build the expression.</param>
    /// <param name="value">The value the selected property must equal.</param>
    /// <returns>The query with the equality predicate applied.</returns>
    [Pure]
    [RequiresUnreferencedCode("Runtime field paths require properties on every path segment. Use typed predicates when trimming.")]
    public static IQueryable<T> WhereDynamicEquals<T>(this IQueryable<T> source, string field, object? value)
    {
        ParameterExpression param = QueryParameter<T>.Instance;
        Expression body = BuildEqualsBody<T>(field, value);
        return source.Where(Expression.Lambda<Func<T, bool>>(body, param));
    }

    /// <summary>
    /// Adds the lower and upper bounds represented by a dynamic range filter.
    /// </summary>
    /// <typeparam name="T">The sequence element or result type.</typeparam>
    /// <param name="source">The source sequence or query.</param>
    /// <param name="range">The range definition, including its optional bounds.</param>
    /// <returns>The query with applicable range bounds applied.</returns>
    [Pure]
    [RequiresUnreferencedCode("Runtime field paths require properties on every path segment. Use typed predicates when trimming.")]
    public static IQueryable<T> WhereDynamicRange<T>(this IQueryable<T> source, RangeFilter range)
    {
        ParameterExpression param = QueryParameter<T>.Instance;
        Expression? body = BuildRangeBody<T>(range);
        return body is null ? source : source.Where(Expression.Lambda<Func<T, bool>>(body, param));
    }

    /// <summary>
    /// Adds a text-search predicate across the requested property names.
    /// </summary>
    /// <typeparam name="T">The sequence element or result type.</typeparam>
    /// <param name="source">The source sequence or query.</param>
    /// <param name="search">The text to search for.</param>
    /// <param name="fields">The property names included in the search.</param>
    /// <returns>The query with the search predicate applied.</returns>
    [Pure]
    [RequiresUnreferencedCode("Runtime field paths require properties on every path segment. Use typed predicates when trimming.")]
    public static IQueryable<T> WhereDynamicSearch<T>(this IQueryable<T> source, string search, List<string> fields)
    {
        if (search.IsNullOrWhiteSpace() || fields.Count == 0)
            return source;

        ParameterExpression param = QueryParameter<T>.Instance;
        Expression? body = BuildSearchBody<T>(search, fields);
        return body is null ? source : source.Where(Expression.Lambda<Func<T, bool>>(body, param));
    }

    /// <summary>
    /// Orders a query by a property selected at runtime.
    /// </summary>
    /// <typeparam name="T">The sequence element or result type.</typeparam>
    /// <param name="source">The source sequence or query.</param>
    /// <param name="field">The property name used to build the expression.</param>
    /// <param name="descending">True for descending order; false for ascending order.</param>
    /// <returns>The ordered query.</returns>
    [Pure]
    [RequiresUnreferencedCode("Runtime field paths require properties on every path segment. Use typed predicates when trimming.")]
    [RequiresDynamicCode("Runtime sorting closes generic methods. Use typed QueryField registrations for Native AOT.")]
    public static IOrderedQueryable<T> OrderByDynamic<T>(this IQueryable<T> source, string field, bool descending)
        => ApplyOrdering(source, field, descending ? _miOrderByDesc : _miOrderBy);

    /// <summary>
    /// Adds a secondary ordering by a property selected at runtime.
    /// </summary>
    /// <typeparam name="T">The sequence element or result type.</typeparam>
    /// <param name="source">The source sequence or query.</param>
    /// <param name="field">The property name used to build the expression.</param>
    /// <param name="descending">True for descending order; false for ascending order.</param>
    /// <returns>The query with secondary ordering applied.</returns>
    [Pure]
    [RequiresUnreferencedCode("Runtime field paths require properties on every path segment. Use typed predicates when trimming.")]
    [RequiresDynamicCode("Runtime sorting closes generic methods. Use typed QueryField registrations for Native AOT.")]
    public static IOrderedQueryable<T> ThenByDynamic<T>(this IOrderedQueryable<T> source, string field, bool descending)
        => ApplyOrdering(source, field, descending ? _miThenByDesc : _miThenBy);

    [RequiresUnreferencedCode("Runtime field paths require properties on every path segment.")]
    [RequiresDynamicCode("Runtime sorting closes generic methods.")]
    private static IOrderedQueryable<T> ApplyOrdering<T>(IQueryable<T> source, string field, MethodInfo definition)
    {
        // Cache only the immutable selector and closed method. The source and provider are per request.
        var key = (typeof(T), field, definition);
        if (!_orderings.TryGetValue(key, out var ordering))
        {
            ParameterExpression param = QueryParameter<T>.Instance;
            MemberExpression member = GetMember<T>(field).Member;
            ordering = (definition.MakeGenericMethod(typeof(T), member.Type), Expression.Quote(Expression.Lambda(member, param)));
            if (Volatile.Read(ref _orderingCount) < _propertyChainCacheCapacity && _orderings.TryAdd(key, ordering))
                Interlocked.Increment(ref _orderingCount);
        }

        MethodCallExpression call = Expression.Call(ordering.Method, source.Expression, ordering.Selector);
        return (IOrderedQueryable<T>)source.Provider.CreateQuery(call);
    }

    /// <summary>Applies exact filters, range filters, search, and ordering in one operation.</summary>
    /// <returns>The composed query. Pagination-related request options are not applied.</returns>
    [Pure]
    [RequiresUnreferencedCode("Runtime field paths require properties on every path segment. Use typed predicates when trimming.")]
    [RequiresDynamicCode("Runtime sorting closes generic methods. Use typed QueryField registrations for Native AOT.")]
    public static IQueryable<T> AddRequestDataOptions<T>(this IQueryable<T> query, RequestDataOptions opts)
    {
        // BIG WIN: build a single predicate and apply one Where() instead of N Where() calls.
        Expression? combined = null;
        ParameterExpression param = QueryParameter<T>.Instance;

        if (opts.Filters is { Count: > 0 })
        {
            foreach (ExactMatchFilter f in opts.Filters)
            {
                if (f.Field.IsNullOrWhiteSpace())
                    continue;

                Expression eq = BuildEqualsBody<T>(f.Field, f.Value);
                combined = combined is null ? eq : Expression.AndAlso(combined, eq);
            }
        }

        if (opts.RangeFilters is { Count: > 0 })
        {
            foreach (RangeFilter r in opts.RangeFilters)
            {
                if (r.Field.IsNullOrWhiteSpace())
                    continue;

                Expression? range = BuildRangeBody<T>(r);
                if (range is null)
                    continue;

                combined = combined is null ? range : Expression.AndAlso(combined, range);
            }
        }

        if (opts.Search.HasContent() && opts.SearchFields is { Count: > 0 })
        {
            Expression? search = BuildSearchBody<T>(opts.Search, opts.SearchFields);
            if (search is not null)
                combined = combined is null ? search : Expression.AndAlso(combined, search);
        }

        if (combined is not null)
            query = query.Where(Expression.Lambda<Func<T, bool>>(combined, param));

        if (opts.OrderBy is { Count: > 0 })
        {
            bool first = true;

            foreach (OrderByOption o in opts.OrderBy)
            {
                bool desc = o.Direction == SortDirection.Desc;
                query = first
                    ? query.OrderByDynamic(o.Field, desc)
                    : ((IOrderedQueryable<T>)query).ThenByDynamic(o.Field, desc);

                first = false;
            }
        }

        return query;
    }

    [RequiresUnreferencedCode("Runtime field paths require properties on every path segment. Use typed predicates when trimming.")]
    private static Expression BuildEqualsBody<T>(string field, object? value)
    {
        MemberExpression member = GetMember<T>(field).Member;

        Expression rhs;
        if (value is null)
        {
            if (member.Type.IsValueType && Nullable.GetUnderlyingType(member.Type) is null)
                return Expression.Constant(false);

            // Ensure constant carries the member type for provider translation
            rhs = Expression.Constant(null, member.Type);
        }
        else
        {
            Type constType = GetNonNullableType(member.Type);
            object? coerced = ChangeTypeIfNeeded(value, constType);

            rhs = Expression.Constant(coerced, constType);
            if (constType != member.Type)
                rhs = Expression.Convert(rhs, member.Type);
        }

        return Expression.Equal(member, rhs);
    }

    [RequiresUnreferencedCode("Runtime field paths require properties on every path segment. Use typed predicates when trimming.")]
    private static Expression? BuildRangeBody<T>(RangeFilter range)
    {
        MemberExpression member = GetMember<T>(range.Field).Member;
        Type targetNonNull = GetNonNullableType(member.Type);
        Expression? body = null;

        Add(range.GreaterThan, Expression.GreaterThan);
        Add(range.GreaterThanOrEqual, Expression.GreaterThanOrEqual);
        Add(range.LessThan, Expression.LessThan);
        Add(range.LessThanOrEqual, Expression.LessThanOrEqual);

        return body;

        void Add(object? v, Func<Expression, Expression, BinaryExpression> op)
        {
            if (v is null) return;

            object? coerced = ChangeTypeIfNeeded(v, targetNonNull);

            ConstantExpression constant = Expression.Constant(coerced, targetNonNull);
            Expression rhs = targetNonNull == member.Type ? constant : Expression.Convert(constant, member.Type);

            Expression next = op(member, rhs);
            body = body is null ? next : Expression.AndAlso(body, next);
        }
    }

    [RequiresUnreferencedCode("Runtime field paths require properties on every path segment. Use typed predicates when trimming.")]
    private static Expression? BuildSearchBody<T>(string search, List<string> fields)
    {
        // Reuse constant (avoid allocating ConstantExpression per field)
        ConstantExpression searchConst = Expression.Constant(search);

        Expression? body = null;

        for (int i = 0; i < fields.Count; i++)
        {
            string field = fields[i];
            if (field.IsNullOrWhiteSpace())
                continue;

            (MemberExpression member, BinaryExpression? hasValue) = GetMember<T>(field);
            if (hasValue is null)
                continue;

            MethodCallExpression contains = Expression.Call(member, _stringContains, searchConst);
            BinaryExpression candidate = Expression.AndAlso(hasValue, contains);
            body = body is null ? candidate : Expression.OrElse(body, candidate);
        }

        return body;
    }

    /// <summary> Resolve property chain for path like "A.B.C". Uses per-type property map cache. </summary>
    [RequiresUnreferencedCode("Runtime field paths require properties on every path segment. Use typed predicates when trimming.")]
    private static (MemberExpression Member, BinaryExpression? HasValue) GetMember<T>(string path)
    {
        var key = (typeof(T), path);
        if (_memberCache.TryGetValue(key, out var cached))
            return cached;

        ValidateFieldPath(path);
        Expression current = QueryParameter<T>.Instance;
        foreach (Range range in path.AsSpan().Split('.'))
        {
            ReadOnlySpan<char> segment = path.AsSpan(range);
            PropertyInfo property = FindSegmentProperty(current.Type, segment)
                ?? throw new ArgumentException($"Field \"{segment}\" does not exist on type {current.Type.Name}");
            current = Expression.Property(current, property);
        }

        var member = (MemberExpression)current;
        BinaryExpression? hasValue = member.Type == typeof(string)
            ? Expression.NotEqual(member, Expression.Constant(null, typeof(string)))
            : null;

        // Only cache immutable expressions. Values and search text belong to the current query.
        if (Volatile.Read(ref _chainCount) < _propertyChainCacheCapacity && _memberCache.TryAdd(key, (member, hasValue)))
            Interlocked.Increment(ref _chainCount);

        return (member, hasValue);
    }

    [RequiresUnreferencedCode("Runtime field paths require properties on every path segment. Use typed predicates when trimming.")]
    private static PropertyInfo? FindSegmentProperty(Type type, ReadOnlySpan<char> seg)
    {
        Dictionary<string, PropertyInfo> map = _propertyMapCache.GetOrAdd(type, static t =>
        {
            // Build once per type. Include both CLR names and [JsonPropertyName].
            PropertyInfo[] properties = t.GetProperties(BindingFlags.Instance | BindingFlags.Public);
            var dict = new Dictionary<string, PropertyInfo>(properties.Length, StringComparer.OrdinalIgnoreCase);

            foreach (PropertyInfo p in properties)
            {
                dict[p.Name] = p;

                string? json = p.GetCustomAttribute<JsonPropertyNameAttribute>()?.Name;
                if (json.HasContent())
                    dict[json!] = p;
            }

            return dict;
        });

        map.GetAlternateLookup<ReadOnlySpan<char>>().TryGetValue(seg, out PropertyInfo? pi);
        return pi;
    }

    /// <summary> Fast validation for [A-Za-z0-9_.]+ (no regex). Throws on invalid. </summary>
    private static void ValidateFieldPath(string fieldPath)
    {
        if (string.IsNullOrEmpty(fieldPath) || fieldPath.AsSpan().ContainsAnyExcept(_fieldCharacters))
            throw new ArgumentException($"Invalid field name: \"{fieldPath}\"");
    }

    private static Type GetNonNullableType(Type t) => Nullable.GetUnderlyingType(t) ?? t;

    /// <summary>
    /// Coerces a value to a target type when it differs (e.g., string -> int/DateTime), but
    /// avoids work if already assignable. Keeps nulls as-is.
    /// </summary>
    private static object? ChangeTypeIfNeeded(object? value, Type target)
    {
        if (value is null)
            return null;

        Type src = value.GetType();
        if (target.IsAssignableFrom(src))
            return value;

        if (target.IsEnum)
            return value is string s ? Enum.Parse(target, s, ignoreCase: true) : Enum.ToObject(target, value);

        if (target == typeof(Guid))
        {
            if (value is Guid g) return g;
            if (value is string sg) return Guid.Parse(sg);
            if (value is byte[] bytes) return new Guid(bytes);
        }

        if (target == typeof(DateTimeOffset))
        {
            if (value is DateTimeOffset dto) return dto;
            if (value is string sdt) return DateTimeOffset.Parse(sdt, CultureInfo.InvariantCulture);
        }

        if (target == typeof(DateTime))
        {
            if (value is DateTime dt) return dt;
            if (value is string sdt2) return DateTime.Parse(sdt2, CultureInfo.InvariantCulture);
        }

        // Fast path for common primitives when coming from string
        if (value is string str)
        {
            switch (Type.GetTypeCode(target))
            {
                case TypeCode.Boolean: return bool.Parse(str);
                case TypeCode.Int16: return short.Parse(str, NumberStyles.Integer, CultureInfo.InvariantCulture);
                case TypeCode.Int32: return int.Parse(str, NumberStyles.Integer, CultureInfo.InvariantCulture);
                case TypeCode.Int64: return long.Parse(str, NumberStyles.Integer, CultureInfo.InvariantCulture);
                case TypeCode.UInt16: return ushort.Parse(str, NumberStyles.Integer, CultureInfo.InvariantCulture);
                case TypeCode.UInt32: return uint.Parse(str, NumberStyles.Integer, CultureInfo.InvariantCulture);
                case TypeCode.UInt64: return ulong.Parse(str, NumberStyles.Integer, CultureInfo.InvariantCulture);
                case TypeCode.Single: return float.Parse(str, NumberStyles.Float | NumberStyles.AllowThousands, CultureInfo.InvariantCulture);
                case TypeCode.Double: return double.Parse(str, NumberStyles.Float | NumberStyles.AllowThousands, CultureInfo.InvariantCulture);
                case TypeCode.Decimal: return decimal.Parse(str, NumberStyles.Number, CultureInfo.InvariantCulture);
                case TypeCode.Byte: return byte.Parse(str, NumberStyles.Integer, CultureInfo.InvariantCulture);
                case TypeCode.SByte: return sbyte.Parse(str, NumberStyles.Integer, CultureInfo.InvariantCulture);
                case TypeCode.Char: return str.Length > 0 ? str[0] : throw new FormatException("Empty string cannot be converted to char.");
            }
        }

        return Convert.ChangeType(value, target, CultureInfo.InvariantCulture);
    }
}
