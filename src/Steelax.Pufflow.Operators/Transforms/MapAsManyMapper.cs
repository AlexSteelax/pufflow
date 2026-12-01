using System.Runtime.CompilerServices;

namespace Steelax.Pufflow.Operators.Transforms;

/// <summary>
///     Adapts a 1:1 <see cref="IMapper{TIn, TOut}"/> into an <see cref="IManyMapper{TIn, TOut}"/> so the
///     <c>Map</c> operator can route through the single 1:N machinery of <see cref="BypassManyMapper{TIn, TOut, TMapper}"/>:
///     each input value is projected once and yielded as a single-element expansion. The projected value is
///     computed eagerly at <see cref="Reset"/> (the mapper needs the input item, which is not retained).
/// </summary>
/// <typeparam name="TIn">The input element type.</typeparam>
/// <typeparam name="TOut">The output element type.</typeparam>
/// <typeparam name="TMapper">The 1:1 mapper (a struct implementing <see cref="IMapper{TIn, TOut}"/>).</typeparam>
internal struct MapAsManyMapper<TIn, TOut, TMapper> : IManyMapper<TIn, TOut>
    where TMapper : struct, IMapper<TIn, TOut>
{
    private TMapper _mapper;

    private bool _loaded;
    private TIn _input;

    /// <summary>Binds the 1:1 mapper.</summary>
    /// <param name="mapper">The mapper wrapped as a single-element expansion.</param>
    public MapAsManyMapper(TMapper mapper)
    {
        _mapper = mapper;

        _loaded = false;
        _input = default!;
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Reset(TIn item)
    {
        _input = item;
        _loaded = true;
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryRead(out TOut item)
    {
        if (_loaded)
        {
            item = _mapper.Map(_input);
            _loaded = false;
            return true;
        }
        
        item = default!;
        return false;
    }

    /// <inheritdoc/>
    public bool IsCompleted
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => !_loaded;
    }
}
