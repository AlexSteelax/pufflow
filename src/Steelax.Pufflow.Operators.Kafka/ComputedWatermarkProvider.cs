using System.Runtime.CompilerServices;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Kafka;

internal struct ComputedWatermarkProvider(WatermarkProvider? provider)
{
    private readonly WatermarkProvider _provider = provider ?? WatermarkProvider.System;
    private Watermark _last;

    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Watermark GetWatermark(bool canAdvance = false)
    {
        var watermark = _provider.GetWatermark();
        
        if (watermark > _last)
            return _last = watermark;

        if (canAdvance)
            return _last = watermark.Add(1);

        return watermark;
    }
    
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Watermark GetWatermark(out bool advanced)
    {
        var watermark = _provider.GetWatermark();

        if (watermark > _last)
        {
            advanced = true;
            return _last = watermark;
        }

        advanced = false;
        return watermark;
    }

    [PublicAPI]
    // ReSharper disable once ConvertToAutoPropertyWithPrivateSetter
    public Watermark Last
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _last;
    }
}