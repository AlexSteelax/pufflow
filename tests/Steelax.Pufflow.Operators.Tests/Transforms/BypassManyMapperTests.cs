using Steelax.Pufflow.Operators.Transforms;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

/// <summary>
///     Black-box tests for the <c>Expand()</c> operator (backed by the <c>BypassManyMapper</c> pipes): each
///     input value expands into zero or more values downstream (1:N). The base non-carrier coverage lives in
///     <see cref="Plain"/>; the carrier variants (watermark inheritance and bare-progress coalescing) are
///     parked — see the commented Pull/Push/Backpressure suites and the carrier helpers below.
/// </summary>
public static partial class BypassManyMapperTests
{
    private const int TimeoutMs = 2_000;

    /// <summary>Expands a value into two: the value itself and its tenfold.</summary>
    internal struct DoubleMapper : IManyMapper<int, int>
    {
        private int _value;
        private int _stage;
        private bool _active;

        public void Reset(int item)
        {
            _value = item;
            _stage = 0;
            _active = true;
        }

        public bool TryRead(out int item)
        {
            if (!_active)
            {
                item = default;
                return false;
            }

            if (_stage == 0)
            {
                item = _value;
                _stage = 1;
                return true;
            }

            if (_stage == 1)
            {
                item = _value * 10;
                _stage = 2;
                return true;
            }

            _active = false;
            item = default;
            return false;
        }

        public bool IsCompleted => !_active;
    }

    /// <summary>Expands nothing — the input value produces no output elements.</summary>
    internal struct NothingMapper : IManyMapper<int, int>
    {
        public void Reset(int item)
        {
        }

        public bool TryRead(out int item)
        {
            item = default;
            return false;
        }

        public bool IsCompleted => true;
    }

    /// <summary>Expands a value into a hundred consecutive values (larger than the initial queue capacity).</summary>
    internal struct HundredMapper : IManyMapper<int, int>
    {
        private int _start;
        private int _count;
        private bool _active;

        public void Reset(int item)
        {
            _start = item * 100;
            _count = 0;
            _active = true;
        }

        public bool TryRead(out int item)
        {
            if (!_active)
            {
                item = default;
                return false;
            }

            if (_count < 100)
            {
                item = _start + _count;
                _count++;
                return true;
            }

            _active = false;
            item = default;
            return false;
        }

        public bool IsCompleted => !_active;
    }

    /// <summary>Emits three values, then throws on the fourth iteration step — exercises the fault path.</summary>
    internal struct ThrowingMapper : IManyMapper<int, int>
    {
        private int _count;

        public void Reset(int item) => _count = 0;

        public bool TryRead(out int item)
        {
            if (_count < 3)
            {
                item = _count;
                _count++;
                return true;
            }

            throw new InvalidOperationException("mapper boom");
        }

        public bool IsCompleted => _count >= 3;
    }

    /// <summary>
    ///     Reset-dependent fault mapper: inert until <see cref="Reset"/>, emits three values, then throws on the
    ///     fourth step — exercises the fault path with the input actually loaded.
    /// </summary>
    internal struct ResetThrowingMapper : IManyMapper<int, int>
    {
        private int _count;
        private bool _active;

        public void Reset(int item)
        {
            _count = 0;
            _active = true;
        }

        public bool TryRead(out int item)
        {
            if (!_active)
            {
                item = default;
                return false;
            }

            if (_count < 3)
            {
                item = _count;
                _count++;
                return true;
            }

            throw new InvalidOperationException("mapper boom");
        }

        public bool IsCompleted => !_active;
    }
}