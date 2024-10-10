using System;
using System.Runtime.CompilerServices;
using Akka.Streams.Implementation;
using Akka.Util;

namespace GlutenFree.ShotGlass.Stiff
{
    /// <summary>
    /// TBD
    /// </summary>
    internal static class FixedSizeBuffer 
    {
        /// <summary>
        /// INTERNAL API
        /// 
        /// Returns a fixed size buffer backed by an array. The buffer implementation DOES NOT check against overflow or
        /// underflow, it is the responsibility of the user to track or check the capacity of the buffer before enqueueing
        /// dequeueing or dropping.
        /// 
        /// Returns a specialized instance for power-of-two sized buffers.
        /// </summary>
        /// <typeparam name="T">TBD</typeparam>
        /// <param name="size">TBD</param>
        /// <exception cref="ArgumentException">
        /// This exception is thrown when the specified <paramref name="size"/> is less than 1.
        /// </exception>
        /// <returns>TBD</returns>
        public static FixedSizeBuffer<T> Create<T>(int size)
        {
            if (size < 1)
                throw new ArgumentException("buffer size must be positive");
            if (((size - 1) & size) == 0)
                return new PowerOfTwoFixedSizeBuffer<T>(size);
            return new ModuloFixedSizeBuffer<T>(size);
        }
    }

    /// <summary>
    /// TBD
    /// </summary>
    /// <typeparam name="T">TBD</typeparam>
    internal abstract class FixedSizeBuffer<T>
    {
        /// <summary>
        /// TBD
        /// </summary>
        protected long ReadIndex;
        /// <summary>
        /// TBD
        /// </summary>
        protected long WriteIndex;

        private readonly T[] _buffer;

        /// <summary>
        /// TBD
        /// </summary>
        /// <param name="capacity">TBD</param>
        protected FixedSizeBuffer(int capacity)
        {
            Capacity = capacity;
            _buffer = new T[capacity];
        }

        /// <summary>
        /// TBD
        /// </summary>
        public int Capacity { get; }
        /// <summary>
        /// TBD
        /// </summary>
        public int Used => (int)(WriteIndex - ReadIndex);
        /// <summary>
        /// TBD
        /// </summary>
        public bool IsFull => Used == Capacity;
        /// <summary>
        /// TBD
        /// </summary>
        public bool IsEmpty => Used == 0;
        /// <summary>
        /// TBD
        /// </summary>
        public bool NonEmpty => Used != 0;

        public long RemainingCapacity => Capacity - Used;

        // for the maintenance parameter see dropHead
        /// <summary>
        /// TBD
        /// </summary>
        /// <param name="index">TBD</param>
        /// <param name="maintenance">TBD</param>
        /// <returns>TBD</returns>
        protected abstract int ToOffset(long index, bool maintenance);

        /// <summary>
        /// TBD
        /// </summary>
        /// <param name="element">TBD</param>
        public void Enqueue(T element)
        {
            Put(WriteIndex, element, false);
            WriteIndex++;
        }

        /// <summary>
        /// TBD
        /// </summary>
        /// <param name="index">TBD</param>
        /// <param name="element">TBD</param>
        /// <param name="maintenance">TBD</param>
        [MethodImpl(MethodImplOptions.NoInlining)]
        public void Put(long index, T element, bool maintenance) => _buffer[ToOffset(index, maintenance)] = element;

        /// <summary>
        /// TBD
        /// </summary>
        /// <param name="index">TBD</param>
        /// <returns>TBD</returns>
        public T Get(long index) => _buffer[ToOffset(index, false)];

        /// <summary>
        /// TBD
        /// </summary>
        /// <returns>TBD</returns>
        public T Peek() => Get(ReadIndex);

        /// <summary>
        /// TBD
        /// </summary>
        /// <returns>TBD</returns>
        public T Dequeue()
        {
            var result = Get(ReadIndex);
            DropHead();
            return result;
        }

        /// <summary>
        /// TBD
        /// </summary>
        public void Clear()
        {
            _buffer.Initialize();
            ReadIndex = 0;
            WriteIndex = 0;
        }

        /// <summary>
        /// TBD
        /// </summary>
        public void DropHead()
        {
            // this is the only place where readIdx is advanced, so give ModuloFixedSizeBuffer
            // a chance to prevent its fatal wrap-around
            Put(ReadIndex, default(T), true);
            ReadIndex++;
        }

        /// <summary>
        /// TBD
        /// </summary>
        public void DropTail()
        {
            WriteIndex--;
            Put(WriteIndex, default(T), false);
        }
    }

    /// <summary>
    /// TBD
    /// </summary>
    /// <typeparam name="T">TBD</typeparam>
    internal class ModuloFixedSizeBuffer<T> : FixedSizeBuffer<T>
    {
        /// <summary>
        /// TBD
        /// </summary>
        /// <param name="size">TBD</param>
        public ModuloFixedSizeBuffer(int size) : base(size)
        {
        }

        /// <summary>
        /// TBD
        /// </summary>
        /// <param name="index">TBD</param>
        /// <param name="maintenance">TBD</param>
        /// <returns>TBD</returns>
        protected override int ToOffset(long index, bool maintenance)
        {
            if (maintenance && ReadIndex > int.MaxValue)
            {
                // In order to be able to run perpetually we must ensure that the counters
                // donâ€™t overrun into negative territory, so set them back by as many multiples
                // of the capacity as possible when both are above Int.MaxValue.
                var shift = int.MaxValue - (int.MaxValue % Capacity);
                ReadIndex -= shift;
                WriteIndex -= shift;
            }

            return (int)(index % Capacity);
        }
    }

    /// <summary>
    /// TBD
    /// </summary>
    /// <typeparam name="T">TBD</typeparam>
    internal class PowerOfTwoFixedSizeBuffer<T> : FixedSizeBuffer<T> 
    {
        private readonly int _mask;

        /// <summary>
        /// TBD
        /// </summary>
        /// <param name="size">TBD</param>
        public PowerOfTwoFixedSizeBuffer(int size) : base(size)
        {
            _mask = Capacity - 1;
        }

        /// <summary>
        /// TBD
        /// </summary>
        /// <param name="index">TBD</param>
        /// <param name="maintenance">TBD</param>
        /// <returns>TBD</returns>
        protected override int ToOffset(long index, bool maintenance) => (int)index & _mask;
    }
    public class Holder<T>
    {
        private readonly Action<Holder<T>> _callback;

        public Holder(Result<T> element, Action<Holder<T>> callback)
        {
            _callback = callback;
            Element = element;
        }

        public Result<T> Element { get; private set; }

        public void SetElement(Result<T> result)
        {
            Element = result.IsSuccess && result.Value == null
                ? Result.Failure<T>(ReactiveStreamsCompliance.ElementMustNotBeNullException)
                : result;
        }

        public void Invoke(Result<T> result)
        {
            SetElement(result);
            _callback(this);
        }
    }
}