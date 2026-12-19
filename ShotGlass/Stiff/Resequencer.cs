using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Akka;
using Akka.Event;
using Akka.Streams;
using Akka.Streams.Dsl;
using Akka.Streams.Implementation;
using Akka.Streams.Stage;
using Akka.Streams.Supervision;
using Akka.Util;
using NATS.Client.Core;

namespace GlutenFree.ShotGlass.Stiff
{
    public static class StreamsDsl
    {
        public static Source<TOut, TMat> SelectWithStateAsync<TState, TIn, TOut, TMat>(
            this Source<TIn, TMat> source,
            Func<TState> initialStateFunc,
            Func<TState, TIn, Task<(TState, TOut)>> mapFunc)
        {
            return source.Via(new SelectWithStateAsync<TState, TIn, TOut>(initialStateFunc, mapFunc));
        }

        public static Source<TIn, TMat> ResequencedSource<TIn, TDb, TMat>(this Source<TIn, TMat> source,
            AdaptableResequencer<TIn, TDb> resequencer) 
            where TIn : ISequencedTypedMessage 
            where TDb : TypedKeyedSequencedRow
        {
            return source.Via(resequencer.Resequenced<TIn, TDb, TMat>());
        }
        
        public static Flow<TIn, TIn, TMat> Resequenced<TIn, TDb, TMat>(this AdaptableResequencer<TIn, TDb> resequencer)
            where TDb : TypedKeyedSequencedRow
            where TIn : ISequencedTypedMessage
        {
            return Flow.Identity<TIn, TMat>().Via(
                    new SelectWithStateAsync<AdaptableResequencer<TIn, TDb>, TIn, IEnumerable<TIn>>(() => resequencer,
                        async (stIn, inVal) =>
                        {
                            return (stIn, await stIn.TryDoResequence(inVal));
                        }))
                .SelectMany(a => a);
        }
    }
    public sealed class SelectWithStateAsync<TState,TIn, TOut> : GraphStage<FlowShape<TIn, TOut>>
    {
        #region internal classes

        private sealed class Logic : InAndOutGraphStageLogic
        {

            private static readonly Result<(TState, TOut)> NotYetThere = Result.Failure<(TState,TOut)>(new Exception());
            
            private readonly SelectWithStateAsync<TState, TIn, TOut> _stage;
            private readonly Decider _decider;
            private FixedSizeBuffer<Holder<(TState,TOut)>> _buffer;
            private readonly Action<Holder<(TState,TOut)>> _taskCallback;
            private TState _tstate;
            private bool _stateInitialized = false;
            public Logic(Attributes inheritedAttributes, SelectWithStateAsync<TState, TIn, TOut> stage) : base(stage.Shape)
            {
                _stage = stage;
                var attr = inheritedAttributes.GetAttribute<ActorAttributes.SupervisionStrategy>(null);
                _decider = attr != null ? attr.Decider : Deciders.StoppingDecider;

                _taskCallback = GetAsyncCallback<Holder<(TState,TOut)>>(HolderCompleted);

                SetHandlers(stage.In, stage.Out, this);
            }

            public override void OnPush()
            {
                var message = Grab(_stage.In);
                try
                {
                    if (_stateInitialized == false)
                    {
                        _tstate = _stage._initialStateFunc();
                        _stateInitialized = true;
                    }
                    var task = _stage._mapFunc(_tstate, message);
                    var holder = new Holder<(TState,TOut)>(NotYetThere, _taskCallback);
                    _buffer.Enqueue(holder);

                    // We dispatch the task if it's ready to optimize away
                    // scheduling it to an execution context
                    if (task.IsCompleted)
                    {
                        holder.SetElement(Result.FromTask(task));
                        HolderCompleted(holder);
                    }
                    else
                        _ = task.ContinueWith(t => holder.Invoke(Result.FromTask(t)),
                            TaskContinuationOptions.ExecuteSynchronously);
                }
                catch (Exception e)
                {
                    var strategy = _decider(e);
                    Log.Error(e, "An exception occured inside SelectAsync while processing message [{0}]. Supervision strategy: {1}", message, strategy);
                    switch (strategy)
                    {
                        case Directive.Stop:
                            FailStage(e);
                            break;
                        
                        case Directive.Resume:
                            break;
                        case Directive.Restart:
                            _tstate = default;
                            _stateInitialized = false;
                            break;
                        
                        default:
                            throw new AggregateException($"Unknown SupervisionStrategy directive: {strategy}", e);
                    }
                }
                if (Todo < 1 && !HasBeenPulled(_stage.In))
                    TryPull(_stage.In);
            }

            public override void OnUpstreamFinish()
            {
                if (Todo == 0)
                    CompleteStage();
            }

            public override void OnPull() => PushOne();

            private int Todo => _buffer.Used;

            public override void PreStart() => _buffer = FixedSizeBuffer.Create<Holder<(TState, TOut)>>(1);

            private void PushOne()
            {
                var inlet = _stage.In;
                while (true)
                {
                    if (_buffer.IsEmpty)
                    {
                        if (IsClosed(inlet))
                            CompleteStage();
                        else if (!HasBeenPulled(inlet))
                            Pull(inlet);
                    }
                    else if (_buffer.Peek().Element == NotYetThere)
                    {
                        if (Todo < 1 && !HasBeenPulled(inlet))
                            TryPull(inlet);
                    }
                    else
                    {
                        var result = _buffer.Dequeue().Element;
                        if (!result.IsSuccess)
                            continue;
                        var (state, value) = result.Value;
                        _tstate = state;
                        Push(_stage.Out, value);
                        if (Todo < 1 && !HasBeenPulled(inlet))
                            TryPull(inlet);
                    }

                    break;
                }
            }

            private void HolderCompleted(Holder<(TState,TOut)> holder)
            {
                var element = holder.Element;
                if (element.IsSuccess)
                {
                    if (IsAvailable(_stage.Out))
                        PushOne();
                    return;
                }
                
                var exception = element.Exception;
                var strategy = _decider(exception);
                Log.Error(exception, "An exception occured inside SelectAsync while executing Task. Supervision strategy: {0}", strategy);
                switch (strategy)
                {
                    case Directive.Stop:
                        FailStage(exception);
                        break;
                    
                    
                    case Directive.Restart:
                        _stateInitialized = false;
                        _tstate = default;
                        goto case Directive.Resume;
                    case Directive.Resume:
                        if (IsAvailable(_stage.Out))
                            PushOne();
                        break;
                    
                    default:
                        throw new AggregateException($"Unknown SupervisionStrategy directive: {strategy}", exception);
                }
            }

            public override string ToString() => $"SelectAsync.Logic(buffer={_buffer})";
        }

        #endregion

        private readonly Func<TState, TIn, Task<(TState, TOut)>> _mapFunc;

        /// <summary>
        /// TBD
        /// </summary>
        public readonly Inlet<TIn> In = new("SelectAsync.in");
        /// <summary>
        /// TBD
        /// </summary>
        public readonly Outlet<TOut> Out = new("SelectAsync.out");

        private readonly Func<TState> _initialStateFunc;

        /// <summary>
        /// TBD
        /// </summary>
        public SelectWithStateAsync(Func<TState> initialStateFunc, Func<TState,TIn, Task<(TState,TOut)>> mapFunc)
        {
            _initialStateFunc = initialStateFunc;
            _mapFunc = mapFunc;
            Shape = new FlowShape<TIn, TOut>(In, Out);
        }

        /// <summary>
        /// TBD
        /// </summary>
        protected override Attributes InitialAttributes { get; } = Attributes.CreateName("selectAsync");

        /// <summary>
        /// TBD
        /// </summary>
        public override FlowShape<TIn, TOut> Shape { get; }

        /// <summary>
        /// TBD
        /// </summary>
        /// <param name="inheritedAttributes">TBD</param>
        /// <returns>TBD</returns>
        protected override GraphStageLogic CreateLogic(Attributes inheritedAttributes)
            => new Logic(inheritedAttributes, this);
    }
    
    public sealed class UnfoldAsyncEnumerable<TState,TIn, TOut> : GraphStage<FlowShape<TIn, TOut>>
    {
        #region internal classes

        private sealed class Logic : InAndOutGraphStageLogic
        {

            private static readonly Result<(TState, TOut)> NotYetThere = Result.Failure<(TState,TOut)>(new Exception());
            
            private readonly UnfoldAsyncEnumerable<TState, TIn, TOut> _stage;
            private readonly Decider _decider;
            private FixedSizeBuffer<Holder<(TState,TOut)>> _buffer;
            private readonly Action<Holder<(TState,TOut)>> _taskCallback;
            private TState _tstate;
            private bool _stateInitialized = false;
            public Logic(Attributes inheritedAttributes, UnfoldAsyncEnumerable<TState, TIn, TOut> stage) : base(stage.Shape)
            {
                _stage = stage;
                var attr = inheritedAttributes.GetAttribute<ActorAttributes.SupervisionStrategy>(null);
                _decider = attr != null ? attr.Decider : Deciders.StoppingDecider;

                _taskCallback = GetAsyncCallback<Holder<(TState,TOut)>>(HolderCompleted);

                SetHandlers(stage.In, stage.Out, this);
            }

            public override void OnPush()
            {
                var message = Grab(_stage.In);
                try
                {
                    if (_stateInitialized == false)
                    {
                        _tstate = _stage._initialStateFunc();
                        _stateInitialized = true;
                    }
                    var task = _stage._mapFunc(_tstate, message);
                    var holder = new Holder<(TState,TOut)>(NotYetThere, _taskCallback);
                    _buffer.Enqueue(holder);

                    // We dispatch the task if it's ready to optimize away
                    // scheduling it to an execution context
                    if (task.IsCompleted)
                    {
                        holder.SetElement(Result.FromTask(task));
                        HolderCompleted(holder);
                    }
                    else
                        _ = task.ContinueWith(t => holder.Invoke(Result.FromTask(t)),
                            TaskContinuationOptions.ExecuteSynchronously);
                }
                catch (Exception e)
                {
                    var strategy = _decider(e);
                    Log.Error(e, "An exception occured inside SelectAsync while processing message [{0}]. Supervision strategy: {1}", message, strategy);
                    switch (strategy)
                    {
                        case Directive.Stop:
                            FailStage(e);
                            break;
                        
                        case Directive.Resume:
                            break;
                        case Directive.Restart:
                            _tstate = default;
                            _stateInitialized = false;
                            break;
                        
                        default:
                            throw new AggregateException($"Unknown SupervisionStrategy directive: {strategy}", e);
                    }
                }
                if (Todo < 1 && !HasBeenPulled(_stage.In))
                    TryPull(_stage.In);
            }

            public override void OnUpstreamFinish()
            {
                if (Todo == 0)
                    CompleteStage();
            }

            public override void OnPull() => PushOne();

            private int Todo => _buffer.Used;

            public override void PreStart() => _buffer = FixedSizeBuffer.Create<Holder<(TState, TOut)>>(1);

            private void PushOne()
            {
                var inlet = _stage.In;
                while (true)
                {
                    if (_buffer.IsEmpty)
                    {
                        if (IsClosed(inlet))
                            CompleteStage();
                        else if (!HasBeenPulled(inlet))
                            Pull(inlet);
                    }
                    else if (_buffer.Peek().Element == NotYetThere)
                    {
                        if (Todo < 1 && !HasBeenPulled(inlet))
                            TryPull(inlet);
                    }
                    else
                    {
                        var result = _buffer.Dequeue().Element;
                        if (!result.IsSuccess)
                            continue;
                        var (state, value) = result.Value;
                        _tstate = state;
                        Push(_stage.Out, value);
                        if (Todo < 1 && !HasBeenPulled(inlet))
                            TryPull(inlet);
                    }

                    break;
                }
            }

            private void HolderCompleted(Holder<(TState,TOut)> holder)
            {
                var element = holder.Element;
                if (element.IsSuccess)
                {
                    if (IsAvailable(_stage.Out))
                        PushOne();
                    return;
                }
                
                var exception = element.Exception;
                var strategy = _decider(exception);
                Log.Error(exception, "An exception occured inside SelectAsync while executing Task. Supervision strategy: {0}", strategy);
                switch (strategy)
                {
                    case Directive.Stop:
                        FailStage(exception);
                        break;
                    
                    
                    case Directive.Restart:
                        _stateInitialized = false;
                        _tstate = default;
                        goto case Directive.Resume;
                    case Directive.Resume:
                        if (IsAvailable(_stage.Out))
                            PushOne();
                        break;
                    
                    default:
                        throw new AggregateException($"Unknown SupervisionStrategy directive: {strategy}", exception);
                }
            }

            public override string ToString() => $"SelectAsync.Logic(buffer={_buffer})";
        }

        #endregion

        private readonly Func<TState, TIn, Task<(TState, TOut)>> _mapFunc;

        /// <summary>
        /// TBD
        /// </summary>
        public readonly Inlet<TIn> In = new("SelectAsync.in");
        /// <summary>
        /// TBD
        /// </summary>
        public readonly Outlet<TOut> Out = new("SelectAsync.out");

        private readonly Func<TState> _initialStateFunc;

        /// <summary>
        /// TBD
        /// </summary>
        public UnfoldAsyncEnumerable(Func<TState> initialStateFunc, Func<TState,TIn, Task<(TState,TOut)>> mapFunc)
        {
            _initialStateFunc = initialStateFunc;
            _mapFunc = mapFunc;
            Shape = new FlowShape<TIn, TOut>(In, Out);
        }

        /// <summary>
        /// TBD
        /// </summary>
        protected override Attributes InitialAttributes { get; } = Attributes.CreateName("selectAsync");

        /// <summary>
        /// TBD
        /// </summary>
        public override FlowShape<TIn, TOut> Shape { get; }

        /// <summary>
        /// TBD
        /// </summary>
        /// <param name="inheritedAttributes">TBD</param>
        /// <returns>TBD</returns>
        protected override GraphStageLogic CreateLogic(Attributes inheritedAttributes)
            => new Logic(inheritedAttributes, this);
    }
    
    /// <summary>
    /// Suboptimal but hey it's a start :)
    /// </summary>
    /// <typeparam name="TIn"></typeparam>
    /// <typeparam name="TDb"></typeparam>
    public class AdaptableResequencer<TIn, TDb>
        where TIn : ISequencedTypedMessage
        where TDb : TypedKeyedSequencedRow
    {
        private readonly ReadReader<TDb> _reader;
        private readonly Func<TDb, TIn> _adaptFunc;
        private long _lastSeq;
        private readonly Channel<object> _lockChannel = Channel.CreateBounded<object>(1);
        public AdaptableResequencer(ReadReader<TDb> reader, Func<TDb, TIn> adaptFunc, long initial)
        {
            _reader = reader;
            _adaptFunc = adaptFunc;
            _lastSeq = initial;
            _lockChannel.Writer.TryWrite(new object());
        }

        public async Task<IEnumerable<TIn>> TryDoResequence(TIn item)
        {
            if (item.Sequence == _lastSeq+1)
            {
                _lastSeq = item.Sequence;
                return new[] { item };
            }
            else if (item.Sequence <= _lastSeq)
            {
                //TODO: Log
                return Array.Empty<TIn>();
            }
            else
            {
                var retSet = new List<TIn>();
                //TODO: Spool better, return as IAsyncEnumerable?
                var set = _reader.GetSpooler(
                    item.RType,
                    item.RKey,
                    _lastSeq + 1,
                    item.Sequence-1, 100);
                retSet.Capacity = set.Count + 1;
                while (await set.WaitToReadAsync())
                {
                    while (set.TryRead(out var dbItem))
                    {
                        retSet.Add(_adaptFunc(dbItem));
                        _lastSeq = dbItem.RSequenceNum;
                    }
                }

                if (_lastSeq != item.Sequence-1)
                {
                    throw new Exception("Could not Resequence");
                }
                retSet.Add(item);
                return retSet;
            }
        }
        
        public async IAsyncEnumerable<TIn> TryDoResequenceAsyncEnumerable(TIn item)
        {
            await _lockChannel.Reader.WaitToReadAsync();
            if (item.Sequence == _lastSeq+1)
            {
                _lastSeq = item.Sequence;
                yield return item ;
            }
            else if (item.Sequence <= _lastSeq)
            {
                //TODO: Log
                yield break;
            }
            else
            {
                _lockChannel.Reader.TryRead(out _);
                var set = _reader.GetSpooler(
                    item.RType,
                    item.RKey,
                    _lastSeq + 1,
                    item.Sequence - 1, 100);
                while (await set.WaitToReadAsync())
                {
                    while (set.TryRead(out var dbItem))
                    {
                        var adapted = _adaptFunc(dbItem);
                        if (_lastSeq + 1 != dbItem.RSequenceNum)
                        {
                            _lockChannel.Writer.TryComplete(new Exception("Could not Resequence"));
                            throw new Exception("Could not Resequence");        
                        }
                        _lastSeq = dbItem.RSequenceNum;
                        yield return adapted;
                    }
                }

                _lockChannel.Writer.TryWrite(new object());
                _lastSeq = item.Sequence;
                yield return item;
            }
        }

        private async IAsyncEnumerable<TIn> InternalWat(TIn item)
        {
            //TODO: Spool better, return as IAsyncEnumerable?
            var set = _reader.GetSpooler(
                item.RType,
                item.RKey,
                _lastSeq + 1,
                item.Sequence - 1, 100);
            while (await set.WaitToReadAsync())
            {
                while (set.TryRead(out var dbItem))
                {
                    var adapted = _adaptFunc(dbItem);
                    if (_lastSeq + 1 != dbItem.RSequenceNum)
                    {
                        throw new Exception("Could not Resequence");        
                    }
                    _lastSeq = dbItem.RSequenceNum;
                    yield return adapted;
                }
            }

            _lastSeq = item.Sequence;
            yield return item;
        }
    }
    public class Resequencer<T> where T: TypedKeyedSequencedRow
    {
        private readonly ChannelReader<T> _inReader;
        private readonly ChannelWriter<T> _outWriter;
        private readonly ReadReader<T> _reader;
        private long _lastSeq;
        public Resequencer(ChannelReader<T> inReader, ChannelWriter<T> outWriter, ReadReader<T> reader)
        {
            _inReader = inReader;
            _outWriter = outWriter;
            _reader = reader;
        }

        public async Task Run(CancellationToken token)
        {
            while (await _inReader.WaitToReadAsync(token) == true)
            {
                while (_inReader.TryRead(out var read))
                {
                    if (read.RSequenceNum == _lastSeq+1)
                    {
                        _lastSeq = read.RSequenceNum;
                        await _outWriter.WriteAsync(read, token);
                    }
                    else if (read.RSequenceNum <= _lastSeq)
                    {
                        //TODO: Log
                    }
                    else
                    {
                        //TODO: Rolled query, doublecheck numbers.
                        var set = await _reader.RunQuery(
                            read.RType,
                            read.RKey,
                            _lastSeq + 1,
                            read.RSequenceNum-1,
                            Int32.MaxValue);
                        foreach (var item in set)
                        {
                            await _outWriter.WriteAsync(item, token);
                            _lastSeq = item.RSequenceNum;
                        }

                        if (_lastSeq != read.RSequenceNum-1)
                        {
                            throw new Exception("Could not Resequence");
                        }
                        
                        await _outWriter.WriteAsync(read, token);
                        _lastSeq = read.RSequenceNum;
                    }
                }
            }
        }
    }
}