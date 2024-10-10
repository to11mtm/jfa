using Akka;
using Akka.Actor;
using Akka.Streams;
using Akka.Streams.Dsl;
using Akka.Util;
using Exception = System.Exception;

namespace GlutenFree.PipelineBuilder.Akka;

public static class LazyMaterializer
{
    private static readonly IMaterializer _materializer;
    private static readonly ActorSystem _sys;

    static LazyMaterializer()
    {
        _sys = ActorSystem.Create("system");
        _materializer = _sys.Materializer();
    }

    public static IMaterializer Materializer()
    {
        return _materializer;
    }
}

public class TransitItem<TIn, TOut, TFinal>
{
    public TransitItem(TIn input, TOut output, TaskCompletionSource<TFinal> resultWriter)
    {
        Input = input;
        Output = output;
        ResultWriter = resultWriter;
    }

    public TOut Output { get; set; }

    public TaskCompletionSource<TFinal> ResultWriter { get; set; }

    public TIn Input { get; set; }
}

public class Builder<T1, T2>
{
    
}

public static class MultiStagePipelineHelper
{
    public static Source<Try<T2>, TMat> Sync<T1,T2,TMat>(this Source<T1,TMat> src, Func<T1, T2> syncFunc)
    {
        return src.Select(a => Try<T2>.From(() => syncFunc(a)));
    }

    public static Source<Try<T2>, TMat> Sync<T1, T2, TMat>(this Source<Try<T1>, TMat> src, Func<T1, T2> syncFunc)
    {
        return src.Select(a =>
        {
            return Try<T2>.From(() => syncFunc(a.Get()));
        });
    }
    public static Source<Try<T2>, TMat> Async<T1, T2, TMat>(this Source<T1, TMat> src, Func<T1, Task<T2>> asyncFunc)
    {
        return src.SelectAsync(1, async a =>
        {
            try
            {
                var r = await asyncFunc(a);
                return new Try<T2>(r);
            }
            catch (Exception e)
            {
                return new Try<T2>(e);
            }
        });
    }
    
    public static Source<Try<T2>, TMat> Async<T1, T2, TMat>(this Source<Try<T1>, TMat> src, Func<T1, Task<T2>> asyncFunc)
    {
        return src.SelectAsync(1, async a =>
        {
            if (a.IsSuccess)
            {
                try
                {
                    return await asyncFunc(a.Get());
                }
                catch (Exception e)
                {
                    return new Try<T2>(e);
                }
            }
            else
            {
                return new Try<T2>(a.Failure.Value);
            }
        });
    }

    public static Task<T2> Run<T1, T2, TMat>(this Source<Try<T2>, TMat> src)
    {
        src.To(Sink.)
    }
}
public static class MultiStagePipelineHelper<T1,T2>
{

    public static IEnumerable<TResult> Build<TResult>(IEnumerable<T1> source, Func<T1,T2> syncFunc, Func<T2,Task<TResult>> asyncFunc)
    {
        Source.From(source)
            .Select(a =>
            {
                try
                {
                    return new Try<T2>(syncFunc(a));
                }
                catch (Exception ex)
                {
                    return new Try<T2>(ex);
                }
            })
            .SelectAsync(1, async a =>
            {
                return await asyncFunc(a.Get());
            }).ToMaterialized(Sink.Seq<TResult>(), Keep.Both)
            .Run(LazyMaterializer.Materializer());
    }
}
public sealed class WorkRequest<T,TResult>
{
    public WorkRequest(T request, TaskCompletionSource<TResult> resultTcs)
    {
        Request = request;
        ResultTcs = resultTcs;
    }
    public T Request { get; }
    public TaskCompletionSource<TResult> ResultTcs { get; }
}

public abstract class WorkResult<TRequest, TResult>
{
    protected WorkResult(TResult request, TResult result)
    {
        
    }
}

public abstract class PipelineProcessor<T, TResult>
{
    public virtual async ValueTask ProcessWorkRequestItem(WorkRequest<T,TResult> item)
    {
        try
        {
            item.ResultTcs.TrySetResult(await ProcessItemImpl(item.Request));
        }
        catch (Exception e)
        {
            item.ResultTcs.TrySetException(e);
        }
    }

    protected internal abstract ValueTask<TResult> ProcessItemImpl(T item);
}

public abstract class PipeLineBridge<T1, T2, TFinal> : PipelineProcessor<T1,TFinal>
{
    private readonly PipelineProcessor<T1, T2> _first;
    private readonly PipelineProcessor<T2, TFinal> _second;

    public PipeLineBridge(PipelineProcessor<T1, T2> first, PipelineProcessor<T2, TFinal> second)
    {
        _first = first;
        _second = second;
    }

    public override async ValueTask<TFinal> ProcessWorkRequestItem(WorkRequest<T1,TFinal> request)
    {
        try
        {
            await _first.ProcessItemImpl(request.Request);
        }
        catch (Exception e)
        {
            Console.WriteLine(e);
            throw;
        }
    }
}

public class PipelineRequestBuilder
{
    public static Source<TRequest,NotUsed> StartPipelineFromKnownSet<TRequest>(
        IEnumerable<TRequest> requests)
    {
        return Source.From(requests);
    }
    public static Source<TRequest,NotUsed> StartPipelineFromKnownSet<TRequest>(
        Func<IAsyncEnumerable<TRequest>> requests)
    {
        return Source.From(requests);
    }
}

public class PipelineRequest<TRequest, TResponse>
{
    public TRequest Request { get; }
    public TaskCompletionSource<Try<TResponse>> Response { get; }

    public PipelineRequest(TRequest request)
    {
        Request = request;
        Response =
            new TaskCompletionSource<Try<TResponse>>(TaskCreationOptions
                .RunContinuationsAsynchronously);
    }
}