using System.Buffers;
using System.Threading.Tasks.Sources;
using Microsoft.Extensions.ObjectPool;

namespace Wishbone;

public sealed class WorkItemSharedHolder<T> : IThreadPoolWorkItem
{
    public T? Item { get; set; }
    public Action<T>? Runner { get; set; }
    public void Execute()
    {
        try
        {
            Runner!(Item!);
        }
        finally
        {
            Item = default;
            Runner = default;
            WorkItemSharedHolderCache<T>.Return(this);
        }
    }
}

public sealed class AsyncWorkItemSharedHolder<T,TResult> : IThreadPoolWorkItem, IValueTaskSource<TResult>
{
    public T? Item { get; set; }
    public Func<T, ValueTask<TResult>>? Runner { get; set; }
    private TResult _result;
    public ManualResetValueTaskSourceCore<TResult> _core = new ManualResetValueTaskSourceCore<TResult>();
    private bool noReturn;

    public AsyncWorkItemSharedHolder()
    {
        
    }

    internal void ExecuteCore()
    {
        // ReSharper disable once AsyncVoidLambda
        ThreadPool.UnsafeQueueUserWorkItem(async (AsyncWorkItemSharedHolder<T, TResult> a) =>
        {
            try
            {
               a.SetResult(await a.Runner!(Item!));
            }
            catch (Exception e)
            {
                a.SetException(e);
            }
        }, this, false);
    }
    public void Reset()
    {
        _result = default;
    }
    
    public void SetResult(TResult result)
    {
        _result = result;
        ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
    }

    public TResult GetResult(short token)
    {
        try
        {
            return _core.GetResult(token);
        }
        finally
        {
            _core.Reset();
            Reset();
            if (!noReturn)
            {
                AsyncWorkItemSharedHolderCache<T>.
                    AsyncWorkItemSharedHolderResultCache<TResult>.
                    Return(this);
            }
        }
    }
    
    public void SetCanceled(CancellationToken cancellationToken)
    {
        noReturn = true;
        ThreadPool.UnsafeQueueUserWorkItem(state =>
        {
            state.self._core.SetException(new OperationCanceledException(state.cancellationToken));
        }, (self: this, cancellationToken), preferLocal: false);
    }
    
    public void SetException(Exception exception)
    {
        noReturn = true;
        ThreadPool.UnsafeQueueUserWorkItem(state =>
        {
            state.self._core.SetException(state.exception);
        }, (self: this, exception), preferLocal: false);
    }

    public ValueTaskSourceStatus GetStatus(short token)
    {
        return _core.GetStatus(token);
    }

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        _core.OnCompleted(continuation, state, token, flags);
    }

    public ValueTask<TResult> GetValueTask() => new ValueTask<TResult>(this, _core.Version);
    
    void IThreadPoolWorkItem.Execute()
    {
        _core.SetResult(_result!);
    }
}

public static class SolidWishbone
{
    public static void RunWorkItem<T>(T itemForWork, Action<T> executor, bool preferLocal = false)
    {
        var a = WorkItemSharedHolderCache<T>.Get();
        a.Item = itemForWork;
        a.Runner = executor;
        ThreadPool.UnsafeQueueUserWorkItem(a, preferLocal);
    }

    public static ValueTask<TResult> RunWorkItemAsync<T, TResult>(T itemForWork, Func<T, ValueTask<TResult>> executor, bool preferLocal = false)
    {
        var a = AsyncWorkItemSharedHolderCache<T>.AsyncWorkItemSharedHolderResultCache<TResult>.Get();
        a.Item = itemForWork;
        a.Runner = executor;
        ThreadPool.UnsafeQueueUserWorkItem(a, preferLocal);
        return a.GetValueTask();
    }
}

public static class WorkItemSharedHolderCache<T>
{
    private static readonly ObjectPool<WorkItemSharedHolder<T>> shared =
        new DefaultObjectPool<WorkItemSharedHolder<T>>(new DefaultPooledObjectPolicy<WorkItemSharedHolder<T>>());

    internal static WorkItemSharedHolder<T> Get() => shared.Get();

    internal static void Return(WorkItemSharedHolder<T> workItemSharedHolder)
    {
        workItemSharedHolder.Item = default;
        workItemSharedHolder.Runner = default;
        shared.Return(workItemSharedHolder);
    }
}

public static class AsyncWorkItemSharedHolderCache<T>
{
    public static class AsyncWorkItemSharedHolderResultCache<TResult>
    {
        private static readonly ObjectPool<AsyncWorkItemSharedHolder<T, TResult>> shared =
            new DefaultObjectPool<AsyncWorkItemSharedHolder<T, TResult>>(
                new DefaultPooledObjectPolicy<AsyncWorkItemSharedHolder<T, TResult>>());

        internal static AsyncWorkItemSharedHolder<T,TResult> Get() => shared.Get();

        internal static void Return(AsyncWorkItemSharedHolder<T,TResult> workItemSharedHolder)
        {
            workItemSharedHolder.Item = default;
            workItemSharedHolder.Runner = default;
            shared.Return(workItemSharedHolder);
        }   
    }
}