using Microsoft.Extensions.Logging;

namespace Unclassified.Messaging.Rmp.Util;

/// <summary>
/// Provides <see cref="Task"/> extension methods.
/// </summary>
internal static class TaskExtensions
{
	/// <summary>
	/// Forgets the specified task, handling and logging any exceptions.
	/// </summary>
	/// <param name="task">The task to forget.</param>
	/// <param name="logger">The logger for a caught exception.</param>
	public static async void Forget(this Task task, ILogger? logger)
	{
		try
		{
			await task.ConfigureAwait(false);
			// Nobody cares about this task's result
		}
		catch (Exception ex)
		{
			logger?.LogError(ex, "Forgotten task exception: {Message}", ex.Message);
		}
	}

	/// <summary>
	/// Awaits a task and ignores a thrown <see cref="OperationCanceledException"/>. All other
	/// exceptions are passed through.
	/// </summary>
	/// <param name="task">The task to await.</param>
	/// <returns>A task that resolves when the specified <paramref name="task"/> resolves.</returns>
	public static async Task IgnoreCanceled(this Task task)
	{
		try
		{
			await task.ConfigureAwait(false);
		}
		catch (OperationCanceledException)
		{
		}
	}

	/// <summary>
	/// Awaits a task and ignores a thrown <see cref="OperationCanceledException"/>. In that
	/// case, the returned task resolves to the <paramref name="fallbackValue"/>. All other
	/// exceptions are passed through.
	/// </summary>
	/// <typeparam name="T">The result type of the task.</typeparam>
	/// <param name="task">The task to await.</param>
	/// <param name="fallbackValue">The value to return if the <paramref name="task"/> throws an
	///   <see cref="OperationCanceledException"/>.</param>
	/// <returns>A task that resolves when the specified <paramref name="task"/> resolves.</returns>
	public static async Task<T?> IgnoreCanceled<T>(this Task<T> task, T? fallbackValue = default)
	{
		try
		{
			return await task.ConfigureAwait(false);
		}
		catch (OperationCanceledException)
		{
			return fallbackValue;
		}
	}

	// Source: https://stackoverflow.com/a/21851153
	/// <summary>
	/// Transitions the underlying <see cref="Task"/> into the
	/// <see cref="TaskStatus.RanToCompletion"/> state.
	/// The awaiting code is executed asynchronously so it won't block the caller of this method.
	/// </summary>
	/// <typeparam name="T">The type of the result.</typeparam>
	/// <param name="tcs"></param>
	/// <param name="result">The result value to bind to this <see cref="Task"/>.</param>
	public static void SetResultAsync<T>(this TaskCompletionSource<T> tcs, T result)
	{
		FakeSynchronizationContext.Execute(() => tcs.SetResult(result));
	}

	/// <summary>
	/// Attempts to transition the underlying <see cref="Task"/> into the
	/// <see cref="TaskStatus.RanToCompletion"/> state.
	/// The awaiting code is executed asynchronously so it won't block the caller of this method.
	/// </summary>
	/// <typeparam name="T">The type of the result.</typeparam>
	/// <param name="tcs"></param>
	/// <param name="result">The result value to bind to this <see cref="Task"/>.</param>
	/// <returns>True if the operation was successful; otherwise, false.</returns>
	public static bool TrySetResultAsync<T>(this TaskCompletionSource<T> tcs, T result)
	{
		return FakeSynchronizationContext.Execute(() => tcs.TrySetResult(result));
	}

	/// <summary>
	/// Transitions the underlying <see cref="Task"/> into the <see cref="TaskStatus.Faulted"/>
	/// state.
	/// The awaiting code is executed asynchronously so it won't block the caller of this method.
	/// </summary>
	/// <typeparam name="T">The type of the result.</typeparam>
	/// <param name="tcs"></param>
	/// <param name="exception">The exception to bind to this <see cref="Task"/>.</param>
	public static void SetExceptionAsync<T>(this TaskCompletionSource<T> tcs, Exception exception)
	{
		FakeSynchronizationContext.Execute(() => tcs.SetException(exception));
	}

	/// <summary>
	/// Attempts to transition the underlying <see cref="Task"/> into the
	/// <see cref="TaskStatus.Faulted"/> state.
	/// The awaiting code is executed asynchronously so it won't block the caller of this method.
	/// </summary>
	/// <typeparam name="T">The type of the result.</typeparam>
	/// <param name="tcs"></param>
	/// <param name="exception">The exception to bind to this <see cref="Task"/>.</param>
	/// <returns>True if the operation was successful; otherwise, false.</returns>
	public static bool TrySetExceptionAsync<T>(this TaskCompletionSource<T> tcs, Exception exception)
	{
		return FakeSynchronizationContext.Execute(() => tcs.TrySetException(exception));
	}

	/// <summary>
	/// Transitions the underlying <see cref="Task"/> into the <see cref="TaskStatus.Faulted"/>
	/// state.
	/// The awaiting code is executed asynchronously so it won't block the caller of this method.
	/// </summary>
	/// <param name="tcs"></param>
	/// <param name="exception">The exception to bind to this <see cref="Task"/>.</param>
	public static void SetExceptionAsync(this TaskCompletionSource tcs, Exception exception)
	{
		FakeSynchronizationContext.Execute(() => tcs.SetException(exception));
	}

	/// <summary>
	/// Attempts to transition the underlying <see cref="Task"/> into the
	/// <see cref="TaskStatus.Faulted"/> state.
	/// The awaiting code is executed asynchronously so it won't block the caller of this method.
	/// </summary>
	/// <param name="tcs"></param>
	/// <param name="exception">The exception to bind to this <see cref="Task"/>.</param>
	/// <returns>True if the operation was successful; otherwise, false.</returns>
	public static bool TrySetExceptionAsync(this TaskCompletionSource tcs, Exception exception)
	{
		return FakeSynchronizationContext.Execute(() => tcs.TrySetException(exception));
	}

	/// <summary>
	/// Transitions the underlying <see cref="Task"/> into the <see cref="TaskStatus.Canceled"/>
	/// state.
	/// The awaiting code is executed asynchronously so it won't block the caller of this method.
	/// </summary>
	/// <typeparam name="T">The type of the result.</typeparam>
	/// <param name="tcs"></param>
	public static void SetCanceledAsync<T>(this TaskCompletionSource<T> tcs)
	{
		FakeSynchronizationContext.Execute(tcs.SetCanceled);
	}

	/// <summary>
	/// Attempts to transition the underlying <see cref="Task"/> into the
	/// <see cref="TaskStatus.Canceled"/> state.
	/// The awaiting code is executed asynchronously so it won't block the caller of this method.
	/// </summary>
	/// <typeparam name="T">The type of the result.</typeparam>
	/// <param name="tcs"></param>
	/// <returns>True if the operation was successful; otherwise, false.</returns>
	public static bool TrySetCanceledAsync<T>(this TaskCompletionSource<T> tcs)
	{
		return FakeSynchronizationContext.Execute(tcs.TrySetCanceled);
	}

	/// <summary>
	/// Transitions the underlying <see cref="Task"/> into the <see cref="TaskStatus.Canceled"/>
	/// state.
	/// The awaiting code is executed asynchronously so it won't block the caller of this method.
	/// </summary>
	/// <param name="tcs"></param>
	public static void SetCanceledAsync(this TaskCompletionSource tcs)
	{
		FakeSynchronizationContext.Execute(tcs.SetCanceled);
	}

	/// <summary>
	/// Attempts to transition the underlying <see cref="Task"/> into the
	/// <see cref="TaskStatus.Canceled"/> state.
	/// The awaiting code is executed asynchronously so it won't block the caller of this method.
	/// </summary>
	/// <param name="tcs"></param>
	/// <returns>True if the operation was successful; otherwise, false.</returns>
	public static bool TrySetCanceledAsync(this TaskCompletionSource tcs)
	{
		return FakeSynchronizationContext.Execute(tcs.TrySetCanceled);
	}

	#region FakeSynchronizationContext class

	// Source: https://stackoverflow.com/a/21851153
	private class FakeSynchronizationContext : SynchronizationContext
	{
		private static readonly ThreadLocal<FakeSynchronizationContext> context =
			new(() => new FakeSynchronizationContext());

		private FakeSynchronizationContext()
		{
		}

		public static FakeSynchronizationContext Instance => context.Value!;

		public static void Execute(Action action)
		{
			var savedContext = SynchronizationContext.Current;
			SynchronizationContext.SetSynchronizationContext(FakeSynchronizationContext.Instance);
			try
			{
				action();
			}
			finally
			{
				SynchronizationContext.SetSynchronizationContext(savedContext);
			}
		}

		public static TResult Execute<TResult>(Func<TResult> action)
		{
			var savedContext = SynchronizationContext.Current;
			SynchronizationContext.SetSynchronizationContext(FakeSynchronizationContext.Instance);
			try
			{
				return action();
			}
			finally
			{
				SynchronizationContext.SetSynchronizationContext(savedContext);
			}
		}

		#region SynchronizationContext methods

		public override SynchronizationContext CreateCopy()
		{
			return this;
		}

		public override void OperationStarted()
		{
			throw new NotImplementedException("OperationStarted");
		}

		public override void OperationCompleted()
		{
			throw new NotImplementedException("OperationCompleted");
		}

		public override void Post(SendOrPostCallback d, object? state)
		{
			throw new NotImplementedException("Post");
		}

		public override void Send(SendOrPostCallback d, object? state)
		{
			throw new NotImplementedException("Send");
		}

		#endregion SynchronizationContext methods
	}

	#endregion FakeSynchronizationContext class
}
