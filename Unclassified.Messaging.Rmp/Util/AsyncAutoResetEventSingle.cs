namespace Unclassified.Messaging.Rmp.Util;

// Minimal required code collected from:
// https://github.com/StephenCleary/AsyncEx/blob/master/src/Nito.AsyncEx.Coordination/AsyncAutoResetEvent.cs

/// <summary>
/// An async-compatible <see cref="AutoResetEvent"/> that only supports a single waiter at any time.
/// </summary>
internal sealed class AsyncAutoResetEventSingle
{
	private readonly DefaultAsyncWaitQueue queue = new();
	private readonly object mutex = new();
	private bool set;

	/// <summary>
	/// Initializes a new instance of the <see cref="AsyncAutoResetEventSingle"/> class with a value
	/// indicating whether to set the initial state to signaled.
	/// </summary>
	/// <param name="initialState">true to set the initial state to signaled; false to set the
	///   initial state to non-signaled.</param>
	public AsyncAutoResetEventSingle(bool initialState = false)
	{
		set = initialState;
	}

	/// <summary>
	/// Asynchronously waits for this event to be set. If the event is set, this method will
	/// auto-reset it and return immediately, even if the cancellation token is already signalled.
	/// If the wait is canceled, then it will not auto-reset this event.
	/// </summary>
	/// <param name="cancellationToken">The cancellation token used to cancel this wait.</param>
	public Task WaitAsync(CancellationToken cancellationToken)
	{
		lock (mutex)
		{
			if (set)
			{
				set = false;
				return Task.CompletedTask;
			}
			else
			{
				return queue.Enqueue(mutex, cancellationToken);
			}
		}
	}

	/// <summary>
	/// Sets the event, atomically completing a task returned by <see cref="WaitAsync"/>. If the
	/// event is already set, this method does nothing.
	/// </summary>
	public void Set()
	{
		lock (mutex)
		{
			if (queue.IsEmpty)
				set = true;
			else
				queue.Dequeue();
		}
	}

	private sealed class DefaultAsyncWaitQueue
	{
		private TaskCompletionSource? tcs;

		public bool IsEmpty => tcs == null;

		public Task Enqueue(object mutex, CancellationToken token)
		{
			if (token.IsCancellationRequested)
				return Task.FromCanceled(token);

			var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
			this.tcs = tcs;
			var ret = tcs.Task;
			if (!token.CanBeCanceled)
				return ret;

			var registration = token.Register(() =>
			{
				lock (mutex)
				{
					TryCancel(ret, token);
				}
			}, useSynchronizationContext: false);
			ret.ContinueWith(
				_ => registration.Dispose(),
				CancellationToken.None,
				TaskContinuationOptions.ExecuteSynchronously,
				TaskScheduler.Default);
			return ret;
		}

		public void Dequeue()
		{
			tcs!.TrySetResult();
			tcs = null;
		}

		private void TryCancel(Task task, CancellationToken cancellationToken)
		{
			if (tcs?.Task == task)
			{
				tcs.TrySetCanceled(cancellationToken);
				tcs = null;
			}
		}
	}
}
