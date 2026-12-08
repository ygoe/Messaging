namespace Unclassified.Messaging.Rmp.Util;

/// <summary>
/// Implements a lock that lets in an arbitrary number of users for the same state.
/// States are prioritized by their value, with a higher priority for higher state values.
/// If one user wants to enter a higher-priority state, no more users are accepted in and the
/// current state is switched when all users have left.
/// </summary>
public class MultiStateLock : IDisposable
{
	private readonly SemaphoreSlim mutex = new(1, 1);
	private readonly SortedDictionary<int, HashSet<TaskCompletionSource>> waitersByState = [];

	private int currentState;
	private int enteredCount;

	/// <summary>
	/// Gets or sets a callback for tests that is called with the new state when the lock has
	/// switched to the highest awaited state, before its waiters enter.
	/// </summary>
	/// <remarks>
	/// The callback runs while the mutex is held, after the waiters were removed from the waiting
	/// list and before their wait completes. A wait that is cancelled in the callback ends like one
	/// that is cancelled after <see cref="LeaveAsync"/> has signalled it but before the thread pool
	/// has run its continuation; a cancellation after the signal could not force that order.
	/// </remarks>
	internal Action<int>? StateSwitchedCallback { get; set; }

	private bool IsInState(int state) => currentState == state;

	private bool IsEntered => enteredCount > 0;

	private bool IsAnyWaitingForHigherState(int state) =>
		waitersByState.Count > 0 && waitersByState.Keys.Last() > state;

	/// <summary>
	/// Enters a state. Completes when the state is switched and the caller may enter.
	/// </summary>
	/// <param name="state">The state to switch to.</param>
	/// <param name="cancellationToken">When cancelled, the caller no longer waits to enter. A
	///   caller that may enter at once enters even if the token is cancelled.</param>
	public async Task WaitAsync(int state, CancellationToken cancellationToken = default)
	{
		ArgumentOutOfRangeException.ThrowIfNegativeOrZero(state);

		while (true)
		{
			// Not cancellable: the mutex is only held briefly, and a waiter that was signalled
			// comes here again and must not leave without CancelWait
#pragma warning disable CA2016   // Forward the 'CancellationToken' parameter to methods
			await mutex.WaitAsync().ConfigureAwait(false);
#pragma warning restore CA2016   // Forward the 'CancellationToken' parameter to methods
			TaskCompletionSource? tcs = null;
			try
			{
				// Allowed to enter immediately if either:
				// - We're already in the requested state and nobody is waiting for a higher state; OR
				// - Nobody is in the lock and nobody is waiting for a higher state (we switch directly)
				if (IsInState(state) && !IsAnyWaitingForHigherState(state) ||
					!IsInState(state) && !IsEntered && !IsAnyWaitingForHigherState(state))
				{
					// If nobody is in and the state differs, switch to it
					currentState = state;
					enteredCount++;
					return;
				}

				// Otherwise we must wait. Create an awaitable and add it for this state.
				tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
				if (!waitersByState.TryGetValue(state, out var waiters))
				{
					waiters = [];
					waitersByState[state] = waiters;
				}
				waiters.Add(tcs);
			}
			finally
			{
				mutex.Release();
			}

			// Await outside the mutex. When signalled, we loop and attempt to enter again.
			try
			{
				await tcs!.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
			}
			catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
			{
				await CancelWait(state, tcs!).ConfigureAwait(false);
				throw;
			}
			// After being signalled, loop will re-acquire mutex and re-check conditions and enter.
		}
	}

	/// <summary>
	/// Removes the waiter of a cancelled wait, and lets in the waiters of the highest awaited
	/// state if nobody is in the lock.
	/// </summary>
	/// <remarks>
	/// <see cref="LeaveAsync"/> may have signalled the waiter already and switched the lock to its
	/// state. The waiter then no longer enters, so the lock must switch on without it, or the
	/// waiters of the other states would wait forever.
	/// </remarks>
	private async Task CancelWait(int state, TaskCompletionSource tcs)
	{
		await mutex.WaitAsync().ConfigureAwait(false);
		try
		{
			if (waitersByState.TryGetValue(state, out var waiters) &&
				waiters.Remove(tcs) &&
				waiters.Count == 0)
			{
				waitersByState.Remove(state);
			}
			if (!IsEntered)
				SwitchToHighestAwaitedState();
		}
		finally
		{
			mutex.Release();
		}
	}

	/// <summary>
	/// Leaves the entered state.
	/// </summary>
	public async Task LeaveAsync()
	{
		await mutex.WaitAsync().ConfigureAwait(false);
		try
		{
			if (!IsEntered)
				throw new InvalidOperationException("Cannot leave the state that wasn't entered.");

			// Leave the current state
			enteredCount--;

			if (!IsEntered)
			{
				// Nobody is in the lock anymore
				SwitchToHighestAwaitedState();
			}
		}
		finally
		{
			mutex.Release();
		}
	}

	/// <summary>
	/// Switches to the highest awaited state and signals its waiters. Must be called while
	/// holding the mutex and while nobody is in the lock.
	/// </summary>
	private void SwitchToHighestAwaitedState()
	{
		if (waitersByState.Count == 0)
			return;

		int highestAwaitedState = waitersByState.Keys.Last();
		var waiters = waitersByState[highestAwaitedState];
		waitersByState.Remove(highestAwaitedState);

		currentState = highestAwaitedState;
		StateSwitchedCallback?.Invoke(highestAwaitedState);

		// Complete all waiters for that state (they will re-acquire the mutex and increment
		// enteredCount)
		foreach (var tcs in waiters)
		{
			// Complete outside of the mutex would be fine too, but SetResult is safe here
			// because continuations are RunContinuationsAsynchronously.
			tcs.SetResult();
		}
	}

	/// <inheritdoc/>
	public void Dispose()
	{
		mutex.Dispose();

		GC.SuppressFinalize(this);
	}
}
