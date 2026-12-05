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

	private bool IsInState(int state) => currentState == state;

	private bool IsEntered => enteredCount > 0;

	private bool IsAnyWaitingForHigherState(int state) =>
		waitersByState.Count > 0 && waitersByState.Keys.Last() > state;

	/// <summary>
	/// Enters a state. Completes when the state is switched and the caller may enter.
	/// </summary>
	/// <param name="state">The state to switch to.</param>
	public async Task WaitAsync(int state)
	{
		ArgumentOutOfRangeException.ThrowIfNegativeOrZero(state);

		while (true)
		{
			await mutex.WaitAsync().ConfigureAwait(false);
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
			await tcs!.Task.ConfigureAwait(false);
			// After being signalled, loop will re-acquire mutex and re-check conditions and enter.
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

			if (!IsEntered && waitersByState.Count > 0)
			{
				// Nobody is in the lock anymore. Switch to the highest awaited state.
				int highestAwaitedState = waitersByState.Keys.Last();
				var waiters = waitersByState[highestAwaitedState];
				waitersByState.Remove(highestAwaitedState);

				currentState = highestAwaitedState;

				// Complete all waiters for that state (they will re-acquire the mutex and increment
				// enteredCount)
				foreach (var tcs in waiters)
				{
					// Complete outside of the mutex would be fine too, but SetResult is safe here
					// because continuations are RunContinuationsAsynchronously.
					tcs.SetResult();
				}
			}
		}
		finally
		{
			mutex.Release();
		}
	}

	/// <inheritdoc/>
	public void Dispose()
	{
		mutex.Dispose();

		GC.SuppressFinalize(this);
	}
}
