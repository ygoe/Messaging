using Unclassified.Messaging.Rmp.Util;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Rmp.Util;

/// <summary>
/// Tests which users the lock lets in for their state, and in which order it switches states.
/// </summary>
/// <remarks>
/// A waiter that the lock does not let in stays pending, because only a call that leaves the lock
/// can release it, so its state can be checked right after that call.
/// </remarks>
[TestClass]
public sealed class MultiStateLockShould
{
	public TestContext TestContext { get; set; }

	/// <summary>
	/// Checks that any number of users enter the lock for the same state.
	/// </summary>
	[TestMethod]
	public async Task LetInUsersOfSameState()
	{
		using var multiStateLock = new MultiStateLock();
		await multiStateLock.WaitAsync(1, TestContext.CancellationToken);

		var secondEnter = multiStateLock.WaitAsync(1, TestContext.CancellationToken);

		await secondEnter.WaitAsync(WaitLimit, TestContext.CancellationToken);
	}

	/// <summary>
	/// Checks that a user of another state waits until every user of the current state has left.
	/// </summary>
	[TestMethod]
	public async Task LetInOtherStateWhenLastUserHasLeft()
	{
		using var multiStateLock = new MultiStateLock();
		await multiStateLock.WaitAsync(1, TestContext.CancellationToken);
		await multiStateLock.WaitAsync(1, TestContext.CancellationToken);
		var otherEnter = multiStateLock.WaitAsync(2, TestContext.CancellationToken);

		await multiStateLock.LeaveAsync();
		bool isEnteredBeforeLastLeave = otherEnter.IsCompleted;
		await multiStateLock.LeaveAsync();
		await otherEnter.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.IsFalse(isEnteredBeforeLastLeave);
	}

	/// <summary>
	/// Checks that a new user of the current state waits while a user of a higher state waits.
	/// </summary>
	[TestMethod]
	public async Task HoldBackCurrentStateWhileHigherStateWaits()
	{
		using var multiStateLock = new MultiStateLock();
		await multiStateLock.WaitAsync(1, TestContext.CancellationToken);
		var higherEnter = multiStateLock.WaitAsync(2, TestContext.CancellationToken);

		var currentEnter = multiStateLock.WaitAsync(1, TestContext.CancellationToken);
		bool isCurrentEnteredBeforeLeave = currentEnter.IsCompleted;
		await multiStateLock.LeaveAsync();
		await higherEnter.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.IsFalse(isCurrentEnteredBeforeLeave);
		Assert.IsFalse(currentEnter.IsCompleted);
	}

	/// <summary>
	/// Checks that the lock switches to the highest waiting state when the last user leaves, and
	/// to the next lower one after that.
	/// </summary>
	[TestMethod]
	public async Task SwitchToHighestWaitingStateFirst()
	{
		using var multiStateLock = new MultiStateLock();
		await multiStateLock.WaitAsync(3, TestContext.CancellationToken);
		var lowEnter = multiStateLock.WaitAsync(1, TestContext.CancellationToken);
		var highEnter = multiStateLock.WaitAsync(2, TestContext.CancellationToken);

		await multiStateLock.LeaveAsync();
		await highEnter.WaitAsync(WaitLimit, TestContext.CancellationToken);
		bool isLowEnteredWithHigh = lowEnter.IsCompleted;
		await multiStateLock.LeaveAsync();
		await lowEnter.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.IsFalse(isLowEnteredWithHigh);
	}

	/// <summary>
	/// Checks that a cancelled wait for a higher state does not keep the waiters of a lower state
	/// out when the last user leaves.
	/// </summary>
	[TestMethod]
	public async Task LetInLowerStateWhenHigherWaitIsCancelled()
	{
		using var multiStateLock = new MultiStateLock();
		using var highWaitCts = new CancellationTokenSource();
		await multiStateLock.WaitAsync(3, TestContext.CancellationToken);
		var lowEnter = multiStateLock.WaitAsync(1, TestContext.CancellationToken);
		var highEnter = multiStateLock.WaitAsync(2, highWaitCts.Token);
		highWaitCts.Cancel();
		await Task.WhenAny(highEnter).WaitAsync(WaitLimit, TestContext.CancellationToken);

		await multiStateLock.LeaveAsync();

		await lowEnter.WaitAsync(WaitLimit, TestContext.CancellationToken);
	}

	/// <summary>
	/// Checks that a wait for a higher state that is cancelled after the lock has switched to that
	/// state does not keep the waiters of a lower state out.
	/// </summary>
	[TestMethod]
	public async Task LetInLowerStateWhenSignalledHigherWaitIsCancelled()
	{
		using var multiStateLock = new MultiStateLock();
		using var highWaitCts = new CancellationTokenSource();
		await multiStateLock.WaitAsync(3, TestContext.CancellationToken);
		var lowEnter = multiStateLock.WaitAsync(1, TestContext.CancellationToken);
		var highEnter = multiStateLock.WaitAsync(2, highWaitCts.Token);
		multiStateLock.StateSwitchedCallback = state =>
		{
			if (state == 2)
				highWaitCts.Cancel();
		};

		await multiStateLock.LeaveAsync();

		await lowEnter.WaitAsync(WaitLimit, TestContext.CancellationToken);
		await Task.WhenAny(highEnter).WaitAsync(WaitLimit, TestContext.CancellationToken);
		Assert.IsTrue(highEnter.IsCanceled);
	}
}
