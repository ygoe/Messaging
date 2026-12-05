using Unclassified.Messaging.Rmp.Util;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Rmp.Util;

/// <summary>
/// Tests how the event releases its waiter and resets itself.
/// </summary>
[TestClass]
public sealed class AsyncAutoResetEventSingleShould
{
	public TestContext TestContext { get; set; }

	/// <summary>
	/// Checks that a wait on a set event completes at once and resets the event, so that the next
	/// wait waits.
	/// </summary>
	[TestMethod]
	public void ResetWhenWaitCompletes()
	{
		var autoResetEvent = new AsyncAutoResetEventSingle(initialState: true);

		var firstWait = autoResetEvent.WaitAsync(CancellationToken.None);
		var secondWait = autoResetEvent.WaitAsync(CancellationToken.None);

		Assert.IsTrue(firstWait.IsCompletedSuccessfully);
		Assert.IsFalse(secondWait.IsCompleted);
	}

	/// <summary>
	/// Checks that setting the event completes the waiting wait.
	/// </summary>
	[TestMethod]
	public async Task CompleteWaitWhenSet()
	{
		var autoResetEvent = new AsyncAutoResetEventSingle();
		var wait = autoResetEvent.WaitAsync(CancellationToken.None);

		autoResetEvent.Set();

		await wait.WaitAsync(WaitLimit, TestContext.CancellationToken);
	}

	/// <summary>
	/// Checks that setting the event twice before a wait releases only one wait.
	/// </summary>
	[TestMethod]
	public void ReleaseOneWaitWhenSetTwice()
	{
		var autoResetEvent = new AsyncAutoResetEventSingle();
		autoResetEvent.Set();
		autoResetEvent.Set();

		var firstWait = autoResetEvent.WaitAsync(CancellationToken.None);
		var secondWait = autoResetEvent.WaitAsync(CancellationToken.None);

		Assert.IsTrue(firstWait.IsCompletedSuccessfully);
		Assert.IsFalse(secondWait.IsCompleted);
	}

	/// <summary>
	/// Checks that a wait on a set event completes even if its cancellation token is cancelled.
	/// </summary>
	[TestMethod]
	public void CompleteWaitOnSetEventDespiteCancellation()
	{
		var autoResetEvent = new AsyncAutoResetEventSingle(initialState: true);

		var wait = autoResetEvent.WaitAsync(new CancellationToken(canceled: true));

		Assert.IsTrue(wait.IsCompletedSuccessfully);
	}

	/// <summary>
	/// Checks that a cancelled wait leaves a later signal to the next wait.
	/// </summary>
	[TestMethod]
	public async Task KeepSignalForNextWaitAfterCancelledWait()
	{
		var autoResetEvent = new AsyncAutoResetEventSingle();
		using var waitCts = new CancellationTokenSource();
		var cancelledWait = autoResetEvent.WaitAsync(waitCts.Token);
		waitCts.Cancel();
		await Task.WhenAny(cancelledWait).WaitAsync(WaitLimit, TestContext.CancellationToken);

		autoResetEvent.Set();
		var nextWait = autoResetEvent.WaitAsync(CancellationToken.None);

		Assert.IsTrue(nextWait.IsCompletedSuccessfully);
	}
}
