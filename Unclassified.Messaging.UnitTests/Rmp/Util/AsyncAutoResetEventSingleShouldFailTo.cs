using Unclassified.Messaging.Rmp.Util;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Rmp.Util;

/// <summary>
/// Tests the waits that the event does not complete.
/// </summary>
[TestClass]
public sealed class AsyncAutoResetEventSingleShouldFailTo
{
	/// <summary>
	/// Checks that a wait whose token is cancelled before the event is set is cancelled.
	/// </summary>
	[TestMethod]
	[DataRow(true)]
	[DataRow(false)]
	public async Task WaitWhenCancelled(bool isCancelledBeforeWait)
	{
		var autoResetEvent = new AsyncAutoResetEventSingle();
		using var waitCts = new CancellationTokenSource();
		if (isCancelledBeforeWait)
			waitCts.Cancel();

		var wait = autoResetEvent.WaitAsync(waitCts.Token);
		waitCts.Cancel();

		await Assert.ThrowsExactlyAsync<TaskCanceledException>(() => wait.WaitAsync(WaitLimit));
	}
}
