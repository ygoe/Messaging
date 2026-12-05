using Unclassified.Messaging.Rmp.Util;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Rmp.Util;

/// <summary>
/// Tests the calls that the lock rejects.
/// </summary>
[TestClass]
public sealed class MultiStateLockShouldFailTo
{
	public TestContext TestContext { get; set; }

	/// <summary>
	/// Checks that a state that is not positive is rejected.
	/// </summary>
	[TestMethod]
	[DataRow(0)]
	[DataRow(-1)]
	public async Task EnterNonPositiveState(int state)
	{
		using var multiStateLock = new MultiStateLock();

		await Assert.ThrowsExactlyAsync<ArgumentOutOfRangeException>(
			() => multiStateLock.WaitAsync(state, TestContext.CancellationToken));
	}

	/// <summary>
	/// Checks that a wait to enter ends with a cancellation when its token is cancelled.
	/// </summary>
	[TestMethod]
	public async Task EnterWhenCancelled()
	{
		using var multiStateLock = new MultiStateLock();
		using var waitCts = new CancellationTokenSource();
		await multiStateLock.WaitAsync(1, TestContext.CancellationToken);
		var otherEnter = multiStateLock.WaitAsync(2, waitCts.Token);

		waitCts.Cancel();

		var ex = await Assert.ThrowsAsync<OperationCanceledException>(
			() => otherEnter.WaitAsync(WaitLimit, TestContext.CancellationToken));
		Assert.AreEqual(waitCts.Token, ex.CancellationToken);
	}

	/// <summary>
	/// Checks that leaving a lock that nobody has entered is rejected.
	/// </summary>
	[TestMethod]
	public async Task LeaveWithoutEntering()
	{
		using var multiStateLock = new MultiStateLock();

		var ex = await Assert.ThrowsExactlyAsync<InvalidOperationException>(
			() => multiStateLock.LeaveAsync());

		Assert.AreEqual("Cannot leave the state that wasn't entered.", ex.Message);
	}
}
