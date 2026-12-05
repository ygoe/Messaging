using Unclassified.Messaging.Rmp.Util;

namespace Unclassified.Messaging.UnitTests.Rmp.Util;

/// <summary>
/// Tests the calls that the lock rejects.
/// </summary>
[TestClass]
public sealed class MultiStateLockShouldFailTo
{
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
			() => multiStateLock.WaitAsync(state));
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
