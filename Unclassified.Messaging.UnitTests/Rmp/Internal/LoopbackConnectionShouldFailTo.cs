using Unclassified.Messaging.Rmp.Internal;
using static Unclassified.Messaging.UnitTests.Rmp.Internal.LoopbackConnectionShould;

namespace Unclassified.Messaging.UnitTests.Rmp.Internal;

/// <summary>
/// Tests the sends that the connection cannot complete.
/// </summary>
[TestClass]
public sealed class LoopbackConnectionShouldFailTo
{
	/// <summary>
	/// Checks that a send at either end fails once the connection is closed.
	/// </summary>
	[TestMethod]
	[DataRow(true)]
	[DataRow(false)]
	public async Task SendWhenClosed(bool isSentByClientEnd)
	{
		var clientEnd = new LoopbackConnection();
		clientEnd.Close();

		var ex = await Assert.ThrowsExactlyAsync<InvalidOperationException>(
			() => Send(isSentByClientEnd ? clientEnd : clientEnd.OtherEnd, "abc"));

		Assert.AreEqual("The connection has been closed.", ex.Message);
	}
}
