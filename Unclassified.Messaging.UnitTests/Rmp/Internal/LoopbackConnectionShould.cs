using System.Text;
using Unclassified.Messaging.Rmp.Internal;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Rmp.Internal;

/// <summary>
/// Tests how the two ends of the connection pass data to each other and end when it is closed.
/// </summary>
[TestClass]
public sealed class LoopbackConnectionShould
{
	public TestContext TestContext { get; set; }

	/// <summary>
	/// Checks that the data that one end sends is read at the other end.
	/// </summary>
	[TestMethod]
	[DataRow(true)]
	[DataRow(false)]
	public async Task PassSentDataToOtherEnd(bool isSentByClientEnd)
	{
		var clientEnd = new LoopbackConnection();
		var sender = isSentByClientEnd ? clientEnd : clientEnd.OtherEnd;

		await Send(sender, "abc");
		string received = await Read(sender.OtherEnd, 10);

		Assert.AreEqual("abc", received);
	}

	/// <summary>
	/// Checks that data that does not fit in the read buffer is read by the next read.
	/// </summary>
	[TestMethod]
	public async Task ReadRestOfDataWithNextRead()
	{
		var clientEnd = new LoopbackConnection();
		await Send(clientEnd, "abcde");

		string first = await Read(clientEnd.OtherEnd, 3);
		string second = await Read(clientEnd.OtherEnd, 3);

		Assert.AreEqual("abc|de", $"{first}|{second}");
	}

	/// <summary>
	/// Checks that a send waits until the other end has read the data of the previous send.
	/// </summary>
	[TestMethod]
	public async Task HoldSendUntilOtherEndHasReadPreviousData()
	{
		var clientEnd = new LoopbackConnection();
		await Send(clientEnd, "abc");

		var secondSend = Send(clientEnd, "def");
		bool isSentBeforeRead = secondSend.IsCompleted;
		await Read(clientEnd.OtherEnd, 10);
		await secondSend.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.IsFalse(isSentBeforeRead);
		Assert.AreEqual("def", await Read(clientEnd.OtherEnd, 10));
	}

	/// <summary>
	/// Checks that a read at either end ends without data when one end closes the connection.
	/// </summary>
	[TestMethod]
	public async Task EndReadOfBothEndsWhenClosed()
	{
		var clientEnd = new LoopbackConnection();
		byte[] buffer = new byte[10];
		var clientRead = clientEnd.Read(buffer, CancellationToken.None);
		var routerRead = clientEnd.OtherEnd.Read(buffer, CancellationToken.None);

		clientEnd.Close();

		Assert.AreEqual(0, await clientRead.WaitAsync(WaitLimit, TestContext.CancellationToken));
		Assert.AreEqual(0, await routerRead.WaitAsync(WaitLimit, TestContext.CancellationToken));
	}

	internal static Task Send(LoopbackConnection connection, string text) =>
		connection.SendMessage(Encoding.UTF8.GetBytes(text), CancellationToken.None);

	private static async Task<string> Read(LoopbackConnection connection, int bufferSize)
	{
		byte[] buffer = new byte[bufferSize];
		int length = await connection.Read(buffer, CancellationToken.None).WaitAsync(WaitLimit);
		return Encoding.UTF8.GetString(buffer, 0, length);
	}
}
