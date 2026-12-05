using System.Text;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Infrastructure;

namespace Unclassified.Messaging.UnitTests.Implementations;

/// <summary>
/// Tests how the connection collects messages and sends them over its base connection.
/// </summary>
/// <remarks>
/// Unless a test is about the wait time, the buffer waits far longer than a test runs, so that
/// only the size limit and explicit flushes send data.
/// </remarks>
[TestClass]
public sealed class BufferedConnectionShould
{
	private const int MaxSize = 10;

	/// <summary>
	/// Checks that buffered messages are sent together in one call when the buffer is flushed.
	/// </summary>
	[TestMethod]
	public async Task SendBufferedMessagesTogetherOnFlush()
	{
		var baseConnection = new TestConnection();
		var connection = CreateConnection(baseConnection);
		await Send(connection, "ab");
		await Send(connection, "cd");

		await connection.Flush(CancellationToken.None);

		Assert.AreSequenceEqual(["abcd"], baseConnection.TakeSentTexts());
	}

	/// <summary>
	/// Checks that a buffered message is sent without a flush when the wait time has elapsed.
	/// </summary>
	[TestMethod]
	public async Task SendBufferedMessageAfterWaitTime()
	{
		var baseConnection = new TestConnection();
		var connection = CreateConnection(baseConnection, waitMs: 50);

		await Send(connection, "ab");

		Assert.AreEqual("ab", await baseConnection.ReadSentText());
	}

	/// <summary>
	/// Checks that the buffered data is sent first when a message does not fit in the buffer, and
	/// the message is buffered.
	/// </summary>
	[TestMethod]
	public async Task SendBufferBeforeMessageThatDoesNotFit()
	{
		var baseConnection = new TestConnection();
		var connection = CreateConnection(baseConnection);
		await Send(connection, "12345678");

		await Send(connection, "abcd");
		var sentBeforeFlush = baseConnection.TakeSentTexts();
		await connection.Flush(CancellationToken.None);

		Assert.AreSequenceEqual(["12345678"], sentBeforeFlush);
		Assert.AreSequenceEqual(["abcd"], baseConnection.TakeSentTexts());
	}

	/// <summary>
	/// Checks that a message that is larger than the buffer is sent at once, after the buffered
	/// data.
	/// </summary>
	[TestMethod]
	public async Task SendOversizedMessageAtOnceAfterBuffer()
	{
		var baseConnection = new TestConnection();
		var connection = CreateConnection(baseConnection);
		await Send(connection, "abc");

		await Send(connection, "0123456789x");

		Assert.AreSequenceEqual(["abc", "0123456789x"], baseConnection.TakeSentTexts());
	}

	/// <summary>
	/// Checks that buffered data is not sent once the connection is closed.
	/// </summary>
	[TestMethod]
	public async Task DiscardBufferedDataWhenClosed()
	{
		var baseConnection = new TestConnection();
		var connection = CreateConnection(baseConnection);
		await Send(connection, "ab");

		connection.Close();
		await connection.Flush(CancellationToken.None);

		Assert.IsEmpty(baseConnection.TakeSentTexts());
	}

	private static BufferedConnection CreateConnection(
		TestConnection baseConnection,
		int waitMs = 600_000)
	{
		var options = new MessagingOptions
		{
			SendBufferWaitMs = waitMs,
			SendBufferMaxWaitMs = 600_000,
			SendBufferMaxSize = MaxSize
		};
		return new BufferedConnection(baseConnection, options, null);
	}

	private static Task Send(BufferedConnection connection, string text) =>
		connection.SendMessage(Encoding.UTF8.GetBytes(text), CancellationToken.None);
}
