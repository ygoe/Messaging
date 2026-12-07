using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Infrastructure;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Infrastructure;

public sealed partial class MessagingCoreShould
{
	/// <summary>
	/// Checks that a connection beyond the total limit is closed, unless it bypasses the limits.
	/// </summary>
	[TestMethod]
	[DataRow(false, true)]
	[DataRow(true, false)]
	public async Task LimitTotalConnections(bool isSecondBypassingLimits, bool isSecondClosed)
	{
		var core = CreateCore(
			new RecordingSerializerFactory(null),
			options: new MessagingOptions { MaxTotalConnections = 1, SendBufferMaxSize = 0 });
		var first = new TestConnection("client.1");
		var second = new TestConnection("client.2", isSecondBypassingLimits);
		var firstTask = core.RunServerConnection(first);
		await first.WaitingForData.WaitAsync(WaitLimit, TestContext.CancellationToken);

		var secondTask = core.RunServerConnection(second);
		await Task.WhenAny(secondTask, second.WaitingForData).WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual(isSecondClosed, second.Closed.IsCompleted);
		Assert.IsFalse(first.Closed.IsCompleted);
		first.Close();
		second.Close();
		await Task.WhenAll(firstTask, secondTask).WaitAsync(WaitLimit, TestContext.CancellationToken);
	}

	/// <summary>
	/// Checks that a connection beyond the limit for its address is closed, and that connections
	/// from other addresses are not affected by it.
	/// </summary>
	[TestMethod]
	[DataRow("client.1", true)]
	[DataRow("client.2", false)]
	public async Task LimitConnectionsPerClientAddress(string secondAddress, bool isSecondClosed)
	{
		var core = CreateCore(
			new RecordingSerializerFactory(null),
			options: new MessagingOptions { MaxConnectionsPerClient = 1, SendBufferMaxSize = 0 });
		var first = new TestConnection("client.1");
		var second = new TestConnection(secondAddress);
		var firstTask = core.RunServerConnection(first);
		await first.WaitingForData.WaitAsync(WaitLimit, TestContext.CancellationToken);

		var secondTask = core.RunServerConnection(second);
		await Task.WhenAny(secondTask, second.WaitingForData).WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual(isSecondClosed, second.Closed.IsCompleted);
		Assert.IsFalse(first.Closed.IsCompleted);
		first.Close();
		second.Close();
		await Task.WhenAll(firstTask, secondTask).WaitAsync(WaitLimit, TestContext.CancellationToken);
	}

	/// <summary>
	/// Checks that the connection is closed when the received data of an incomplete message
	/// exceeds the maximum receive size.
	/// </summary>
	[TestMethod]
	[DataRow(10, false)]
	[DataRow(11, true)]
	public async Task LimitReceivedMessageSize(int length, bool isClosed)
	{
		var core = CreateCore(
			new RecordingSerializerFactory(null, CreateJsonSerializer()),
			options: new MessagingOptions { MaxReceiveSize = 10, SendBufferMaxSize = 0 });
		var connection = new TestConnection();
		var connectionTask = core.RunServerConnection(connection);
		await connection.WaitingForData.WaitAsync(WaitLimit, TestContext.CancellationToken);

		var processed = connection.Deliver("{" + new string('1', length - 1));
		await Task.WhenAny(connectionTask, processed).WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual(isClosed, connection.Closed.IsCompleted);
		connection.Close();
		await connectionTask.WaitAsync(WaitLimit, TestContext.CancellationToken);
	}

	/// <summary>
	/// Checks that the connection is closed as soon as a length prefix announces a message that
	/// exceeds the maximum receive size, before its content has arrived.
	/// </summary>
	[TestMethod]
	[DataRow(10, false)]
	[DataRow(11, true)]
	public async Task LimitAnnouncedMessageSize(int length, bool isClosed)
	{
		var core = CreateCore(
			new RecordingSerializerFactory(null, CreateJsonSerializer(JsonMessageFraming.LengthPrefix)),
			options: new MessagingOptions { MaxReceiveSize = 10, SendBufferMaxSize = 0 });
		var connection = new TestConnection();
		var connectionTask = core.RunServerConnection(connection);
		await connection.WaitingForData.WaitAsync(WaitLimit, TestContext.CancellationToken);

		var processed = connection.Deliver([0, 0, 0, (byte)(length - 4)]);
		await Task.WhenAny(connectionTask, processed).WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual(isClosed, connection.Closed.IsCompleted);
		connection.Close();
		await connectionTask.WaitAsync(WaitLimit, TestContext.CancellationToken);
	}
}
