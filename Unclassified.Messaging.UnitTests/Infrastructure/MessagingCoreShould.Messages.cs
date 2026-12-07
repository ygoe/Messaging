using System.Text.Json.Nodes;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Infrastructure;

public sealed partial class MessagingCoreShould
{
	private const string UnparsableMessage = """{"id":"text"}""";

	/// <summary>
	/// Checks that a message that cannot be parsed is answered with a parse error, which is
	/// serialized with the negotiated serialization type.
	/// </summary>
	/// <remarks>
	/// The send buffer is on, as by default, so the error response must be flushed before the
	/// connection is closed.
	/// </remarks>
	[TestMethod]
	public async Task AnswerUnparsableMessageWithParseError()
	{
		var connection = new TestConnection();
		var serializerFactory = new RecordingSerializerFactory(
			new CompletedHandshakeSerializer(),
			CreateJsonSerializer());
		var core = CreateCore(serializerFactory);
		var connectionTask = core.RunServerConnection(connection);

		_ = connection.Deliver(UnparsableMessage);
		string response = await connection.ReadSentText();
		await connectionTask.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual("parseError", (string?)JsonNode.Parse(response)!["error"]);
		Assert.AreSequenceEqual(
			[ScriptedHandshakeSerializer.SerializationType],
			serializerFactory.RequestedTypes);
	}

	/// <summary>
	/// Checks that a length prefix that announces a negative length is answered with a parse error
	/// and closes the connection.
	/// </summary>
	[TestMethod]
	public async Task AnswerNegativeMessageLengthWithParseError()
	{
		var connection = new TestConnection();
		var core = CreateCore(
			new RecordingSerializerFactory(null, CreateJsonSerializer(JsonMessageFraming.LengthPrefix)));
		var connectionTask = core.RunServerConnection(connection);

		_ = connection.Deliver([0xff, 0xff, 0xff, 0xfe, (byte)'{', (byte)'}']);
		string response = await connection.ReadSentText();
		await connectionTask.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual("parseError", (string?)JsonNode.Parse(response[4..])!["error"]);
		Assert.IsTrue(connection.Closed.IsCompleted);
	}

	/// <summary>
	/// Checks that the connection is closed after a message that cannot be parsed.
	/// </summary>
	[TestMethod]
	public async Task CloseConnectionAfterUnparsableMessage()
	{
		var connection = new TestConnection();
		var core = CreateCore(new RecordingSerializerFactory(null, CreateJsonSerializer()));
		var connectionTask = core.RunServerConnection(connection);

		_ = connection.Deliver(UnparsableMessage);
		await connectionTask.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.IsTrue(connection.Closed.IsCompleted);
	}

	/// <summary>
	/// Checks that a request whose wait for the response is cancelled no longer awaits that
	/// response.
	/// </summary>
	[TestMethod]
	public async Task ForgetAwaitedResponseWhenWaitIsCancelled()
	{
		var connection = new TestConnection();
		var core = CreateCore(
			new RecordingSerializerFactory(null, CreateJsonSerializer()),
			options: new MessagingOptions { SendBufferMaxSize = 0 });
		var connectionTask = core.RunServerConnection(connection);
		var clientContext = core.ServerClients[connection];
		using var responseCts = new CancellationTokenSource();
		var request = new RmpMessage { Action = RmpMessage.Actions.Ping };

		var sendTask = core.SendWithResponse(request, connection, responseCts.Token);
		responseCts.Cancel();
		await Task.WhenAny(sendTask).WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.IsEmpty(clientContext.AwaitedResponses);
		connection.Close();
		await connectionTask.WaitAsync(WaitLimit, TestContext.CancellationToken);
	}

	/// <summary>
	/// Checks that a response that is not awaited is answered with nothing, so that a pending
	/// request of the other side with the same ID stays pending.
	/// </summary>
	/// <remarks>
	/// Each side numbers its own requests, so the other side's request with the same ID is
	/// unrelated. Whatever the receiver sends is passed on to the other side.
	/// </remarks>
	[TestMethod]
	[DataRow(false, DisplayName = "Response")]
	[DataRow(true, DisplayName = "Error response")]
	public async Task IgnoreUnawaitedResponse(bool isError)
	{
		var serializerFactory = new RecordingSerializerFactory(null, CreateJsonSerializer());
		var options = new MessagingOptions { SendBufferMaxSize = 0 };
		var receiverConnection = new TestConnection();
		var receiver = CreateCore(serializerFactory, options: options);
		var receiverTask = receiver.RunServerConnection(receiverConnection);
		var otherConnection = new TestConnection();
		var other = CreateCore(serializerFactory, options: options);
		var otherTask = other.RunServerConnection(otherConnection);
		var otherRequest = new RmpMessage { Action = RmpMessage.Actions.Ping };
		var otherResponseTask = other.SendWithResponse(
			otherRequest,
			otherConnection,
			TestContext.CancellationToken);
		string unawaitedResponse = isError ?
			$$"""{"id":{{otherRequest.Id}},"error":"timeout"}""" :
			$$"""{"id":{{otherRequest.Id}}}""";

		await receiverConnection.Deliver(unawaitedResponse)
			.WaitAsync(WaitLimit, TestContext.CancellationToken);
		var answers = receiverConnection.TakeSentTexts();
		foreach (string answer in answers)
		{
			await otherConnection.Deliver(answer).WaitAsync(WaitLimit, TestContext.CancellationToken);
		}

		Assert.IsFalse(otherResponseTask.IsCompleted);
		Assert.HasCount(1, other.ServerClients[otherConnection].AwaitedResponses);
		Assert.IsEmpty(answers);
		receiverConnection.Close();
		otherConnection.Close();
		await Task.WhenAll(receiverTask, otherTask).WaitAsync(WaitLimit, TestContext.CancellationToken);
		await Assert.ThrowsExactlyAsync<InvalidOperationException>(() => otherResponseTask)
			.WaitAsync(WaitLimit, TestContext.CancellationToken);
	}

	/// <summary>
	/// Checks that a length-prefixed message whose content arrives in two reads is received as one
	/// message once it is complete.
	/// </summary>
	[TestMethod]
	public async Task ReceiveLengthPrefixedMessageInParts()
	{
		var serializer = CreateJsonSerializer(JsonMessageFraming.LengthPrefix);
		var connection = new TestConnection();
		var core = CreateCore(
			new RecordingSerializerFactory(null, serializer),
			options: new MessagingOptions { SendBufferMaxSize = 0 });
		var connectionTask = core.RunServerConnection(connection);
		var request = new RmpMessage { Action = RmpMessage.Actions.Ping };
		var responseTask = core.SendWithResponse(request, connection, TestContext.CancellationToken);
		byte[] responseBytes = serializer.Serialize(new RmpMessage { Id = request.Id });

		await Task.WhenAny(connectionTask, connection.Deliver(responseBytes[..6]))
			.WaitAsync(WaitLimit, TestContext.CancellationToken);
		_ = connection.Deliver(responseBytes[6..]);
		var response = await responseTask.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual(request.Id, response.Id);
		Assert.IsFalse(connection.Closed.IsCompleted);
		connection.Close();
		await connectionTask.WaitAsync(WaitLimit, TestContext.CancellationToken);
	}
}
