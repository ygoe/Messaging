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
	/// The send buffer is off: the core closes the connection right after the error, and a buffered
	/// connection discards its unsent data when it is closed.
	/// </remarks>
	[TestMethod]
	public async Task AnswerUnparsableMessageWithParseError()
	{
		var connection = new TestConnection();
		var serializerFactory = new RecordingSerializerFactory(
			new CompletedHandshakeSerializer(),
			CreateJsonSerializer());
		var core = CreateCore(
			serializerFactory,
			options: new MessagingOptions { SendBufferMaxSize = 0 });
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
			new RecordingSerializerFactory(null, CreateJsonSerializer(JsonMessageFraming.LengthPrefix)),
			options: new MessagingOptions { SendBufferMaxSize = 0 });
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
