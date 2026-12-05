using System.Text.Json.Nodes;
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
}
