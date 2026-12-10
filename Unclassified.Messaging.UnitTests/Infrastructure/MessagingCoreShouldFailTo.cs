using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;
using Unclassified.Messaging.Rmp.Internal;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Infrastructure;

/// <summary>
/// Tests the requests that the core cannot complete.
/// </summary>
[TestClass]
public sealed class MessagingCoreShouldFailTo
{
	public TestContext TestContext { get; set; }

	/// <summary>
	/// Checks that a request whose connection closes before the response arrives fails with an
	/// <see cref="InvalidOperationException"/>.
	/// </summary>
	[TestMethod]
	public async Task ReceiveResponseWhenConnectionCloses()
	{
		var connection = new TestConnection();
		var core = new MessagingCore(
			new ClientContextFactory(),
			new JsonSerializerFactory(),
			requestHandler: (_, _) => Task.FromResult<IMessage?>(null),
			options: new MessagingOptions { SendBufferMaxSize = 0 });
		var connectionTask = core.RunServerConnection(connection);
		var request = new RmpMessage { Action = RmpMessage.Actions.Ping };
		var sendTask = core.SendWithResponse(request, connection, TestContext.CancellationToken);

		connection.Close();

		await Assert.ThrowsExactlyAsync<InvalidOperationException>(
			() => sendTask.WaitAsync(WaitLimit, TestContext.CancellationToken));
		await connectionTask.WaitAsync(WaitLimit, TestContext.CancellationToken);
	}

	/// <summary>
	/// Checks that a request to a client of a server fails with an
	/// <see cref="InvalidOperationException"/> when the server stops before the response arrives.
	/// </summary>
	[TestMethod]
	public async Task ReceiveResponseWhenServerStops()
	{
		var connection = new TestConnection();
		var core = new MessagingCore(
			new ClientContextFactory(),
			new JsonSerializerFactory(),
			requestHandler: (_, _) => Task.FromResult<IMessage?>(null),
			options: new MessagingOptions { SendBufferMaxSize = 0 });
		var connectionTask = core.RunServerConnection(connection);
		var request = new RmpMessage { Action = RmpMessage.Actions.Ping };
		var sendTask = core.SendWithResponse(request, connection, TestContext.CancellationToken);

		core.Stop();

		await Assert.ThrowsExactlyAsync<InvalidOperationException>(
			() => sendTask.WaitAsync(WaitLimit, TestContext.CancellationToken));
		await connectionTask.WaitAsync(WaitLimit, TestContext.CancellationToken);
	}

	/// <summary>
	/// Checks that an exception from the request handler reaches the requester as an error
	/// response with the code for its type.
	/// </summary>
	[TestMethod]
	[DataRow(typeof(RemoteException), RemoteError.Unauthorized)]
	[DataRow(typeof(NotSupportedException), RemoteError.NotSupported)]
	[DataRow(typeof(NotImplementedException), RemoteError.NotFound)]
	[DataRow(typeof(ArgumentNullException), RemoteError.InvalidData)]
	[DataRow(typeof(ArgumentOutOfRangeException), RemoteError.InvalidData)]
	[DataRow(typeof(ArgumentException), RemoteError.InvalidData)]
	[DataRow(typeof(InvalidOperationException), RemoteError.InternalError)]
	public async Task CompleteRequestWhoseHandlerThrows(
		Type exceptionType,
		RemoteError expectedCode)
	{
		Exception exception = exceptionType == typeof(RemoteException) ?
			new RemoteException(expectedCode, "Refused.") :
			(Exception)Activator.CreateInstance(exceptionType)!;
		await using var router = new ThrowingRouter(exception);
		var client = router.GetClient();
		await client.ConnectedTask.WaitAsync(WaitLimit, TestContext.CancellationToken);

		var ex = await Assert.ThrowsExactlyAsync<RemoteException>(
			() => client.Ping(cancellationToken: TestContext.CancellationToken));

		Assert.AreEqual(expectedCode, ex.Code);
	}

	/// <summary>
	/// A serializer factory for connections without a handshake and with RMP messages.
	/// </summary>
	private sealed class JsonSerializerFactory : ISerializerFactory
	{
		public IHandshakeSerializer? CreateHandshakeSerializer(ClientContext clientContext) => null;

		public IMessageSerializer CreateMessageSerializer(string? type) =>
			new JsonMessageSerializer<RmpMessage>(
				SourceGenerationContext.Default.RmpMessage,
				JsonMessageFraming.Plain);
	}

	/// <summary>
	/// A router whose ping handler throws an exception.
	/// </summary>
	private sealed class ThrowingRouter(Exception exception) : RmpRouter
	{
		protected override Task<RmpMessage?> HandlePing(
			RmpMessage request,
			ClientContext clientContext) =>
			throw exception;
	}
}
