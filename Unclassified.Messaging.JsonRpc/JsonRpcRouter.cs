using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Infrastructure;

namespace Unclassified.Messaging.JsonRpc;

/// <summary>
/// Provides a JSON-RPC server that listens for client connections.
/// </summary>
public class JsonRpcRouter : IAsyncDisposable
{
	private readonly MessagingCore server;
	private readonly Task serverTask;
	private readonly ILogger? logger;

	/// <summary>
	/// Creates a JSON-RPC server and starts it listening for incoming TCP connections.
	/// </summary>
	/// <param name="ipAddress">The local IP address to listen on.</param>
	/// <param name="port">The local TCP port to listen on.</param>
	/// <param name="messageFraming">The JSON message framing type.</param>
	/// <param name="logger">The logger.</param>
	public JsonRpcRouter(
		string ipAddress,
		int port,
		JsonMessageFraming messageFraming = JsonMessageFraming.Plain,
		ILogger? logger = null)
	{
		this.logger = logger;
		var serializerFactory = new JsonRpcSerializerFactory(messageFraming);
		server = new MessagingCore(
			new ClientContextFactory(),
			serializerFactory,
			requestHandler: OnServerRequest,
			connectionHandler: OnServerConnection,
			logger: logger);
		var listener = new TcpConnectionListener(ipAddress, port);
		serverTask = server.RunServer([listener]);
	}

	/// <summary>
	/// Stops the server and waits until all client connections are closed.
	/// </summary>
	/// <returns></returns>
	public async ValueTask DisposeAsync()
	{
		server.Stop();
		await serverTask.ConfigureAwait(false);
		GC.SuppressFinalize(this);
	}

	private Task<IMessage?> OnServerRequest(IMessage message, ClientContext? clientContext)
	{
		// TODO: Allow the user of this class to register methods or handle requests directly
		var jsonRpcMessage = (JsonRpcMessage)message;
		logger?.LogInformation("Received {Message}", jsonRpcMessage);
		throw new NotImplementedException($"Method \"{jsonRpcMessage.Method}\" not implemented.");
	}

	private Task OnServerConnection(ConnectionState state, ClientContext clientContext)
	{
		// TODO: Make event available to the user of this class
		switch (state)
		{
			case ConnectionState.Connected:
				logger?.LogInformation(
					"Client is connected from: {Address}",
					clientContext.Connection.Address);
				break;
			case ConnectionState.HandshakeComplete:
				// Not reached for this type
				break;
			case ConnectionState.Disconnected:
				logger?.LogInformation(
					"Client is disconnected from: {Address}",
					clientContext.Connection.Address);
				break;
		}
		return Task.CompletedTask;
	}
}
