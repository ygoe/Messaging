using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Infrastructure;

namespace Unclassified.Messaging.JsonRpc;

/// <summary>
/// Connects to a JSON-RPC server and sends and receives messages.
/// </summary>
public class JsonRpcClient : IAsyncDisposable
{
	private readonly MessagingCore client;
	private readonly Task clientTask;
	private readonly ILogger? logger;

	/// <summary>
	/// Creates and starts a JSON-RPC client.
	/// </summary>
	/// <param name="host">The address of the server to connect to.</param>
	/// <param name="port">The TCP port of the server to connect to.</param>
	/// <param name="messageFraming">The JSON message framing type.</param>
	/// <param name="logger">The logger.</param>
	public JsonRpcClient(
		string host,
		int port,
		JsonMessageFraming messageFraming = JsonMessageFraming.Plain,
		ILogger? logger = null)
	{
		this.logger = logger;
		var serializerFactory = new JsonRpcSerializerFactory(messageFraming);
		client = new MessagingCore(
			new ClientContextFactory(),
			serializerFactory,
			requestHandler: OnClientRequest,
			connectionHandler: OnClientConnection,
			logger: logger);
		var connectionFactory = new TcpConnectionFactory(host, port);
		clientTask = client.RunClient(connectionFactory);
	}

	/// <summary>
	/// Gets a <see cref="Task"/> that completes when the client is connected.
	/// </summary>
	public Task ConnectedTask => client.ClientConnected;

	/// <summary>
	/// Sends a request message to the server and returns the response message.
	/// </summary>
	/// <param name="method">The name of the method to call on the server.</param>
	/// <param name="parameters">The parameters for the method call.</param>
	/// <returns>A <see cref="Task"/> that completes with the return value of the method call.</returns>
	public async Task<JsonNode?> Send(string method, JsonNode? parameters)
	{
		var message = new JsonRpcMessage
		{
			Method = method,
			Params = parameters
		};
		var response = (JsonRpcMessage)await client.SendWithResponse(message).ConfigureAwait(false);
		return response.Result;
	}

	/// <summary>
	/// Sends a request message to the server without waiting for a response.
	/// </summary>
	/// <param name="method">The name of the method to call on the server.</param>
	/// <param name="parameters">The parameters for the method call.</param>
	public async Task Notify(string method, JsonNode? parameters)
	{
		var message = new JsonRpcMessage
		{
			Method = method,
			Params = parameters
		};
		await client.SendWithoutResponse(message).ConfigureAwait(false);
	}

	/// <summary>
	/// Stops the client and disconnects from the server.
	/// </summary>
	public async ValueTask DisposeAsync()
	{
		client.Stop();
		await clientTask.ConfigureAwait(false);
		GC.SuppressFinalize(this);
	}

	private Task<IMessage?> OnClientRequest(IMessage message, ClientContext? clientContext)
	{
		// TODO: Allow the user of this class to register methods or handle requests directly
		var jsonRpcMessage = (JsonRpcMessage)message;
		logger?.LogInformation("Received {Message}", jsonRpcMessage);
		throw new NotImplementedException($"Method \"{jsonRpcMessage.Method}\" not implemented.");
	}

	private Task OnClientConnection(ConnectionState state, ClientContext clientContext)
	{
		// TODO: Make event available to the user of this class
		switch (state)
		{
			case ConnectionState.Connected:
				logger?.LogInformation("Connected to server");
				break;
			case ConnectionState.HandshakeComplete:
				// Not reached for this type
				break;
			case ConnectionState.Disconnected:
				logger?.LogInformation("Disconnected from server");
				break;
		}
		return Task.CompletedTask;
	}
}
