using System.Diagnostics;
using System.Net.Sockets;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Util;

namespace Unclassified.Messaging.Infrastructure;

/// <summary>
/// Implements a messaging client and server and runs a connection.
/// </summary>
public class MessagingCore
{
	#region Private data

	private readonly ClientContextFactory localClientContextFactory;

	private readonly ISerializerFactory serializerFactory;

	/// <summary>
	/// A callback function that is called for each received request message.
	/// </summary>
	private readonly RequestHandler requestHandler;

	/// <summary>
	/// A callback function that is called for connection events.
	/// </summary>
	private readonly ConnectionHandler? connectionHandler;

	private readonly Func<ClientContext, Task>? sendHandler;
	private readonly Func<ClientContext, Task>? receiveHandler;

	private readonly MessagingOptions messagingOptions;
	private readonly ILogger? logger;

	/// <summary>
	/// In a client instance, the connection.
	/// </summary>
	private ClientContext? localClientContext;

	private bool isClient;

	/// <summary>
	/// The server listeners.
	/// </summary>
	private List<IConnectionListener>? serverListeners;

	private int concurrentConnections;
	private readonly Dictionary<string, int> concurrentClientConnections = [];

	/// <summary>
	/// Indicates whether <see cref="Stop"/> was called and no client reconnect attempts shall be
	/// made or the server shall be stopped and all clients be disconnected.
	/// </summary>
	private readonly CancellationTokenSource stopCts = new();

	private readonly int maxReceiveSize;

	private readonly int reconnectMinDelayMs;
	private readonly int reconnectMaxDelayMs;
	private readonly double reconnectDelayFactor;
	private readonly int reconnectResetAfterConnectionDurationMs;
	private int reconnectDelay;

	/// <summary>
	/// In a client instance, the Task source used for <see cref="ClientConnected"/>.
	/// </summary>
	private TaskCompletionSource clientConnectedTcs = new();

	/// <summary>
	/// In a server instance, the connected clients and per-connection data.
	/// </summary>
	private readonly Dictionary<IConnection, ClientContext> serverClients = [];

	#endregion Private data

	#region Constructors

	/// <summary>
	/// Initializes a new instance of the <see cref="MessagingCore"/> class.
	/// </summary>
	/// <param name="clientContextFactory">The factory for <see cref="ClientContext"/> instances.</param>
	/// <param name="serializerFactory">The serializer factory.</param>
	/// <param name="requestHandler">A callback function that is called for each received request message.</param>
	/// <param name="connectionHandler">A callback function that is called for connection events.</param>
	/// <param name="sendHandler">A callback function that is called whenever data was sent.</param>
	/// <param name="receiveHandler">A callback function that is called whenever data was received.</param>
	/// <param name="options">Options; if null, the default values of <see cref="MessagingOptions"/>
	///   apply.</param>
	/// <param name="logger">A logger instance.</param>
	public MessagingCore(
		ClientContextFactory clientContextFactory,
		ISerializerFactory serializerFactory,
		RequestHandler requestHandler,
		ConnectionHandler? connectionHandler = null,
		Func<ClientContext, Task>? sendHandler = null,
		Func<ClientContext, Task>? receiveHandler = null,
		MessagingOptions? options = null,
		ILogger? logger = null)
	{
		localClientContextFactory = clientContextFactory;
		this.serializerFactory = serializerFactory;
		this.requestHandler = requestHandler;
		this.connectionHandler = connectionHandler;
		this.sendHandler = sendHandler;
		this.receiveHandler = receiveHandler;
		messagingOptions = options ?? new MessagingOptions();
		this.logger = logger;

		maxReceiveSize = Math.Max(0, messagingOptions.MaxReceiveSize);
		reconnectMinDelayMs = Math.Max(500, messagingOptions.ReconnectMinDelayMs);
		reconnectMaxDelayMs = Math.Max(reconnectMinDelayMs, messagingOptions.ReconnectMaxDelayMs);
		reconnectDelayFactor = Math.Clamp(messagingOptions.ReconnectDelayFactor, 1, 100);
		reconnectResetAfterConnectionDurationMs =
			Math.Max(0, messagingOptions.ReconnectResetAfterConnectionDurationMs);
	}

	#endregion Constructors

	#region Public members

	/// <summary>
	/// Gets a Task that completes when the client is connected to the server.
	/// </summary>
	/// <remarks>
	/// During an open connection, this Task remains completed.
	/// If the client was disconnected and is currently reconnecting, this can be awaited again.
	/// </remarks>
	public Task ClientConnected => clientConnectedTcs.Task;

	/// <summary>
	/// Returns a Task that completes when the handshake exchange is finished. This is only valid
	/// for client instances. Server instances must use the task from the connection instead.
	/// </summary>
	/// <remarks>
	/// Before sending messages over the connection in either direction, this Task must be awaited.
	/// </remarks>
	public Task ClientHandshakeComplete =>
		localClientContext?.WhenHandshakeComplete ??
		throw new InvalidOperationException("Client is not connected.");

	/// <summary>
	/// Connects to a server and runs the client connection. Reconnects infinitely until
	/// <see cref="Stop"/> is called.
	/// </summary>
	/// <param name="connectionFactory">The connection factory.</param>
	/// <returns>A Task that completes when the client has been stopped.</returns>
	public async Task RunClient(IConnectionFactory connectionFactory)
	{
		isClient = true;
		const int maxLogCount = 3;
		int subsequentConnectErrorCount = 0;
		int connIteration = 1;
		Stopwatch connectionStopwatch = new();
		reconnectDelay = reconnectMinDelayMs;

		while (!stopCts.IsCancellationRequested)
		{
			if (subsequentConnectErrorCount == 0 &&
				connectionStopwatch.ElapsedMilliseconds >= reconnectResetAfterConnectionDurationMs)
			{
				reconnectDelay = reconnectMinDelayMs;
			}
			if (connIteration > 1)
			{
				if (!await WaitBeforeReconnect().ConfigureAwait(false))
					break;
			}
			connIteration++;

			bool logException = true;
			try
			{
				if (subsequentConnectErrorCount < maxLogCount)
				{
					logger?.LogDebug("Client connecting to {Target}", connectionFactory.Target);
				}
				else if (subsequentConnectErrorCount == maxLogCount)
				{
					logger?.LogDebug(
						"Client connecting to {Target} (last log message until success or stop)",
						connectionFactory.Target);
				}
				connectionStopwatch.Reset();
				IConnection clientConnection;
				try
				{
					clientConnection = await connectionFactory.CreateConnection(stopCts.Token).ConfigureAwait(false);
				}
				catch (SocketException ex)
				when (ex.SocketErrorCode == SocketError.ConnectionRefused ||
					ex.SocketErrorCode == SocketError.HostDown ||
					ex.SocketErrorCode == SocketError.HostNotFound ||
					ex.SocketErrorCode == SocketError.HostUnreachable ||
					ex.SocketErrorCode == SocketError.NetworkDown ||
					ex.SocketErrorCode == SocketError.NetworkUnreachable ||
					ex.SocketErrorCode == SocketError.SystemNotReady ||
					ex.SocketErrorCode == SocketError.TimedOut ||
					ex.SocketErrorCode == SocketError.TryAgain)
				{
					logException = false;
					throw;
				}
				if (messagingOptions.SendBufferMaxSize > 0)
				{
					clientConnection = new BufferedConnection(clientConnection, messagingOptions, logger);
				}
				localClientContext = localClientContextFactory.Create(clientConnection, this);
				localClientContext.HandshakeSerializer = serializerFactory.CreateHandshakeSerializer(localClientContext);
				if (subsequentConnectErrorCount > maxLogCount)
				{
					// Log with higher priority to visibly resolve the "last" error message
					logger?.LogInformation("Client connected to {Target}", connectionFactory.Target);
				}
				else
				{
					logger?.LogDebug("Client connected to {Target}", connectionFactory.Target);
				}
				connectionStopwatch.Start();
				subsequentConnectErrorCount = 0;
				clientConnectedTcs.TrySetResult();
				bool success = await RunConnection(localClientContext).ConfigureAwait(false);
				// Disconnected: allow waiting for the next connection
				clientConnectedTcs = new TaskCompletionSource();
				localClientContext = null;
				if (success)
					logger?.LogDebug("Client disconnected from {Target}", connectionFactory.Target);
				else
					logger?.LogDebug("Client disconnected from {Target} after an error", connectionFactory.Target);
			}
			catch (Exception ex)
			{
				if (stopCts.IsCancellationRequested)
					break;
				subsequentConnectErrorCount++;
				if (subsequentConnectErrorCount <= maxLogCount)
				{
					LogConnectError(
						logException ? ex : null,
						connectionFactory.Target,
						ex.Message,
						isLastLog: subsequentConnectErrorCount == maxLogCount);
				}
			}
			connectionStopwatch.Stop();
		}
		logger?.LogDebug("Client stopped");
		isClient = false;
	}

	private async Task<bool> WaitBeforeReconnect()
	{
		double factor = reconnectDelayFactor;
		// Add a small random jitter to the delay factor to avoid many clients reconnecting
		// synchronously all at once after a router outage:
		// factor := factor^(1…1.5)
		factor = Math.Pow(factor, Random.Shared.NextDouble() / 2 + 1);
		reconnectDelay = Math.Min((int)Math.Round(reconnectDelay * factor), reconnectMaxDelayMs);

		try
		{
			await Task.Delay(reconnectDelay, stopCts.Token).ConfigureAwait(false);
			return true;
		}
		catch (OperationCanceledException) when (stopCts.IsCancellationRequested)
		{
			// Expected
			return false;
		}
	}

	/// <summary>
	/// Logs a failed connection attempt of the client.
	/// </summary>
	/// <param name="ex">The exception to log, or null to log only its message.</param>
	/// <param name="target">The target that the client tried to connect to.</param>
	/// <param name="message">The message of the exception.</param>
	/// <param name="isLastLog">Indicates whether no further failed attempt will be logged until the
	///   client is connected or stopped.</param>
	private void LogConnectError(Exception? ex, string target, string message, bool isLastLog)
	{
		if (isLastLog)
		{
			logger?.LogError(
				ex,
				"Client connect to {Target} failed: {Message} (last log message until success or stop)",
				target,
				message);
		}
		else
		{
			logger?.LogError(ex, "Client connect to {Target} failed: {Message}", target, message);
		}
	}

	/// <summary>
	/// Starts a server and runs each incoming client connection.
	/// </summary>
	/// <param name="listeners">The connection listeners.</param>
	/// <returns>A Task that completes when the server has been stopped.</returns>
	public async Task RunServer(IEnumerable<IConnectionListener> listeners)
	{
		serverListeners = listeners.ToList();
		foreach (var listener in serverListeners)
		{
			try
			{
				listener.Start();
			}
			catch (Exception ex)
			{
				logger?.LogError(ex, "Server cannot start listening on {Address}", listener.LocalAddress);
				throw;
			}
			logger?.LogDebug("Server listening on {Address}", listener.LocalAddress);
		}

		try
		{
			// Build an array of listener tasks
			var tasks = serverListeners
				.Select(l => l.AcceptConnection(stopCts.Token))
				.ToArray();

			while (!stopCts.IsCancellationRequested)
			{
				// Wait for the first listener to have a connection
				var readyTask = await Task.WhenAny(tasks).ConfigureAwait(false);

				var connection = await readyTask.ConfigureAwait(false);
				Task.Run(async () =>
				{
					try
					{
						await RunServerConnection(connection).ConfigureAwait(false);
					}
					catch (Exception ex)
					{
						logger?.LogError(ex, "Error during connection: {Message}", ex.Message);
					}
				}).Forget(logger);

				// Restart that listener to accept again, and repeat
				int readyIndex = Array.IndexOf(tasks, readyTask);
				tasks[readyIndex] = serverListeners[readyIndex].AcceptConnection(stopCts.Token);
			}
		}
		catch (OperationCanceledException) when (stopCts.IsCancellationRequested)
		{
			// Expected
		}
		logger?.LogDebug("Server stopped");
	}

	/// <summary>
	/// Runs an already open client connection as server.
	/// </summary>
	/// <param name="connection">The client connection.</param>
	/// <param name="initializeClientContext">A delegate that initializes the new
	///   <see cref="ClientContext"/> instance that is created for the
	///   <paramref name="connection"/>.</param>
	public async Task RunServerConnection(
		IConnection connection,
		Action<ClientContext>? initializeClientContext = null)
	{
		if (messagingOptions.SendBufferMaxSize > 0)
		{
			connection = new BufferedConnection(connection, messagingOptions, logger);
		}
		var clientContext = localClientContextFactory.Create(connection, this);
		initializeClientContext?.Invoke(clientContext);
		clientContext.HandshakeSerializer = serializerFactory.CreateHandshakeSerializer(clientContext);
		await RunConnection(clientContext).ConfigureAwait(false);
	}

	/// <summary>
	/// Gets the internal collection of clients currently connected to the server.
	/// </summary>
	public Dictionary<IConnection, ClientContext> ServerClients => serverClients;

	/// <summary>
	/// Closes the connection, or stops the server and closes all client connections.
	/// </summary>
	public void Stop()
	{
		stopCts.Cancel();
		if (localClientContext != null)
		{
			localClientContext.Connection.Close();
		}
		else if (serverListeners != null)
		{
			foreach (var listener in serverListeners)
			{
				listener.Stop();
			}
		}
		// Close all connected clients
		lock (serverClients)
		{
			foreach (var kvp in serverClients)
			{
				kvp.Key.Close();
				FailAwaitedResponses(kvp.Value);
			}
			serverClients.Clear();
		}
	}

	/// <summary>
	/// Sends a request message to the server or a connected client and returns the response message.
	/// </summary>
	/// <param name="message">The request message to send. See remarks for the
	///   <see cref="IMessage.Id"/> field.</param>
	/// <param name="connection">For a server instance, the Stream of the client to send to.</param>
	/// <param name="cancellationToken">When cancelled, the response will no longer be awaited.</param>
	/// <returns>The received response message.</returns>
	/// <exception cref="RemoteException">The server response indicates an error.</exception>
	/// <remarks>
	/// If the <see cref="IMessage.Id"/> field of the <paramref name="message"/> is already set, the
	/// message will be sent with this ID. It can be used if the ID of the sent message is needed
	/// for preparation tasks. A valid ID can be obtained by calling the
	/// <see cref="ClientContext.GetNextMessageId"/> method on the instance returned by
	/// <see cref="ValidateConnection"/>. If no ID is set, the next ID will be assigned
	/// automatically.
	/// </remarks>
	public async Task<IMessage> SendWithResponse(
		IMessage message,
		IConnection? connection = null,
		CancellationToken cancellationToken = default)
	{
		var clientContext = ValidateConnection(connection);

		if (clientContext.HandshakeSerializer?.IsHandshakeComplete == false)
			throw new InvalidOperationException("Cannot send messages before the handshake is complete.");

		if (message.Id == null)
		{
			long id = clientContext.GetNextMessageId();
			message.Id = id;
		}
		long messageId = (long)message.Id;
		var tcs = new TaskCompletionSource<IMessage>();
		lock (clientContext.AwaitedResponses)
		{
			// A response can only arrive on the connection that the request was sent on
			if (clientContext.AreResponsesClosed)
				throw CreateConnectionClosedException();
			clientContext.AwaitedResponses[messageId] = tcs;
		}

		try
		{
			clientContext.MessageSerializer ??= serializerFactory.CreateMessageSerializer(
				clientContext.HandshakeSerializer?.MessageSerializationType);
			byte[] bytes = clientContext.MessageSerializer.Serialize(message);
			if (logger != null)
				clientContext.MessageSerializer.Log(true, message, bytes, logger);
			clientContext.LastTrafficTime = DateTime.UtcNow;
			clientContext.LastSentTime = DateTime.UtcNow;
			await clientContext.Connection.SendMessage(bytes, cancellationToken).ConfigureAwait(false);
			if (sendHandler != null)
				await sendHandler(clientContext).ConfigureAwait(false);

			logger?.LogTrace("Waiting for response with ID {Id}", messageId);
			IMessage response;
			using (cancellationToken.Register(() => tcs.TrySetCanceled(cancellationToken)))
			{
				response = await tcs.Task.ConfigureAwait(false);
			}
			logger?.LogTrace("Got response with ID {Id}: {Response}", messageId, response);
			return response;
		}
		finally
		{
			// Nothing to do after a response arrived, but a failed send or a cancelled wait leaves
			// the entry behind
			lock (clientContext.AwaitedResponses)
			{
				clientContext.AwaitedResponses.Remove(messageId);
			}
		}
	}

	/// <summary>
	/// Sends a request message to the server or a connected client without waiting for a response.
	/// </summary>
	/// <param name="message">The message to send.</param>
	/// <param name="connection">For a server instance, the Stream of the client to send to.</param>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	public async Task SendWithoutResponse(
		IMessage message,
		IConnection? connection = null,
		CancellationToken cancellationToken = default)
	{
		var clientContext = ValidateConnection(connection);

		if (clientContext.HandshakeSerializer?.IsHandshakeComplete == false)
			throw new InvalidOperationException("Cannot send messages before the handshake is complete.");

		message.Id = null;

		clientContext.MessageSerializer ??= serializerFactory.CreateMessageSerializer(
			clientContext.HandshakeSerializer?.MessageSerializationType);
		byte[] bytes = clientContext.MessageSerializer.Serialize(message);
		if (logger != null)
			clientContext.MessageSerializer.Log(true, message, bytes, logger);
		clientContext.LastTrafficTime = DateTime.UtcNow;
		clientContext.LastSentTime = DateTime.UtcNow;
		await clientContext.Connection.SendMessage(bytes, cancellationToken).ConfigureAwait(false);
		if (sendHandler != null)
			await sendHandler(clientContext).ConfigureAwait(false);
	}

	/// <summary>
	/// Finds the <see cref="ClientContext"/> instance for the specified server client
	/// <see cref="IConnection"/>, or if unset the current client connection.
	/// </summary>
	/// <param name="connection">For a server instance, the client connection.</param>
	/// <returns>The <see cref="ClientContext"/> instance.</returns>
	public ClientContext ValidateConnection(IConnection? connection = null)
	{
		if (isClient)
		{
			if (localClientContext == null)
				throw new InvalidOperationException("Client is not connected");
			return localClientContext;
		}
		else
		{
			ArgumentNullException.ThrowIfNull(connection);
			lock (serverClients)
			{
				if (!serverClients.TryGetValue(connection, out var clientContext))
					throw new ArgumentException("Client is not a connected client", nameof(connection));
				return clientContext;
			}
		}
	}

	/// <summary>
	/// Gets the time in UTC of the last observed network traffic (sent or received).
	/// </summary>
	/// <param name="connection">For a server instance, the Stream of the client to send to.
	///   Set null for a client instance.</param>
	/// <returns>The last traffic time, or null.</returns>
	public DateTime? GetLastTrafficTime(IConnection? connection = null)
	{
		var clientContext = ValidateConnection(connection);
		return clientContext.LastTrafficTime;
	}

	/// <summary>
	/// Gets the time in UTC of the last sent network traffic.
	/// </summary>
	/// <param name="connection">For a server instance, the Stream of the client to send to.
	///   Set null for a client instance.</param>
	/// <returns>The last traffic time, or null.</returns>
	public DateTime? GetLastSentTime(IConnection? connection = null)
	{
		var clientContext = ValidateConnection(connection);
		return clientContext.LastSentTime;
	}

	/// <summary>
	/// Gets the time in UTC of the last received network traffic.
	/// </summary>
	/// <param name="connection">For a server instance, the Stream of the client to send to.
	///   Set null for a client instance.</param>
	/// <returns>The last traffic time, or null.</returns>
	public DateTime? GetLastReceivedTime(IConnection? connection = null)
	{
		var clientContext = ValidateConnection(connection);
		return clientContext.LastReceivedTime;
	}

	#endregion Public members

	#region Connection methods

	private async Task<bool> RunConnection(ClientContext clientContext)
	{
		var disconnectTcs = new TaskCompletionSource();
		bool error = false;

		// Update connection counters to enforce limits
		string connectionAddress = clientContext.Connection.Address ?? "";
		int currentCount = 0;
		int currentClientCount = 0;
		if (!clientContext.Connection.BypassLimits)
		{
			currentCount = Interlocked.Increment(ref concurrentConnections);
			lock (concurrentClientConnections)
			{
				concurrentClientConnections.TryGetValue(connectionAddress, out currentClientCount);
				concurrentClientConnections[connectionAddress] = ++currentClientCount;
			}
		}

		try
		{
			RegisterOpenedConnection(clientContext);

			if (!isClient &&
				messagingOptions.MaxTotalConnections > 0 &&
				currentCount > messagingOptions.MaxTotalConnections)
			{
				logger?.LogWarning("Maximum global concurrent client connections exceeded, disconnecting client");
				return false;
			}
			if (!isClient &&
				messagingOptions.MaxConnectionsPerClient > 0 &&
				currentClientCount > messagingOptions.MaxConnectionsPerClient)
			{
				logger?.LogWarning("Maximum concurrent connections from client {Address} exceeded, disconnecting client", connectionAddress);
				return false;
			}

			if (clientContext.HandshakeSerializer != null)
			{
				Task.Run(async () =>
				{
					for (bool send = clientContext.HandshakeSerializer.SendFirst;
						!clientContext.HandshakeSerializer.IsHandshakeComplete;
						send = !send)
					{
						if (send)
						{
							await SendHandshake(clientContext).ConfigureAwait(false);
						}
						else
						{
							if (!await WaitForHandshake(clientContext, disconnectTcs.Task).ConfigureAwait(false))
							{
								// Connection is closed
								return;
							}
						}
					}
				}).Forget(logger);
			}

			error = !await ReceiveMessages(clientContext).ConfigureAwait(false);
			if (error)
			{
				// Send a pending error response before the connection is closed
				await FlushBeforeClose(clientContext).ConfigureAwait(false);
			}
		}
		finally
		{
			// Update connection counters
			if (!clientContext.Connection.BypassLimits)
			{
				Interlocked.Decrement(ref concurrentConnections);
				lock (concurrentClientConnections)
				{
					if (concurrentClientConnections.TryGetValue(connectionAddress, out int count))
					{
						if (count > 1)
							concurrentClientConnections[connectionAddress] = count - 1;
						else
							concurrentClientConnections.Remove(connectionAddress);
					}
				}
			}

			disconnectTcs.TrySetResult();
			clientContext.Connection.Close();
			ReleaseClosedConnection(clientContext);
		}
		return !error;
	}

	/// <summary>
	/// Reads from the connection and handles each complete handshake or message until the
	/// connection is closed, the receive size is exceeded or a received item ends the connection.
	/// </summary>
	/// <param name="clientContext">The context of the connection.</param>
	/// <returns>false if a received handshake or message ended the connection; otherwise,
	///   true.</returns>
	private async Task<bool> ReceiveMessages(ClientContext clientContext)
	{
		var buffer = new List<byte>();
		const int bufferSize = 256;
		byte[] data = new byte[bufferSize];
		bool isReceiveSizeExceeded = false;
		while (!isReceiveSizeExceeded)
		{
			logger?.LogTrace("Reading from connection");
			int len;
			try
			{
				len = await clientContext.Connection.Read(data, stopCts.Token).ConfigureAwait(false);
			}
			catch (Exception ex)
			{
				// Connection closed locally or reset
				if (!stopCts.IsCancellationRequested)
				{
					logger?.LogDebug("Connection read failed, probably closed: {Message}", ex.Message);
				}
				len = 0;
			}
			if (len == 0)
			{
				// Connection closed remotely
				break;
			}
			clientContext.LastTrafficTime = DateTime.UtcNow;
			clientContext.LastReceivedTime = DateTime.UtcNow;
			if (receiveHandler != null)
				await receiveHandler(clientContext).ConfigureAwait(false);
			//logger?.LogTrace("Read from connection: " + System.Text.Encoding.UTF8.GetString(data, 0, len));
			if (maxReceiveSize > 0 && buffer.Count + len > maxReceiveSize)
			{
				// Maximum message size exceeded, close connection to protect memory consumption
				break;
			}
			buffer.AddRange(data[..len]);
			//logger?.LogTrace("Current buffer: " + System.Text.Encoding.UTF8.GetString(buffer.ToArray()));
			while (true)
			{
				int length = GetReceivedLength(clientContext, buffer);
				if (length <= 0)
				{
					// No complete message received. Do again and receive some more, unless the
					// announced length already exceeds the maximum size.
					isReceiveSizeExceeded = IsAnnouncedReceiveSizeExceeded(clientContext, buffer);
					break;
				}

				// A complete message was received
				byte[] msgBytes = buffer.Take(length).ToArray();
				buffer.RemoveRange(0, length);
				// Free some memory if more than what's expected is allocated
				if (buffer.Capacity > bufferSize)
					buffer.TrimExcess();

				bool continueConnection;
				if (clientContext.HandshakeSerializer?.IsHandshakeComplete == false)
				{
					continueConnection = await ProcessHandshake(msgBytes, clientContext).ConfigureAwait(false);
				}
				else
				{
					continueConnection = await ProcessMessage(msgBytes, clientContext).ConfigureAwait(false);
				}

				if (!continueConnection)
					return false;
			}
		}
		return true;
	}

	/// <summary>
	/// Sends the data that the connection still buffers before it is closed.
	/// </summary>
	/// <remarks>
	/// Closing a <see cref="BufferedConnection"/> discards its unsent data, which can hold an error
	/// response that explains why the connection is closed.
	/// </remarks>
	/// <param name="clientContext">The context of the connection.</param>
	private async Task FlushBeforeClose(ClientContext clientContext)
	{
		try
		{
			await clientContext.Connection.Flush(stopCts.Token).ConfigureAwait(false);
		}
		catch (Exception ex)
		{
			logger?.LogDebug("Flushing the connection before closing it failed: {Message}", ex.Message);
		}
	}

	/// <summary>
	/// Determines the length of the first complete handshake or message in the receive buffer.
	/// </summary>
	/// <param name="clientContext">The context of the connection.</param>
	/// <param name="buffer">The received data that was not processed yet.</param>
	/// <returns>The length of the first complete handshake or message, in bytes; otherwise,
	///   -1.</returns>
	private int GetReceivedLength(ClientContext clientContext, List<byte> buffer)
	{
		if (clientContext.HandshakeSerializer?.IsHandshakeComplete == false)
		{
			return clientContext.HandshakeSerializer.GetHandshakeLength(buffer);
		}

		// The handshake can be marked complete while the handshake thread still sends its last
		// message and has not set the serializer yet
		clientContext.MessageSerializer ??= serializerFactory.CreateMessageSerializer(
			clientContext.HandshakeSerializer?.MessageSerializationType);
		return clientContext.MessageSerializer.GetMessageLength(buffer, logger);
	}

	/// <summary>
	/// Determines whether the incomplete message in the receive buffer announces a length that
	/// exceeds the maximum receive size.
	/// </summary>
	/// <param name="clientContext">The context of the connection.</param>
	/// <param name="buffer">The received data that was not processed yet.</param>
	private bool IsAnnouncedReceiveSizeExceeded(ClientContext clientContext, List<byte> buffer)
	{
		if (maxReceiveSize <= 0 || clientContext.HandshakeSerializer?.IsHandshakeComplete == false)
			return false;
		return clientContext.MessageSerializer?.GetAnnouncedMessageLength(buffer) > maxReceiveSize;
	}

	/// <summary>
	/// Adds an opened server connection to the server clients and raises the connection callback.
	/// </summary>
	private void RegisterOpenedConnection(ClientContext clientContext)
	{
		if (clientContext != localClientContext)
		{
			logger?.LogDebug("Client connected from {Address}", clientContext.Connection.Address);
			// This is a client connecting to the server: remember it while it's there
			lock (serverClients)
			{
				serverClients.Add(clientContext.Connection, clientContext);
			}
		}
		RaiseConnection(ConnectionState.Connected, clientContext).Forget(logger);
	}

	/// <summary>
	/// Raises the connection callback for a closed connection, removes it from the server clients
	/// and fails its awaited responses.
	/// </summary>
	private void ReleaseClosedConnection(ClientContext clientContext)
	{
		if (clientContext == localClientContext)
		{
			RaiseConnection(ConnectionState.Disconnected, clientContext).Forget(logger);
		}
		else
		{
			logger?.LogDebug("Client disconnected from {Address}", clientContext.Connection.Address);
			RaiseConnection(ConnectionState.Disconnected, clientContext).Forget(logger);
			lock (serverClients)
			{
				serverClients.Remove(clientContext.Connection);
			}
		}

		FailAwaitedResponses(clientContext);
	}

	/// <summary>
	/// Raises the connection callback, if one is set, with a new state of a connection.
	/// </summary>
	private Task RaiseConnection(ConnectionState state, ClientContext clientContext) =>
		connectionHandler?.Invoke(state, clientContext) ?? Task.CompletedTask;

	private static InvalidOperationException CreateConnectionClosedException() =>
		new("The connection has been closed before a response was received.");

	/// <summary>
	/// Fails all awaited responses of a connection with the exception of a closed connection and
	/// accepts no more awaited responses on it.
	/// </summary>
	/// <remarks>
	/// The responses can no longer arrive, also not after the client has reconnected, because that
	/// is a new connection. Both <see cref="Stop"/> and the end of a connection call this, so that a
	/// request fails with the same exception, whichever of them comes first.
	/// </remarks>
	private static void FailAwaitedResponses(ClientContext clientContext)
	{
		lock (clientContext.AwaitedResponses)
		{
			clientContext.AreResponsesClosed = true;
			foreach (var tcs in clientContext.AwaitedResponses.Values)
			{
				tcs.TrySetExceptionAsync(CreateConnectionClosedException());
			}
			clientContext.AwaitedResponses.Clear();
			clientContext.AwaitedResponses.TrimExcess();
		}
	}

	#endregion Connection methods

	#region Handshake methods

	private async Task<bool> WaitForHandshake(ClientContext clientContext, Task disconnectTask)
	{
		try
		{
			logger?.LogTrace("Waiting for handshake");
			var receivedTask = clientContext.WaitForHandshakeReceived(clientContext.HandshakeSerializer!.Timeout);
			await Task.WhenAny(receivedTask, disconnectTask).ConfigureAwait(false);
			if (disconnectTask.IsCompleted)
			{
				// Disconnected before handshake was completed
				return false;
			}
			if (!await receivedTask.ConfigureAwait(false))
			{
				// Handshake timeout: drop connection and retry as usual
				logger?.LogWarning("Handshake timeout from {Address}, closing connection", clientContext.Connection.Address);
				clientContext.Connection.Close();
				return false;
			}
			return true;
		}
		catch (Exception ex)
		{
			logger?.LogError(
				ex,
				"Error waiting for handshake from {Address}: {Message}",
				clientContext.Connection.Address,
				ex.Message);
			return false;
		}
	}

	private async Task SendHandshake(ClientContext clientContext)
	{
		try
		{
			byte[] bytes = clientContext.HandshakeSerializer!.Serialize();
			if (logger != null)
				clientContext.HandshakeSerializer.Log(true, bytes, logger);
			clientContext.LastTrafficTime = DateTime.UtcNow;
			clientContext.LastSentTime = DateTime.UtcNow;
			await clientContext.Connection.SendHandshake(bytes, CancellationToken.None).ConfigureAwait(false);
			if (sendHandler != null)
				await sendHandler(clientContext).ConfigureAwait(false);
			await HandshakeStep(clientContext).ConfigureAwait(false);
		}
		catch (Exception ex)
		{
			logger?.LogError(
				ex,
				"Error sending handshake to {Address}: {Message}",
				clientContext.Connection.Address,
				ex.Message);
		}
	}

	private async Task<bool> ProcessHandshake(byte[] bytes, ClientContext clientContext)
	{
		if (clientContext.HandshakeSerializer == null)
			throw new InvalidOperationException("No handshake serializer set.");

		try
		{
			if (logger != null)
				clientContext.HandshakeSerializer.Log(false, bytes, logger);
			clientContext.HandshakeSerializer.Deserialize(bytes, clientContext.Connection);
		}
		catch (Exception ex)
		{
			logger?.LogError(ex, "Failed to parse handshake");
			return false;
		}
		try
		{
			bool continueConnection = await clientContext.HandshakeSerializer
				.ValidateReceivedHandshake(clientContext).ConfigureAwait(false);
			clientContext.HandshakeReceived();
			await HandshakeStep(clientContext).ConfigureAwait(false);
			return continueConnection;
		}
		catch (Exception ex)
		{
			logger?.LogError(ex, "Handshake validation failed");
			return false;
		}
	}

	private async Task HandshakeStep(ClientContext clientContext)
	{
		if (clientContext.HandshakeSerializer!.IsHandshakeComplete)
		{
			clientContext.MessageSerializer ??= serializerFactory.CreateMessageSerializer(
				clientContext.HandshakeSerializer.MessageSerializationType);
			// The send path and the receive path can both get here, and only one runs the completion
			if (!clientContext.TryStartHandshakeCompletion())
			{
				return;
			}
			// Raise event to allow for connection initialisation before public awaiters
			await RaiseConnection(ConnectionState.HandshakeComplete, clientContext)
				.ConfigureAwait(false);
			clientContext.HandshakeComplete();
		}
	}

	#endregion Handshake methods

	#region Message methods

	private async Task<bool> ProcessMessage(byte[] bytes, ClientContext clientContext)
	{
		clientContext.MessageSerializer ??= serializerFactory.CreateMessageSerializer(
			clientContext.HandshakeSerializer?.MessageSerializationType);
		IMessage message;
		try
		{
			message = clientContext.MessageSerializer.Deserialize(bytes, logger);
			if (logger != null)
				clientContext.MessageSerializer.Log(false, message, bytes, logger);
		}
		catch (Exception ex)
		{
			logger?.LogError(ex, "Failed to parse message");
			await SendError(clientContext, null, RemoteError.ParseError, "Failed to parse message").ConfigureAwait(false);
			return false;
		}
		if (!message.IsResponse)
		{
			Task.Run(async () =>
			{
				try
				{
					await ProcessRequest(message, clientContext).ConfigureAwait(false);
				}
				catch (Exception ex)
				{
					logger?.LogError(ex, "Request handling failed: {Message}", ex.Message);
				}
			}).Forget(logger);
			return true;
		}

		// Handle response message
		ProcessResponse(message, clientContext);
		return true;
	}

	private async Task ProcessRequest(IMessage message, ClientContext clientContext)
	{
		try
		{
			var response = await requestHandler(message, clientContext).ConfigureAwait(false);
			if (response != null && message.Id != null)
			{
				response.Id = message.Id;
				byte[] bytes = clientContext.MessageSerializer!.Serialize(response);
				if (logger != null)
					clientContext.MessageSerializer.Log(true, response, bytes, logger);
				clientContext.LastTrafficTime = DateTime.UtcNow;
				clientContext.LastSentTime = DateTime.UtcNow;
				await clientContext.Connection.SendMessage(bytes, CancellationToken.None).ConfigureAwait(false);
				if (sendHandler != null)
					await sendHandler(clientContext).ConfigureAwait(false);
			}
		}
		catch (RemoteException ex)
		{
			logger?.LogDebug(ex, "Catching exception from request handler, passing on as error response");
			if (message.Id != null)
				await SendError(clientContext, message.Id, ex.Code, ex.Message).ConfigureAwait(false);
		}
		catch (NotSupportedException ex)
		{
			logger?.LogDebug(ex, "Catching exception from request handler, passing on as error response");
			if (message.Id != null)
				await SendError(clientContext, message.Id, RemoteError.NotSupported, "Not supported: " + ex.Message).ConfigureAwait(false);
		}
		catch (NotImplementedException ex)
		{
			logger?.LogDebug(ex, "Catching exception from request handler, passing on as error response");
			if (message.Id != null)
				await SendError(clientContext, message.Id, RemoteError.NotFound, "Method not found: " + ex.Message).ConfigureAwait(false);
		}
		catch (ArgumentNullException ex)
		{
			logger?.LogDebug(ex, "Catching exception from request handler, passing on as error response");
			if (message.Id != null)
				await SendError(clientContext, message.Id, RemoteError.InvalidData, "Missing data: " + ex.Message).ConfigureAwait(false);
		}
		catch (ArgumentOutOfRangeException ex)
		{
			logger?.LogDebug(ex, "Catching exception from request handler, passing on as error response");
			if (message.Id != null)
				await SendError(clientContext, message.Id, RemoteError.InvalidData, "Data out of range: " + ex.Message).ConfigureAwait(false);
		}
		catch (ArgumentException ex)
		{
			logger?.LogDebug(ex, "Catching exception from request handler, passing on as error response");
			if (message.Id != null)
				await SendError(clientContext, message.Id, RemoteError.InvalidData, "Invalid data: " + ex.Message).ConfigureAwait(false);
		}
		catch (Exception ex)
		{
			logger?.LogDebug(ex, "Catching exception from request handler, passing on as error response");
			if (message.Id != null)
				await SendError(clientContext, message.Id, RemoteError.InternalError, "Internal error: " + ex.Message).ConfigureAwait(false);
		}
	}

	/// <summary>
	/// Completes the pending request that awaits the received response or error response.
	/// </summary>
	/// <remarks>
	/// A response that is not awaited (any more) is ignored and answered with nothing. Each side
	/// numbers its own requests, so an error sent back with the response's ID could not be told
	/// from the error response to an unrelated request of the other side with the same ID, and
	/// would fail that request.
	/// </remarks>
	private void ProcessResponse(IMessage message, ClientContext clientContext)
	{
		if (message.Id == null)
		{
			// Anything else is unusable, ignore it
			return;
		}
		lock (clientContext.AwaitedResponses)
		{
			if (clientContext.AwaitedResponses.TryGetValue((long)message.Id, out var tcs))
			{
				clientContext.AwaitedResponses.Remove((long)message.Id);
				if (clientContext.AwaitedResponses.Count > 20)
					clientContext.AwaitedResponses.TrimExcess();
				if (message.IsError)
					tcs.TrySetExceptionAsync(message.GetException());
				else
					tcs.TrySetResultAsync(message);
				return;
			}
		}
		logger?.LogDebug(
			"Ignoring unawaited response with ID {MessageId} from \"{Address}\"",
			message.Id,
			clientContext.Connection.Address);
	}

	private async Task SendError(ClientContext clientContext, long? messageId, RemoteError code, string? message)
	{
		clientContext.MessageSerializer ??= serializerFactory.CreateMessageSerializer(
			clientContext.HandshakeSerializer?.MessageSerializationType);
		var response = clientContext.MessageSerializer.CreateMessage();
		response.Id = messageId;
		response.SetError(code, message);
		byte[] bytes = clientContext.MessageSerializer.Serialize(response);
		if (logger != null)
			clientContext.MessageSerializer.Log(true, response, bytes, logger);
		clientContext.LastTrafficTime = DateTime.UtcNow;
		clientContext.LastSentTime = DateTime.UtcNow;
		await clientContext.Connection.SendMessage(bytes, CancellationToken.None).ConfigureAwait(false);
		if (sendHandler != null)
			await sendHandler(clientContext).ConfigureAwait(false);
	}

	#endregion Message methods
}
