using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.Infrastructure;

/// <summary>
/// A callback function that is called for each received request message.
/// </summary>
/// <param name="message">The request message.</param>
/// <param name="clientContext">The client from which the message was received.</param>
/// <returns>A response message to send.</returns>
public delegate Task<IMessage?> RequestHandler(IMessage message, ClientContext clientContext);

/// <summary>
/// A callback function that is called for connection events.
/// </summary>
/// <param name="state">The new connection state.</param>
/// <param name="clientContext">The opened or closed connection.</param>
/// <returns></returns>
public delegate Task ConnectionHandler(ConnectionState state, ClientContext clientContext);

/// <summary>
/// Defines states for the <see cref="ConnectionHandler"/> delegate.
/// </summary>
public enum ConnectionState
{
	/// <summary>
	/// The connection was closed.
	/// </summary>
	Disconnected,

	/// <summary>
	/// The connection was opened. If a handshake is used, it is not completed yet.
	/// </summary>
	Connected,

	/// <summary>
	/// The handshake was completed after the connection was opened. This state is reached just
	/// before the <see cref="ClientContext.WhenHandshakeComplete"/> task completes.
	/// </summary>
	/// <remarks>
	/// Note that the connection handler should not block in this state because it will also block
	/// receiving data from the connection. So this event cannot be used to send messages and wait
	/// for the response asynchronously, that would be a deadlock. Use
	/// <see cref="Task.Run(Action)"/> instead.
	/// </remarks>
	HandshakeComplete,

	/// <summary>
	/// The previous observers have been partially restored after a reconnect of the client. Some
	/// observations have failed.
	/// </summary>
	PartiallyRestored,

	/// <summary>
	/// The previous observers have been successfully restored after a reconnect of the client.
	/// </summary>
	Restored,
}
