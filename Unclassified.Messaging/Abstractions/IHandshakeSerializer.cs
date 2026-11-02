using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Infrastructure;

namespace Unclassified.Messaging.Abstractions;

/// <summary>
/// Provides methods to serialize and deserialize a protocol handshake.
/// </summary>
public interface IHandshakeSerializer
{
	/// <summary>
	/// Gets a value indicating whether this side of the connection begins the handshake.
	/// </summary>
	bool SendFirst { get; }

	/// <summary>
	/// Gets the time to wait for a received handshake before the connection is closed.
	/// </summary>
	TimeSpan Timeout { get; }

	/// <summary>
	/// Serializes the handshake to a byte array that can be sent over a connection.
	/// </summary>
	/// <returns>The serialized bytes.</returns>
	byte[] Serialize();

	/// <summary>
	/// Deserializes the handshake from bytes that were received over a connection.
	/// </summary>
	/// <param name="bytes">The received bytes. This must contain exactly the complete handshake.</param>
	/// <param name="connection">The connection.</param>
	void Deserialize(ReadOnlySpan<byte> bytes, IConnection connection);

	/// <summary>
	/// Validates a received handshake.
	/// </summary>
	/// <param name="clientContext">The client context.</param>
	/// <returns>true if the handshake is acceptable; false if the connection shall be closed.</returns>
	Task<bool> ValidateReceivedHandshake(ClientContext clientContext);

	/// <summary>
	/// Determines the length of the complete handshake in the buffer.
	/// </summary>
	/// <param name="bytes">The receive buffer to scan.</param>
	/// <returns>The number of bytes that belong to the complete handshake. If there is no complete
	///   handshake, -1 is returned.</returns>
	int GetHandshakeLength(IList<byte> bytes);

	/// <summary>
	/// Gets a value indicating whether the handshake exchange is complete and messages can be sent
	/// over the connection.
	/// </summary>
	bool IsHandshakeComplete { get; }

	/// <summary>
	/// Gets the message serialization type to use. This can be negotiated in the handshake. The
	/// return value should only be considered valid when <see cref="IsHandshakeComplete"/> is true.
	/// </summary>
	string? MessageSerializationType { get; }

	/// <summary>
	/// Logs the handshake that is sent or received.
	/// </summary>
	/// <param name="sending">true for sending, false for received handshake.</param>
	/// <param name="bytes">The serialized handshake data.</param>
	/// <param name="logger">The logger instance.</param>
	void Log(bool sending, ReadOnlySpan<byte> bytes, ILogger logger);
}
