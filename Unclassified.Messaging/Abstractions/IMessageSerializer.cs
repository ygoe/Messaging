using Microsoft.Extensions.Logging;

namespace Unclassified.Messaging.Abstractions;

/// <summary>
/// Provides methods to serialize and deserialize messages when sending them over a connection.
/// </summary>
public interface IMessageSerializer
{
	/// <summary>
	/// Creates a new message instance.
	/// </summary>
	/// <returns>The message.</returns>
	public IMessage CreateMessage();

	/// <summary>
	/// Serializes a message to a byte array that can be sent over a connection.
	/// </summary>
	/// <param name="message">The message to serialize.</param>
	/// <returns>The serialized bytes.</returns>
	public byte[] Serialize(IMessage message);

	/// <summary>
	/// Deserializes a message from bytes that were received over a connection.
	/// </summary>
	/// <param name="bytes">The received bytes. This must contain exactly one complete message.</param>
	/// <param name="logger">The logger to log the received message.</param>
	/// <returns>The deserialized message.</returns>
	public IMessage Deserialize(ReadOnlySpan<byte> bytes, ILogger? logger);

	/// <summary>
	/// Determines the length of a complete message in the buffer.
	/// </summary>
	/// <param name="bytes">The receive buffer to scan.</param>
	/// <param name="logger">A logger for length detection diagnostics.</param>
	/// <returns>The number of bytes that belong to the first complete message, including any
	///   serialization-specific framing. If there is no complete message, -1 is returned.</returns>
	public int GetMessageLength(IList<byte> bytes, ILogger? logger);

	/// <summary>
	/// Logs the message that is sent or received.
	/// </summary>
	/// <param name="sending">true for sending, false for received handshake.</param>
	/// <param name="message">The structured message data.</param>
	/// <param name="bytes">The serialized message data.</param>
	/// <param name="logger">The logger instance.</param>
	public void Log(bool sending, IMessage message, ReadOnlySpan<byte> bytes, ILogger logger);
}
