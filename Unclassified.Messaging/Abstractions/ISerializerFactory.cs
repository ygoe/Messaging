using Unclassified.Messaging.Infrastructure;

namespace Unclassified.Messaging.Abstractions;

/// <summary>
/// Creates instances of the serializers that are used for communication.
/// </summary>
public interface ISerializerFactory
{
	/// <summary>
	/// Creates a handshake serializer.
	/// </summary>
	/// <param name="clientContext">The connection to use the handshake serializer for.</param>
	public IHandshakeSerializer? CreateHandshakeSerializer(ClientContext clientContext);

	/// <summary>
	/// Creates a message serializer.
	/// </summary>
	/// <param name="type">The serialization type to use.</param>
	public IMessageSerializer CreateMessageSerializer(string? type);
}
