using System.Security.Principal;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Infrastructure;

namespace Unclassified.Messaging.Rmp.Internal;

/// <summary>
/// Creates instances of the serializers that are used for RMP communication.
/// </summary>
internal class RmpSerializerFactory : ISerializerFactory
{
	private readonly bool isServer;

	/// <summary>
	/// Initializes a new instance of the <see cref="RmpSerializerFactory"/> class.
	/// </summary>
	/// <param name="isServer">true if the instance is used in a router; false for a client.</param>
	public RmpSerializerFactory(bool isServer)
	{
		this.isServer = isServer;
	}

	/// <summary>
	/// A delegate that returns the authentication methods to offer to a client in a server
	/// handshake. If the returned value is null or empty, no authentication methods are offered.
	/// </summary>
	public Func<ClientContext, IIdentity?, string[]?>? GetAuthMethods { get; set; }

	/// <summary>
	/// A delegate that validates a received handshake.
	/// See <see cref="IHandshakeSerializer.ValidateReceivedHandshake"/> for more information.
	/// </summary>
	public Func<RmpHandshakeSerializer, ClientContext, Task<bool>>? ValidateReceivedHandshake { get; set; }

	public IHandshakeSerializer? CreateHandshakeSerializer(ClientContext clientContext)
	{
		return new RmpHandshakeSerializer(
			isServer,
			GetAuthMethods?.Invoke(clientContext, ((RmpClientContext)clientContext).Identity),
			ValidateReceivedHandshake);
	}

	public IMessageSerializer CreateMessageSerializer(string? type)
	{
		return type switch
		{
			"json" => new JsonMessageSerializer<RmpMessage>(
				SourceGenerationContext.Default.RmpMessage, JsonMessageFraming.Plain),
			_ => throw new NotImplementedException($"Unknown serializer type: {type}"),
		};
	}
}
