using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Infrastructure;

namespace Unclassified.Messaging.JsonRpc;

internal class JsonRpcSerializerFactory : ISerializerFactory
{
	private readonly JsonMessageFraming framing;

	public JsonRpcSerializerFactory(JsonMessageFraming framing)
	{
		this.framing = framing;
	}

	public IHandshakeSerializer? CreateHandshakeSerializer(ClientContext clientContext)
	{
		return null;
	}

	public IMessageSerializer CreateMessageSerializer(string? type)
	{
		return new JsonMessageSerializer<JsonRpcMessage>(SourceGenerationContext.Default.JsonRpcMessage, framing);
	}
}
