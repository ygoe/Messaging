using System.Text.Json.Serialization;

namespace Unclassified.Messaging.JsonRpc;

/// <summary>
/// The context class for all source-generated JSON serializers.
/// </summary>
[JsonSerializable(typeof(JsonRpcMessage))]
internal partial class SourceGenerationContext : JsonSerializerContext
{
}
