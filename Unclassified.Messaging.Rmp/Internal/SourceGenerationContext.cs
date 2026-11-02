using System.Text.Json.Serialization;

namespace Unclassified.Messaging.Rmp.Internal;

/// <summary>
/// The context class for all source-generated JSON serializers.
/// </summary>
[JsonSerializable(typeof(RmpMessage))]
internal partial class SourceGenerationContext : JsonSerializerContext
{
}
