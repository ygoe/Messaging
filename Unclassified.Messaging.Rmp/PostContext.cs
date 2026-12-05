using System.Text.Json.Nodes;

namespace Unclassified.Messaging.Rmp;

/// <summary>
/// Provides data for a post handler.
/// </summary>
public readonly struct PostContext
{
	/// <summary>
	/// The payload data or parameters for this post call.
	/// </summary>
	public required PostItem PostItem { get; init; }

	/// <summary>
	/// A cancellation token used to propagate notification that this post call was canceled by the
	/// caller.
	/// </summary>
	public required CancellationToken CancellationToken { get; init; }

	/// <summary>
	/// An <see cref="IProgress{T}"/> instance that can be used to report progress of the post call.
	/// </summary>
	public required IProgress<JsonNode> Progress { get; init; }
}
