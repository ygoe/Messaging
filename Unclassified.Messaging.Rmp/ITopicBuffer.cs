using Unclassified.Messaging.Infrastructure;

namespace Unclassified.Messaging.Rmp;

/// <summary>
/// Defines a router topic buffer.
/// </summary>
public interface ITopicBuffer : IDisposable
{
	/// <summary>
	/// Gets the topic of the buffer.
	/// </summary>
	public string Topic { get; }

	/// <summary>
	/// Adds a value to the buffer. Implementations must be thread-safe.
	/// </summary>
	/// <param name="postItem">The item to add.</param>
	/// <param name="clientContext">The client that sent the request message. Can be null for
	///   internal calls.</param>
	public void Add(PostItem postItem, ClientContext? clientContext);

	/// <summary>
	/// Gets items from the buffer. Implementations must be thread-safe.
	/// </summary>
	/// <param name="startTime">The earliest time to get items from. If unset, no items are looked
	///   up by time.</param>
	/// <param name="endTime">The latest time to get items up to. If unset, there is no end time
	///   limit.</param>
	/// <param name="startCount">The number of additional items to get before
	///   <paramref name="startTime"/>; if that is unset, the latest items up to
	///   <paramref name="endTime"/> or now.</param>
	/// <param name="endCount">The number of additional items to get after
	///   <paramref name="endTime"/>.</param>
	/// <param name="clientContext">The client that receives the items, if known; otherwise,
	///   null.</param>
	/// <returns>The specified items from the buffer, ordered by time ascending.</returns>
	public IEnumerable<PostItem> GetItems(DateTime? startTime, DateTime? endTime, int startCount, int endCount, ClientContext? clientContext);
}
