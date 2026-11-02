using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Unclassified.Messaging.Rmp.Internal;

namespace Unclassified.Messaging.Rmp;

/// <summary>
/// Defines an item that can be posted to observers.
/// </summary>
[DebuggerDisplay($"{{{nameof(Topic)}}}: {{{nameof(Data)}}}")]
public class PostItem
{
	#region Post item properties used in messages

	/// <summary>
	/// Gets or sets the UTC time of the item.
	/// </summary>
	public DateTime? Time { get; set; }

	/// <summary>
	/// Gets or sets the topic of the item.
	/// </summary>
	public string? Topic { get; set; }

	/// <summary>
	/// Gets or sets the data of the item.
	/// </summary>
	public JsonNode? Data { get; set; }

	/// <summary>
	/// Gets or sets a value indicating whether the item was posted by the observer itself.
	/// </summary>
	public bool Self { get; set; }

	/// <summary>
	/// Gets or sets a value indicating whether the sender requests a confirmation from each
	/// observer.
	/// </summary>
	public bool Confirm { get; set; }

	/// <summary>
	/// Gets or sets a value indicating whether the observer has appeared or disappeared (only set
	/// when observing the existence of a topic observer).
	/// </summary>
	public bool? Exists { get; set; }

	#endregion Post item properties used in messages

	#region Value access members

	/// <summary>
	/// Gets the main value from the item's <see cref="Data"/>. If the data is an object, its
	/// "value" property is returned, otherwise the data itself.
	/// </summary>
	public JsonNode? MainValue
	{
		get
		{
			if (Data == null)
				return null;
			if (Data.GetValueKind() == JsonValueKind.Object)
				return Data["value"];
			return Data;
		}
	}

	/// <summary>
	/// Gets an extra value from the item's <see cref="Data"/> object.
	/// </summary>
	/// <param name="name">The object property to return.</param>
	/// <returns>The extra value if it exists; otherwise, null.</returns>
	public JsonNode? GetValue(string name)
	{
		if (Data?.GetValueKind() == JsonValueKind.Object)
			return Data[name];
		return null;
	}

	#endregion Value access members

	#region Conversions

	/// <inheritdoc/>
	public override string ToString()
	{
		return $"{Time:yyyy-MM-dd'T'HH:mm:ss.fff'Z '}{Topic}: {Data}";
	}

	/// <summary>
	/// Converts a message to a post item or a set of post items for the init action.
	/// </summary>
	/// <param name="message">The message that contains the post data.</param>
	/// <returns>The new post item.</returns>
	public static PostItem FromMessage(RmpMessage message)
	{
		if (message.Items != null)
		{
			return new PostItemSet(
				message.Topic ?? throw new ArgumentException("Missing topic."),
				message.Items
					.Select(FromJsonNode)
					.Where(item => item != null)
					.Cast<PostItem>()
					.ToList());
		}

		return new PostItem
		{
			Time = RmpMessage.DeserializeDateTime(message.Time),
			Topic = message.Topic,
			Data = message.Data,
			Self = message.Self,
			Confirm = message.Confirm,
			Exists = message.Exists
		};
	}

	/// <summary>
	/// Converts a <see cref="JsonObject"/> with post item data from an array of items for the init
	/// action.
	/// </summary>
	/// <param name="node">The array item.</param>
	/// <returns>The new post item.</returns>
	public static PostItem? FromJsonNode(JsonNode? node)
	{
		var message = JsonSerializer.Deserialize(node, SourceGenerationContext.Default.RmpMessage);
		if (message == null || message.Items != null)
			return null;
		return FromMessage(message);
	}

	/// <summary>
	/// Converts the post item to a message.
	/// </summary>
	/// <returns>The new message.</returns>
	public RmpMessage ToMessage()
	{
		return new RmpMessage
		{
			Time = RmpMessage.SerializeDateTime(Time),
			Topic = Topic,
			Data = Data,
			Self = Self,
			Confirm = Confirm,
			Exists = Exists
		};
	}

	/// <summary>
	/// Creates a <see cref="JsonObject"/> that contains the information of this instance. This is
	/// intended to be used in an "init" message that only supports a subset of the available
	/// information.
	/// </summary>
	/// <param name="withTopic">true to include the topic. Should be false for init messages.</param>
	public JsonNode ToJsonNode(bool withTopic)
	{
		var obj = new JsonObject();
		if (withTopic)
			obj["topic"] = Topic;
		obj["data"] = Data?.DeepClone();
		if (Time != null)
			obj["time"] = RmpMessage.SerializeDateTime(Time);
		return obj;
	}

	#endregion Conversions
}

/// <summary>
/// A marker class that enforces the use of a router-internal subclass of <see cref="PostItem"/>.
/// </summary>
internal abstract class InternalPostItem : PostItem
{
}

/// <summary>
/// Defines a collection of items to be posted as initialization of an observer.
/// </summary>
[DebuggerDisplay($"Count = {{{nameof(Items)}.Count}}")]
internal class PostItemSet : InternalPostItem
{
	#region Constructor

	public PostItemSet(string topic, List<PostItem> items)
	{
		Topic = topic;
		Items = items;
	}

	#endregion Constructor

	#region Post item collection properties

	/// <summary>
	/// Gets or sets the ordered items of a single topic.
	/// </summary>
	public List<PostItem> Items { get; }

	#endregion Post item collection properties
}

/// <summary>
/// A <see cref="PostItem"/> with additional data that is only needed for the forwarding operation
/// of the router.
/// </summary>
internal class PostItemEx : InternalPostItem
{
	#region Constructors

	public PostItemEx()
	{
	}

	/// <summary>
	/// Creates a copy of a normal post item.
	/// </summary>
	/// <param name="postItem">The source data.</param>
	public PostItemEx(PostItem postItem)
	{
		Time = postItem.Time;
		Topic = postItem.Topic;
		Data = postItem.Data;
		Self = postItem.Self;
		Confirm = postItem.Confirm;
		Exists = postItem.Exists;
	}

	#endregion Constructors

	/// <summary>
	/// Gets or sets the user name of the original sender of the item.
	/// </summary>
	public string? User { get; set; }

	#region Internal properties for the router

	/// <summary>
	/// Provides a <see cref="Task"/> that completes with a response message of the observer if a
	/// confirmation is requested for this item.
	/// </summary>
	internal TaskCompletionSource<RmpMessage>? ConfirmationResponse { get; set; }

	/// <summary>
	/// Cancels the waiting for a confirmation response by the observers after a timeout.
	/// </summary>
	internal CancellationToken TimeoutCancellationToken { get; set; }

	/// <summary>
	/// Cancels the waiting for a confirmation response by the observers after an abort request.
	/// </summary>
	internal CancellationToken AbortCancellationToken { get; set; }

	/// <summary>
	/// Forwards progress reports from called observers back to the original caller.
	/// </summary>
	internal IProgress<RmpMessage>? Progress { get; set; }

	/// <summary>
	/// Gets or sets the message ID of the originating post request. This is used to report back
	/// progress messages from an observer.
	/// </summary>
	internal long? SenderPostId { get; set; }

	/// <summary>
	/// Gets or sets the observer instance ID. It can be used by a client to distinguish the
	/// responses and progress reports from different observers.
	/// </summary>
	internal int ObserverInstance { get; set; }

	#endregion Internal properties for the router
}
