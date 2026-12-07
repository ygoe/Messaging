using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Rmp.Internal;

namespace Unclassified.Messaging.Rmp;

/// <summary>
/// The structure of an RMP message.
/// </summary>
[DebuggerDisplay($"{{{nameof(Action)}}}")]
public class RmpMessage : IMessage
{
	#region Request action definitions

	/// <summary>
	/// Defines request message actions.
	/// </summary>
	public static class Actions
	{
		/// <summary>A ping request.</summary>
		public const string Ping = "ping";

		/// <summary>A watchdog request.</summary>
		public const string Watchdog = "watchdog";

		/// <summary>An observe request.</summary>
		public const string Observe = "observe";

		/// <summary>An unobserve request.</summary>
		public const string Unobserve = "unobserve";

		/// <summary>A post request.</summary>
		public const string Post = "post";

		/// <summary>An abort request.</summary>
		public const string Abort = "abort";

		/// <summary>A progress request.</summary>
		public const string Progress = "progress";

		/// <summary>An init request.</summary>
		public const string Init = "init";
	}

	#endregion Request action definitions

	#region General properties

	/// <inheritdoc/>
	[JsonPropertyName("id"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public long? Id { get; set; }

	/// <summary>
	/// Gets or sets the RMP request action.
	/// </summary>
	[JsonPropertyName("action"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public string? Action { get; set; }

	/// <summary>
	/// Gets or sets the error code.
	/// </summary>
	[JsonPropertyName("error"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public string? Error { get; set; }

	/// <summary>
	/// Gets or sets the error message.
	/// </summary>
	[JsonPropertyName("errorMessage"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public string? ErrorMessage { get; set; }

	#endregion General properties

	#region Multi-purpose properties

	/// <summary>
	/// Gets or sets the topic to observe or to post to.
	/// </summary>
	[JsonPropertyName("topic"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public string? Topic { get; set; }

	/// <summary>
	/// Gets or sets the time of the data.
	/// </summary>
	/// <remarks>
	/// The time can be specified as string in ISO 8601 format, as number representing seconds or
	/// milliseconds since UNIX epoch (UNIX/JavaScript timestamp).
	/// </remarks>
	[JsonPropertyName("time"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public JsonNode? Time { get; set; }

	#endregion Multi-purpose properties

	#region Observe/unobserve properties

	/// <summary>
	/// Gets or sets the topic whose observer existence to observe.
	/// </summary>
	[JsonPropertyName("existsTopic"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public string? ExistsTopic { get; set; }

	/// <summary>
	/// Gets or sets the start time of historic data to retrieve.
	/// </summary>
	/// <remarks>
	/// The time can be specified as string in ISO 8601 format, as number representing seconds or
	/// milliseconds since UNIX epoch (UNIX/JavaScript timestamp), or as number representing seconds
	/// before the current time.
	/// </remarks>
	[JsonPropertyName("start"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public JsonNode? Start { get; set; }

	/// <summary>
	/// Gets or sets the end time of historic data to retrieve.
	/// </summary>
	/// <remarks>
	/// The time can be specified as string in ISO 8601 format, as number representing seconds or
	/// milliseconds since UNIX epoch (UNIX/JavaScript timestamp), or as number representing seconds
	/// before the current time.
	/// </remarks>
	[JsonPropertyName("end"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public JsonNode? End { get; set; }

	/// <summary>
	/// Gets or sets the additional start count of historic items to retrieve before now or the
	/// <see cref="Start"/> time.
	/// </summary>
	[JsonPropertyName("startCount"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public int StartCount { get; set; }

	/// <summary>
	/// Gets or sets the additional end count of historic items to retrieve after the
	/// <see cref="End"/> time.
	/// </summary>
	[JsonPropertyName("endCount"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public int EndCount { get; set; }

	/// <summary>
	/// Gets or sets the priority of the observer. Higher values indicate a higher priority.
	/// </summary>
	[JsonPropertyName("priority"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public int Priority { get; set; }

	/// <summary>
	/// Gets or sets a value indicating whether the observer shall be exclusive for the topic.
	/// </summary>
	[JsonPropertyName("exclusive"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public bool Exclusive { get; set; }

	/// <summary>
	/// Gets or sets the required client authorization to notify this observer. If set, no historic
	/// data can be retrieved because its originally posting client is unknown; an observer that
	/// requests history gets an init message with an empty item list instead.
	/// </summary>
	[JsonPropertyName("requireAuth"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public string? RequireAuth { get; set; }

	/// <summary>
	/// Gets or sets the handle of the observer to delete.
	/// </summary>
	[JsonPropertyName("handle"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public long? Handle { get; set; }

	/// <summary>
	/// Gets or sets a value indicating whether the observation was added.
	/// </summary>
	[JsonPropertyName("added"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public bool? Added { get; set; }

	/// <summary>
	/// Gets or sets a value indicating whether the observation was removed.
	/// </summary>
	[JsonPropertyName("removed"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public bool? Removed { get; set; }

	#endregion Observe/unobserve properties

	#region Post properties

	/// <summary>
	/// Gets or sets the data to post.
	/// </summary>
	/// <remarks>
	/// The data can be a single scalar value. If extra data should be posted along with it, the
	/// data must be an object that contains the main value in the "value" property.
	/// </remarks>
	[JsonPropertyName("data"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public JsonNode? Data { get; set; }

	/// <summary>
	/// Gets or sets a value indicating whether the data shall also be posted back to the sender if
	/// it is observing the topic. When sent to an observer, it indicates whether the data was
	/// posted by itself.
	/// </summary>
	[JsonPropertyName("self"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public bool Self { get; set; }

	/// <summary>
	/// Gets or sets a value indicating whether the data shall only be sent to a single observer
	/// with the highest priority and latest time of registration.
	/// </summary>
	[JsonPropertyName("single"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public bool Single { get; set; }

	/// <summary>
	/// Gets or sets a user name to exclusively send the data to.
	/// </summary>
	[JsonPropertyName("user"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public string? User { get; set; }

	/// <summary>
	/// Gets or sets a value indicating whether the sender's user name shall be omitted when
	/// forwarding the data to an observer.
	/// </summary>
	[JsonPropertyName("anonymous"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public bool Anonymous { get; set; }

	/// <summary>
	/// Gets or sets a value indicating whether the sender requests a confirmation from each
	/// observer.
	/// </summary>
	[JsonPropertyName("confirm"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public bool Confirm { get; set; }

	/// <summary>
	/// Gets or sets the maximum time, in seconds, to wait for a confirmation by an observer.
	/// </summary>
	[JsonPropertyName("timeout"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public int? Timeout { get; set; }

	/// <summary>
	/// Gets or sets a value indicating whether the observer has appeared or disappeared.
	/// </summary>
	[JsonPropertyName("exists"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public bool? Exists { get; set; }

	/// <summary>
	/// Gets or sets the observer instance ID that allows the post sender to distinguish responses
	/// and progress reports from multiple observers.
	/// </summary>
	/// <remarks>
	/// The ID is assigned each time a posted item is forwarded to observers. If set, the value is
	/// greater than 0. The value is guaranteed to be unique only within the context of a single
	/// post request; it starts again at 1 for other (also concurrent) post requests.
	/// </remarks>
	[JsonPropertyName("instance"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public int Instance { get; set; }

	#endregion Post properties

	#region Init properties

	/// <summary>
	/// Gets or sets the historic items requested by the observer.
	/// </summary>
	[JsonPropertyName("items"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public JsonArray? Items { get; set; }

	#endregion Init properties

	#region Abort properties

	/// <summary>
	/// Gets or sets the ID of the post message to be aborted.
	/// </summary>
	[JsonPropertyName("postId"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public long? PostId { get; set; }

	#endregion Abort properties

	#region Watchdog properties

	/// <summary>
	/// Gets or sets the watchdog interval, in seconds.
	/// </summary>
	[JsonPropertyName("interval"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public int? Interval { get; set; }

	#endregion Watchdog properties

	/// <inheritdoc/>
	[JsonIgnore]
	public bool IsResponse => string.IsNullOrEmpty(Action);

	/// <inheritdoc/>
	[JsonIgnore]
	public bool IsError => !string.IsNullOrEmpty(Error);

	#region Error condition information

	/// <summary>
	/// Sets the error data in the message.
	/// </summary>
	/// <param name="code">The error code.</param>
	/// <param name="message">The error message.</param>
	public void SetError(RemoteError code, string? message)
	{
		Error = code switch
		{
			RemoteError.Aborted => "aborted",
			RemoteError.InternalError => "internalError",
			RemoteError.InvalidData => "invalidData",
			RemoteError.NotFound => "notFound",
			RemoteError.NotSupported => "notSupported",
			RemoteError.ParseError => "parseError",
			RemoteError.Timeout => "timeout",
			RemoteError.Unauthorized => "unauthorized",
			RemoteError.Watchdog => "watchdog",
			_ => code.ToString(),
		};
		ErrorMessage = message;
	}

	/// <summary>
	/// Gets the <see cref="Exception"/> that represents the error described by the message.
	/// </summary>
	/// <returns>The exception instance that can be thrown.</returns>
	/// <exception cref="InvalidOperationException">Thrown when the message does not indicate an error.</exception>
	public Exception GetException()
	{
		if (string.IsNullOrEmpty(Error))
			throw new InvalidOperationException("The message does not indicate an error condition.");

		var code = Error switch
		{
			"aborted" => RemoteError.Aborted,
			"internalError" => RemoteError.InternalError,
			"invalidData" => RemoteError.InvalidData,
			"notFound" => RemoteError.NotFound,
			"notSupported" => RemoteError.NotSupported,
			"parseError" => RemoteError.ParseError,
			"timeout" => RemoteError.Timeout,
			"unauthorized" => RemoteError.Unauthorized,
			"watchdog" => RemoteError.Watchdog,
			_ => RemoteError.Unknown,
		};
		return new RemoteException(code, ErrorMessage ?? Error);
	}

	#endregion Error condition information

	/// <inheritdoc/>
	public override string? ToString()
	{
		if (!string.IsNullOrEmpty(Action))
		{
			string noResponse = Id == null ? " (no response)" : "";
			string details = Action switch
			{
				Actions.Observe => !string.IsNullOrWhiteSpace(ExistsTopic) ?
					$" exists {ExistsTopic}" :
					$" {Topic}",
				Actions.Unobserve => !string.IsNullOrWhiteSpace(ExistsTopic) ?
					$" exists {ExistsTopic}" :
					Handle != null ? $" #{Handle}" : $" {Topic}",
				Actions.Post when Data != null =>
					$" {Topic}: {Data.ToJsonString(new JsonSerializerOptions { WriteIndented = false })}",
				Actions.Post => $" {Topic}",
				Actions.Init => $" {Topic}",
				Actions.Abort => $" {PostId}",
				Actions.Watchdog => $" {Interval}s",
				_ => ""
			};
			return $"Request{noResponse}: {Action}{details}";
		}
		if (Data != null)
		{
			return $"Data: {Data.ToJsonString(new JsonSerializerOptions { WriteIndented = false })}";
		}
		if (!string.IsNullOrEmpty(Error))
		{
			return $"Error: {Error}, {ErrorMessage}";
		}
		return "Acknowledgement without data";
	}

	/// <summary>
	/// Converts the message into a JSON string.
	/// </summary>
	/// <returns>A JSON string.</returns>
	public string ToJson()
	{
		return JsonSerializer.Serialize(this, SourceGenerationContext.Default.RmpMessage);
	}

	#region Static message creation methods

	/// <summary>
	/// Creates a new message instance from error data.
	/// </summary>
	/// <param name="code">The error code.</param>
	/// <param name="message">The error message.</param>
	/// <returns>The new message.</returns>
	public static RmpMessage FromError(RemoteError code, string? message)
	{
		var msg = new RmpMessage();
		msg.SetError(code, message);
		return msg;
	}

	/// <summary>
	/// Creates a new message instance from an exception.
	/// </summary>
	/// <param name="ex">The exception that shall be transported in the message.</param>
	/// <returns>The new message.</returns>
	public static RmpMessage FromException(Exception ex)
	{
		var msg = new RmpMessage();
		if (ex is RemoteException remoteEx)
		{
			msg.SetError(remoteEx.Code, remoteEx.Message);
		}
		else
		{
			msg.SetError(RemoteError.InternalError, ex.Message);
		}
		return msg;
	}

	#endregion Static message creation methods

	#region DateTime serialization

	/// <summary>
	/// Deserializes a <see cref="DateTime"/> value from a JSON value.
	/// </summary>
	/// <param name="node">The JSON value.</param>
	/// <returns>The interpreted time value.</returns>
	/// <remarks>
	/// The time can be specified as string in ISO 8601 format, as number representing seconds or
	/// milliseconds since UNIX epoch (UNIX/JavaScript timestamp), or as number representing seconds
	/// before the current time. The result is always a UTC time; a string without a zone is taken
	/// as UTC.
	/// </remarks>
	public static DateTime? DeserializeDateTime(JsonNode? node)
	{
		if (node == null)
			return null;
		switch (node.GetValueKind())
		{
			case JsonValueKind.Number:
				long number = (long)node;
				if (number < 500_000_000)   // 15.8 years in seconds, 5.8 days in milliseconds
					return DateTime.UtcNow.AddSeconds(-number);
				if (number < 5_000_000_000)   // 158 years in seconds, 57.8 days in milliseconds
					return DateTime.UnixEpoch.AddSeconds(number);
				else
					return DateTime.UnixEpoch.AddMilliseconds(number);
			case JsonValueKind.String:
				return DateTime.Parse(
					(string)node!,
					CultureInfo.InvariantCulture,
					DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
			default:
				throw new ArgumentException("Invalid DateTime value type.");
		}
	}

	/// <summary>
	/// Serializes a <see cref="DateTime"/> value to a JSON value.
	/// </summary>
	/// <param name="time">The time value.</param>
	/// <returns>The JSON number value as JavaScript timestamp (milliseconds since UNIX epoch).</returns>
	public static JsonNode? SerializeDateTime(DateTime? time)
	{
		if (time == null)
			return null;
		return (long)((DateTime)time - DateTime.UnixEpoch).TotalMilliseconds;
	}

	#endregion DateTime serialization

	#region Timeout serialization

	/// <summary>
	/// The largest confirmation timeout, in seconds, that the router accepts.
	/// </summary>
	/// <remarks>
	/// The router waits with a timer that takes the time in milliseconds as <see cref="int"/>.
	/// </remarks>
	internal const int MaxTimeoutSeconds = int.MaxValue / 1000;

	/// <summary>
	/// Converts a confirmation timeout to the whole seconds of the <see cref="Timeout"/> property,
	/// rounded up.
	/// </summary>
	/// <param name="timeout">The timeout to convert.</param>
	/// <param name="paramName">The parameter name to report if the timeout is out of range.</param>
	/// <returns>The timeout in whole seconds, or null if <paramref name="timeout"/> is null.</returns>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="timeout"/> is zero or negative,
	///   or longer than <see cref="MaxTimeoutSeconds"/>.</exception>
	internal static int? SerializeTimeout(TimeSpan? timeout, string paramName)
	{
		if (timeout == null)
			return null;
		long ticks = timeout.Value.Ticks;
		if (ticks <= 0)
			throw new ArgumentOutOfRangeException(paramName, "The timeout must be positive.");
		if (ticks > MaxTimeoutSeconds * TimeSpan.TicksPerSecond)
			throw new ArgumentOutOfRangeException(paramName, "The timeout is too long.");
		return (int)((ticks + TimeSpan.TicksPerSecond - 1) / TimeSpan.TicksPerSecond);
	}

	#endregion Timeout serialization
}
