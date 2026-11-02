using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.Infrastructure;

/// <summary>
/// Contains options for the <see cref="MessagingCore"/> class.
/// </summary>
public class MessagingOptions
{
	/// <summary>
	/// The initial delay before a client reconnect, in milliseconds. The default value is 500.
	/// </summary>
	public int ReconnectMinDelayMs { get; set; } = 500;

	/// <summary>
	/// The maximum delay before a client reconnect, in milliseconds. The default value is 30000.
	/// </summary>
	public int ReconnectMaxDelayMs { get; set; } = 30000;

	/// <summary>
	/// The factor by which to increase the delay time with each client reconnect try. The default
	/// value is 1.2.
	/// </summary>
	/// <remarks>
	/// A small random jitter is added to the delay factor to avoid many clients reconnecting
	/// synchronously all at once after a router outage.
	/// </remarks>
	public double ReconnectDelayFactor { get; set; } = 1.2;

	/// <summary>
	/// The minimum duration of a connection, in milliseconds, after that the reconnect delay will
	/// be reset to its initial value. This avoids repeated quick reconnects when the connection did
	/// not survive long enough to be considered successful. The default value is 10000.
	/// </summary>
	public int ReconnectResetAfterConnectionDurationMs { get; set; } = 10000;

	/// <summary>
	/// The wait time to collect more data to send, in milliseconds. The default value is 20.
	/// </summary>
	public int SendBufferWaitMs { get; set; } = 20;

	/// <summary>
	/// The maximum time to wait after the first buffered data, in milliseconds. The default value
	/// is 500.
	/// </summary>
	public int SendBufferMaxWaitMs { get; set; } = 500;

	/// <summary>
	/// The maximum number of bytes to buffer and send together. The default value is 10000.
	/// </summary>
	public int SendBufferMaxSize { get; set; } = 10_000;

	/// <summary>
	/// The maximum number of concurrent client connections for the entire server. The default value
	/// of 0 disables the limit.
	/// </summary>
	public int MaxTotalConnections { get; set; }

	/// <summary>
	/// The maximum number of concurrent connections from a single client, identified by its
	/// <see cref="IConnection.Address"/>. The default value of 0 disables the limit.
	/// </summary>
	public int MaxConnectionsPerClient { get; set; }

	/// <summary>
	/// The maximum message size that can be received, in bytes. If a message is longer, the
	/// connection is closed. The default value of 0 disables the limit.
	/// </summary>
	public int MaxReceiveSize { get; set; }
}
