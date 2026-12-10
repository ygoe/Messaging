using System.Diagnostics;
using System.Net;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp.Internal;
using Unclassified.Messaging.Rmp.Util;
using Unclassified.Messaging.Util;

namespace Unclassified.Messaging.Rmp;

/// <summary>
/// Connects to an RMP router and sends and receives messages.
/// </summary>
public class RmpClient : IAsyncDisposable
{
	#region Delegates

	/// <summary>
	/// A delegate that receives a post item and returns a result value.
	/// </summary>
	/// <param name="postContext">The post context.</param>
	/// <returns>An optional value that represents the result of the operation.</returns>
	public delegate Task<JsonNode?> PostHandlerDelegate(PostContext postContext);

	#endregion Delegates

	#region Private data

	private readonly MessagingCore client;
	private readonly ILogger? logger;
	private readonly List<ObserveData> desiredObservations = [];

	/// <summary>
	/// The existence observations to restore after a reconnect, by topic.
	/// </summary>
	/// <remarks>
	/// The router returns no handle for an existence observation and unobserves it by its topic.
	/// </remarks>
	private readonly Dictionary<string, ObserveData> desiredExistenceObservations = [];

	private readonly Dictionary<string, PostHandlerDelegate> postHandlers = [];
	private readonly Dictionary<string, PostHandlerDelegate> existHandlers = [];
	private readonly Dictionary<long, CancellationTokenSource> activePostCancellations = [];
	private readonly Dictionary<long, IProgress<RmpMessage>> activePostProgresses = [];
	private Task? clientTask;
	private RmpClientContext? currentClientContext;

	/// <summary>
	/// The desired watchdog send interval, in seconds; 0 if disabled.
	/// </summary>
	private int desiredWatchdogSendInterval;

	/// <summary>
	/// Indicates whether a connection of this client has completed its handshake.
	/// </summary>
	private bool hasCompletedHandshake;

	private sealed class ObserveData
	{
		/// <summary>
		/// The handle of the observation on the current connection, or null while it is not
		/// restored on it.
		/// </summary>
		/// <remarks>
		/// The router counts the handles per connection, so a handle of an earlier connection can
		/// belong to another observation on the current one.
		/// </remarks>
		public long? Handle;

		public required string Topic;
		public bool Existence;

		/// <summary>
		/// The time in milliseconds that the requested history starts before the observe request,
		/// or 0 for no start time.
		/// </summary>
		public long RelativeStart;

		/// <summary>
		/// The time in milliseconds that the requested history ends before the observe request,
		/// or null for no end time.
		/// </summary>
		public long? RelativeEnd;

		public int StartCount;
		public int EndCount;
		public int Priority;
		public bool Exclusive;
		public string? Auth;
		public PostHandlerDelegate? Handler;

		public DateTime? StartTime =>
			RelativeStart != 0 ? DateTime.UtcNow.AddMilliseconds(-RelativeStart) : null;

		public DateTime? EndTime =>
			RelativeEnd != null ? DateTime.UtcNow.AddMilliseconds(-(long)RelativeEnd) : null;
	}

	#endregion Private data

	#region Constructors

	/// <summary>
	/// Creates an RMP client.
	/// </summary>
	/// <param name="options">Options.</param>
	/// <param name="authenticate">A callback that fills out the authentication fields in the client
	///   handshake.</param>
	/// <param name="onHandshakeConfirmation">A callback that inspects the handshake confirmation
	///   received from the router.</param>
	/// <param name="logger">The logger.</param>
	public RmpClient(
		MessagingOptions? options = null,
		Func<RmpHandshakeSerializer, ClientContext, Task>? authenticate = null,
		Func<RmpHandshakeSerializer, ClientContext, Task>? onHandshakeConfirmation = null,
		ILogger? logger = null)
	{
		this.logger = logger;
		var serializerFactory = new RmpSerializerFactory(false)
		{
			ValidateReceivedHandshake = async (handshakeSerializer, clientContext) =>
			{
				if (handshakeSerializer.Step == 1)
				{
					if (handshakeSerializer.ReceivedData?.AuthenticationMethods?.Length > 0)
					{
						if (authenticate != null)
							await authenticate(handshakeSerializer, clientContext).ConfigureAwait(false);
					}
				}
				else
				{
					if (onHandshakeConfirmation != null)
						await onHandshakeConfirmation(handshakeSerializer, clientContext).ConfigureAwait(false);
				}
				return true;
			},
		};
		client = new MessagingCore(
			new RmpClientContextFactory(),
			serializerFactory,
			requestHandler: HandleRequest,
			connectionHandler: HandleConnection,
			sendHandler: HandleDataSent,
			receiveHandler: HandleDataReceived,
			options: options,
			logger: logger);
	}

	#endregion Constructors

	#region Connect and disconnect

	/// <summary>
	/// Starts connecting to the RMP router over a TCP connection.
	/// </summary>
	/// <param name="host">The address of the router to connect to.</param>
	/// <param name="port">The TCP port of the router to connect to.</param>
	public void ConnectTcp(string host, int port)
	{
		if (clientTask != null)
			throw new InvalidOperationException("The client was already started.");

		var connectionFactory = new TcpConnectionFactory(host, port);
		clientTask = client.RunClient(connectionFactory);
	}

	/// <summary>
	/// Starts connecting to the RMP router over a web socket connection.
	/// </summary>
	/// <param name="uri">The address of the router to connect to.</param>
	/// <param name="cookies">The cookies to send with each connection request, e.g. a session
	///   cookie from a preceding login.</param>
	public void ConnectWebSocket(string uri, CookieContainer? cookies = null)
	{
		if (clientTask != null)
			throw new InvalidOperationException("The client was already started.");

		var connectionFactory = new WebSocketConnectionFactory(uri) { Cookies = cookies };
		clientTask = client.RunClient(connectionFactory);
	}

	/// <summary>
	/// Starts a client that is using a <see cref="LoopbackConnection"/> to the
	/// <see cref="RmpRouter"/>.
	/// </summary>
	/// <returns>The internal connection to the router.</returns>
	internal LoopbackConnection ConnectLoopback()
	{
		if (clientTask != null)
			throw new InvalidOperationException("The client was already started.");

		var connectionFactory = new LoopbackConnectionFactory();
		clientTask = client.RunClient(connectionFactory);
		return connectionFactory.Connection;
	}

	/// <summary>
	/// Gets a <see cref="Task"/> that completes when the client is connected and the handshake is
	/// complete, so the connection can be used.
	/// </summary>
	/// <remarks>
	/// The task completes at the handshake, before the observations are restored after a
	/// reconnect. The <see cref="Connected"/> event marks the restore being done.
	/// </remarks>
	public Task ConnectedTask
	{
		get
		{
			return Task.Run(async () =>
			{
				while (true)
				{
					await client.ClientConnected.ConfigureAwait(false);
					try
					{
						await client.ClientHandshakeComplete.ConfigureAwait(false);
					}
					catch (InvalidOperationException)
					{
						// Disconnected before handshake could be awaited.
						// Try again with the next connection.
						continue;
					}
					break;
				}
			});
		}
	}

	/// <summary>
	/// Occurs after every completed handshake once the restore of the observations is done, also
	/// on the first connection, where there is nothing to restore.
	/// </summary>
	/// <remarks>
	/// The event is raised on a thread pool thread. An exception of a handler is logged and does
	/// not affect the connection.
	/// </remarks>
	public event EventHandler<RmpClientConnectedEventArgs>? Connected;

	/// <summary>
	/// Stops the client and disconnects from the router.
	/// </summary>
	public async ValueTask DisposeAsync()
	{
		client.Stop();
		if (clientTask != null)
			await clientTask.ConfigureAwait(false);
		GC.SuppressFinalize(this);
	}

	#endregion Connect and disconnect

	#region Watchdog properties

	/// <summary>
	/// Gets the time in UTC of the last observed network traffic (sent or received).
	/// </summary>
	public DateTime? LastTrafficTime => client.GetLastTrafficTime();

	/// <summary>
	/// Gets the time in UTC of the last sent network traffic.
	/// </summary>
	public DateTime? LastSentTime => client.GetLastSentTime();

	/// <summary>
	/// Gets the time in UTC of the last received network traffic.
	/// </summary>
	public DateTime? LastReceivedTime => client.GetLastReceivedTime();

	/// <summary>
	/// Gets the watchdog interval specified by the client towards the router.
	/// </summary>
	public int WatchdogSendIntervalSeconds => currentClientContext?.WatchdogSendIntervalSeconds ?? 0;

	/// <summary>
	/// Gets a value indicating whether the client has enabled the watchdog towards the router.
	/// </summary>
	public bool IsWatchdogSendEnabled => WatchdogSendIntervalSeconds != 0;

	/// <summary>
	/// Gets the watchdog interval specified by the router towards the client.
	/// </summary>
	public int WatchdogReceiveIntervalSeconds => currentClientContext?.WatchdogReceiveIntervalSeconds ?? 0;

	/// <summary>
	/// Gets a value indicating whether the router has enabled the watchdog towards the client.
	/// </summary>
	public bool IsWatchdogReceiveEnabled => WatchdogReceiveIntervalSeconds != 0;

	#endregion Watchdog properties

	#region Request methods

	/// <summary>
	/// Sends a ping request to the router, waits for the response and measures the roundtrip time
	/// and system time difference to the router.
	/// </summary>
	/// <param name="count">The number of ping requests to send. The first requests will not be
	///   considered for the time measurements.</param>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	/// <returns>The last response message, extended with the data fields "rtt" (roundtrip time in
	///   milliseconds) and "diff" (difference between local and router time in milliseconds).</returns>
	public async Task<RmpMessage> Ping(int count = 1, CancellationToken cancellationToken = default)
	{
		ArgumentOutOfRangeException.ThrowIfLessThan(count, 1);

		await client.ClientHandshakeComplete.ConfigureAwait(false);
		RmpMessage? response = null;
		var stopwatch = new Stopwatch();
		for (int round = 1; round <= count; round++)
		{
			if (round >= 2)
				await Task.Delay(1000, cancellationToken).ConfigureAwait(false);
			if (round <= 3)
				stopwatch.Restart();
			else
				stopwatch.Start();
			var message = new RmpMessage
			{
				Action = RmpMessage.Actions.Ping
			};
			response = (RmpMessage)await client.SendWithResponse(message, cancellationToken: cancellationToken).ConfigureAwait(false);
			stopwatch.Stop();
		}
		long rtt = (long)stopwatch.Elapsed.TotalMilliseconds / Math.Max(1, count - 2);
		response!.Data ??= new JsonObject();
		response.Data["rtt"] = rtt;
		if (response.Time != null)
		{
			var routerTime = (DateTime)RmpMessage.DeserializeDateTime(response.Time)!;
			response.Data["diff"] = (long)(DateTime.UtcNow - routerTime.AddMilliseconds(rtt / 2)).TotalMilliseconds;
		}
		return response;
	}

	/// <summary>
	/// Sets the connection watchdog interval, informs the router and waits for the response.
	/// </summary>
	/// <param name="intervalSeconds">The watchdog interval, in seconds.</param>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	/// <returns>The response message.</returns>
	public async Task<RmpMessage> Watchdog(int intervalSeconds, CancellationToken cancellationToken = default)
	{
		ArgumentOutOfRangeException.ThrowIfNegative(intervalSeconds);
		// Timer supports max. ~24.8 days with Int32 milliseconds
		ArgumentOutOfRangeException.ThrowIfGreaterThan(intervalSeconds, 20 * 86400);

		await client.ClientHandshakeComplete.ConfigureAwait(false);
		var message = new RmpMessage
		{
			Action = RmpMessage.Actions.Watchdog,
			Interval = intervalSeconds
		};
		desiredWatchdogSendInterval = intervalSeconds;
		currentClientContext?.SetWatchdogSendTimer(intervalSeconds);
		return (RmpMessage)await client.SendWithResponse(message, cancellationToken: cancellationToken).ConfigureAwait(false);
	}

	/// <summary>
	/// Sends an observe request to the router and waits for the response.
	/// </summary>
	/// <param name="topic">The topic (pattern) to observe.</param>
	/// <param name="startTime">The start time of historic data to retrieve.</param>
	/// <param name="endTime">The end time of historic data to retrieve.</param>
	/// <param name="startCount">The additional start count of historic items to retrieve before now
	///   or the <paramref name="startTime"/>.</param>
	/// <param name="endCount">The additional end count of historic items to retrieve after the
	///   <paramref name="endTime"/>.</param>
	/// <param name="priority">The priority of the observer. Higher values indicate a higher priority.</param>
	/// <param name="exclusive">Specifies whether the observer shall be exclusive for the topic.</param>
	/// <param name="auth">The required client authorization to notify this observer.</param>
	/// <param name="autoRestore">Specifies whether the observation will be restored on reconnect.</param>
	/// <param name="handler">A delegate that is called for all post items received for this topic,
	///   and once with the requested historic items in <see cref="PostContext.HistoryItems"/>.
	///   No topic pattern allowed when using this.</param>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	/// <returns>The response message.</returns>
	/// <remarks>
	/// Overlapping observe and unobserve requests of the same topic, including the automatic restore
	/// after a reconnect, end in an undefined state. Await a request before sending a contradicting
	/// one, and change observations after a reconnect only once <see cref="Connected"/> was raised.
	/// </remarks>
	public async Task<RmpMessage> Observe(
		string topic,
		DateTime? startTime = null,
		DateTime? endTime = null,
		int startCount = 0,
		int endCount = 0,
		int priority = 0,
		bool exclusive = false,
		string? auth = null,
		bool autoRestore = true,
		PostHandlerDelegate? handler = null,
		CancellationToken cancellationToken = default)
	{
		if (string.IsNullOrWhiteSpace(topic))
			throw new ArgumentException("Missing topic.");
		if (handler != null && !new Glob(topic).IsFixed)
			throw new ArgumentException("Topic must not be a pattern when using a handler function.");

		await client.ClientHandshakeComplete.ConfigureAwait(false);
		var message = new RmpMessage
		{
			Action = RmpMessage.Actions.Observe,
			Topic = topic,
			Start = RmpMessage.SerializeDateTime(startTime),
			End = RmpMessage.SerializeDateTime(endTime),
			StartCount = startCount,
			EndCount = endCount,
			Priority = priority,
			Exclusive = exclusive,
			RequireAuth = auth
		};
		var now = DateTime.UtcNow;
		long relativeStart = 0;
		if (startTime != null)
			relativeStart = (long)(now - (DateTime)startTime).TotalMilliseconds;
		long? relativeEnd = null;
		if (endTime != null)
			relativeEnd = (long)(now - (DateTime)endTime).TotalMilliseconds;
		var response = await SendObserveRequest(message, postHandlers, topic, handler, cancellationToken)
			.ConfigureAwait(false);
		if (autoRestore && response.Handle != null)
		{
			SetDesiredObservation(
				new ObserveData
				{
					Topic = topic,
					RelativeStart = relativeStart,
					RelativeEnd = relativeEnd,
					StartCount = startCount,
					EndCount = endCount,
					Priority = priority,
					Exclusive = exclusive,
					Auth = auth,
					Handler = handler
				},
				(long)response.Handle);
		}
		return response;
	}

	/// <summary>
	/// Sends an observe request to the router and waits for the response.
	/// </summary>
	/// <param name="topic">The topic whose observer existence to observe.</param>
	/// <param name="autoRestore">Specifies whether the observation will be restored on reconnect.</param>
	/// <param name="handler">A delegate that is called for all post items received for this topic.
	///    No topic pattern allowed when using this.</param>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	/// <returns>The response message.</returns>
	/// <remarks>
	/// Overlapping observe and unobserve requests of the same topic, including the automatic restore
	/// after a reconnect, end in an undefined state. Await a request before sending a contradicting
	/// one, and change observations after a reconnect only once <see cref="Connected"/> was raised.
	/// </remarks>
	public async Task<RmpMessage> ObserveExists(
		string topic,
		bool autoRestore = true,
		PostHandlerDelegate? handler = null,
		CancellationToken cancellationToken = default)
	{
		if (string.IsNullOrWhiteSpace(topic))
			throw new ArgumentException("Missing topic.");
		if (!new Glob(topic).IsFixed)
			throw new ArgumentException("Topic must not be a pattern for existence observers.");

		await client.ClientHandshakeComplete.ConfigureAwait(false);
		var message = new RmpMessage
		{
			Action = RmpMessage.Actions.Observe,
			ExistsTopic = topic
		};
		var response = await SendObserveRequest(message, existHandlers, topic, handler, cancellationToken)
			.ConfigureAwait(false);
		if (autoRestore)
			SetDesiredExistenceObservation(topic, handler);
		return response;
	}

	/// <summary>
	/// Sends an observe request to the router with the handler for its topic registered beforehand,
	/// and waits for the response.
	/// </summary>
	/// <param name="message">The observe request.</param>
	/// <param name="handlers">The handlers to register the <paramref name="handler"/> in.</param>
	/// <param name="topic">The observed topic.</param>
	/// <param name="handler">The handler of the topic, or null to keep the registered handlers.</param>
	/// <param name="cancellationToken">When cancelled, the response will no longer be awaited.</param>
	/// <returns>The response message.</returns>
	/// <remarks>
	/// The router can send the first items of the new observation, the requested history or the
	/// current existence of an observer, before its response to the observe request. If the request
	/// fails, the handler that was registered for the topic before is restored.
	/// </remarks>
	private async Task<RmpMessage> SendObserveRequest(
		RmpMessage message,
		Dictionary<string, PostHandlerDelegate> handlers,
		string topic,
		PostHandlerDelegate? handler,
		CancellationToken cancellationToken)
	{
		PostHandlerDelegate? previousHandler = null;
		if (handler != null)
		{
			lock (handlers)
			{
				handlers.TryGetValue(topic, out previousHandler);
				handlers[topic] = handler;
			}
		}
		try
		{
			return (RmpMessage)await client
				.SendWithResponse(message, cancellationToken: cancellationToken)
				.ConfigureAwait(false);
		}
		catch
		{
			if (handler != null)
			{
				RestoreHandler(handlers, topic, handler, previousHandler);
			}
			throw;
		}
	}

	/// <summary>
	/// Replaces the handler of a failed observe request with the handler that was registered for the
	/// topic before, unless another request has replaced it in the meantime.
	/// </summary>
	private static void RestoreHandler(
		Dictionary<string, PostHandlerDelegate> handlers,
		string topic,
		PostHandlerDelegate failedHandler,
		PostHandlerDelegate? previousHandler)
	{
		lock (handlers)
		{
			if (!handlers.TryGetValue(topic, out var currentHandler) || currentHandler != failedHandler)
				return;
			if (previousHandler != null)
				handlers[topic] = previousHandler;
			else
				handlers.Remove(topic);
		}
	}

	/// <summary>
	/// Keeps an observation for the restore after a reconnect under its handle on the current
	/// connection, in place of any other observation with the same handle.
	/// </summary>
	/// <param name="observation">The observation, new or restored.</param>
	/// <param name="handle">The handle that the router has returned for the observation.</param>
	private void SetDesiredObservation(ObserveData observation, long handle)
	{
		lock (desiredObservations)
		{
			desiredObservations.RemoveAll(o => o != observation && o.Handle == handle);
			observation.Handle = handle;
			if (!desiredObservations.Contains(observation))
				desiredObservations.Add(observation);
		}
	}

	/// <summary>
	/// Keeps an existence observation for the restore after a reconnect.
	/// </summary>
	/// <param name="topic">The topic whose observer existence is observed.</param>
	/// <param name="handler">The handler of the topic, or null to keep the handler of the existing
	///   existence observation of the topic.</param>
	/// <remarks>
	/// The observation is kept whether the router has added it or not: the router does not add it
	/// again when the client already observes the existence of the topic, e.g. without automatic
	/// restore.
	/// </remarks>
	private void SetDesiredExistenceObservation(string topic, PostHandlerDelegate? handler)
	{
		lock (desiredExistenceObservations)
		{
			desiredExistenceObservations.TryGetValue(topic, out var previousObservation);
			desiredExistenceObservations[topic] = new ObserveData
			{
				Topic = topic,
				Existence = true,
				Handler = handler ?? previousObservation?.Handler
			};
		}
	}

	/// <summary>
	/// Sends an unobserve request to the router and waits for the response.
	/// </summary>
	/// <param name="topic">The topic (pattern) to stop observing.</param>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	/// <returns>The response message.</returns>
	/// <remarks>
	/// Overlapping observe and unobserve requests of the same topic, including the automatic restore
	/// after a reconnect, end in an undefined state. Await a request before sending a contradicting
	/// one, and change observations after a reconnect only once <see cref="Connected"/> was raised.
	/// </remarks>
	public async Task<RmpMessage> Unobserve(string topic, CancellationToken cancellationToken = default)
	{
		await client.ClientHandshakeComplete.ConfigureAwait(false);
		var message = new RmpMessage
		{
			Action = RmpMessage.Actions.Unobserve,
			Topic = topic
		};
		var response = (RmpMessage)await client.SendWithResponse(message, cancellationToken: cancellationToken).ConfigureAwait(false);
		if (response.Handle != null)
		{
			lock (desiredObservations)
			{
				desiredObservations.RemoveAll(o => o.Handle == response.Handle);
			}
		}
		if (!string.IsNullOrWhiteSpace(response.Topic))
		{
			lock (postHandlers)
			{
				postHandlers.Remove(response.Topic);
			}
		}
		return response;
	}

	/// <summary>
	/// Sends an unobserve request to the router and waits for the response.
	/// </summary>
	/// <param name="handle">The handle provided from a previous observe request.</param>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	/// <returns>The response message.</returns>
	/// <remarks>
	/// Overlapping observe and unobserve requests of the same topic, including the automatic restore
	/// after a reconnect, end in an undefined state. Await a request before sending a contradicting
	/// one, and change observations after a reconnect only once <see cref="Connected"/> was raised.
	/// </remarks>
	public async Task<RmpMessage> Unobserve(int handle, CancellationToken cancellationToken = default)
	{
		await client.ClientHandshakeComplete.ConfigureAwait(false);
		var message = new RmpMessage
		{
			Action = RmpMessage.Actions.Unobserve,
			Handle = handle
		};
		var response = (RmpMessage)await client.SendWithResponse(message, cancellationToken: cancellationToken).ConfigureAwait(false);
		if (response.Handle != null)
		{
			lock (desiredObservations)
			{
				desiredObservations.RemoveAll(o => o.Handle == response.Handle);
			}
		}
		if (!string.IsNullOrWhiteSpace(response.Topic))
		{
			lock (postHandlers)
			{
				postHandlers.Remove(response.Topic);
			}
		}
		return response;
	}

	/// <summary>
	/// Sends an unobserve request to the router and waits for the response.
	/// </summary>
	/// <param name="topic">The topic whose observer existence to stop observing.</param>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	/// <returns>The response message.</returns>
	/// <remarks>
	/// Overlapping observe and unobserve requests of the same topic, including the automatic restore
	/// after a reconnect, end in an undefined state. Await a request before sending a contradicting
	/// one, and change observations after a reconnect only once <see cref="Connected"/> was raised.
	/// </remarks>
	public async Task<RmpMessage> UnobserveExists(string topic, CancellationToken cancellationToken = default)
	{
		await client.ClientHandshakeComplete.ConfigureAwait(false);
		var message = new RmpMessage
		{
			Action = RmpMessage.Actions.Unobserve,
			ExistsTopic = topic
		};
		var response = (RmpMessage)await client.SendWithResponse(message, cancellationToken: cancellationToken).ConfigureAwait(false);
		lock (desiredExistenceObservations)
		{
			desiredExistenceObservations.Remove(topic);
		}
		// The router answers an existence unobserve without a topic
		lock (existHandlers)
		{
			existHandlers.Remove(topic);
		}
		return response;
	}

	/// <summary>
	/// Sends a post request to the router and waits for the response.
	/// </summary>
	/// <param name="topic">The topic to post to.</param>
	/// <param name="data">The data to post to the topic.</param>
	/// <param name="time">The time of the data.</param>
	/// <param name="self">Specifies whether the data shall also be posted back to the sender if it
	///   is observing the topic.</param>
	/// <param name="single">Specifies whether the data shall only be sent to a single observer with
	///   the highest priority and latest time of registration.</param>
	/// <param name="user">The user name to exclusively send the data to.</param>
	/// <param name="anonymous">Specifies whether the sender's user name shall be omitted when
	///   forwarding the data to an observer.</param>
	/// <param name="confirm">Specifies whether the sender requests a confirmation from each
	///   observer.</param>
	/// <param name="timeout">The maximum time to wait for a confirmation by an observer, rounded up
	///   to whole seconds. It must be positive and at most 2147483 seconds (about 24.8 days). If
	///   elapsed without a received response from an observer, the response from the observer will
	///   not be awaited anymore and this post request will return. There will be an error response
	///   for each timed out observer. The other responses received from observers in time are also
	///   provided.</param>
	/// <param name="progress">A progress handler that will be called for each progress message sent
	///   by a called observer. If unset, incoming progress messages will be ignored.</param>
	/// <param name="abortCancellationToken">When cancelled, an abort request will be sent to the
	///   router to tell the observers to abort their work. This will not cancel the returned Task.
	///   The Task is only completed with the actual responses from all observers. This is a
	///   cooperative abort scheme and the observers have to send their final response on
	///   abortion.</param>
	/// <param name="cancellationToken">When cancelled, the response will no longer be awaited.</param>
	/// <returns>The response message with result data.</returns>
	public async Task<RmpMessage> Post(
		string topic,
		JsonNode? data = null,
		DateTime? time = null,
		bool self = false,
		bool single = false,
		string? user = null,
		bool anonymous = false,
		bool confirm = false,
		TimeSpan? timeout = null,
		IProgress<RmpMessage>? progress = null,
		CancellationToken abortCancellationToken = default,
		CancellationToken cancellationToken = default)
	{
		int? timeoutSeconds = RmpMessage.SerializeTimeout(timeout, nameof(timeout));
		await client.ClientHandshakeComplete.ConfigureAwait(false);
		var message = new RmpMessage
		{
			Action = RmpMessage.Actions.Post,
			Topic = topic,
			Data = data,
			Time = RmpMessage.SerializeDateTime(time),
			Self = self,
			Single = single,
			User = user,
			Anonymous = anonymous,
			Confirm = confirm,
			Timeout = timeoutSeconds
		};

		void Abort()
		{
			SendAbort().Forget(logger);
		}

		async Task SendAbort()
		{
			var abortMessage = new RmpMessage
			{
				Action = RmpMessage.Actions.Abort,
				PostId = message.Id
			};
			await client
				.SendWithoutResponse(abortMessage, cancellationToken: CancellationToken.None)
				.ConfigureAwait(false);
		}

		if (progress != null)
		{
			message.Id = client.ValidateConnection().GetNextMessageId();
			lock (activePostProgresses)
			{
				activePostProgresses[(long)message.Id] = progress;
			}
		}
		try
		{
			using (abortCancellationToken.Register(Abort))
			{
				return (RmpMessage)await client.SendWithResponse(message, cancellationToken: cancellationToken).ConfigureAwait(false);
			}
		}
		finally
		{
			if (progress != null)
			{
				lock (activePostProgresses)
				{
					activePostProgresses.Remove((long)message.Id!);
				}
			}
		}
	}

	#endregion Request methods

	#region Connection event handlers

	/// <summary>
	/// Handles an opened or closed connection.
	/// </summary>
	/// <param name="state">The new connection state.</param>
	/// <param name="clientContext">The connection to the router.</param>
	private Task HandleConnection(ConnectionState state, ClientContext clientContext)
	{
		var rmpClientContext = (RmpClientContext)clientContext;
		switch (state)
		{
			case ConnectionState.Connected:
				currentClientContext = rmpClientContext;
				logger?.LogInformation("Connected to router");
				break;
			case ConnectionState.HandshakeComplete:
				rmpClientContext.IsReconnected = hasCompletedHandshake;
				hasCompletedHandshake = true;
				Task.Run(() => RestoreObservations(clientContext)).Forget(logger);
				Task.Run(RestoreWatchdog).Forget(logger);
				break;
			case ConnectionState.Restored:
			case ConnectionState.PartiallyRestored:
				RaiseConnected(
					new RmpClientConnectedEventArgs
					{
						IsReconnected = rmpClientContext.IsReconnected,
						IsRestored = state == ConnectionState.Restored
					});
				break;
			case ConnectionState.Disconnected:
				logger?.LogInformation("Disconnected from router");
				lock (postHandlers)
				{
					postHandlers.Clear();
				}
				lock (existHandlers)
				{
					existHandlers.Clear();
				}
				rmpClientContext.GoodBye();
				currentClientContext = null;
				break;
		}
		return Task.CompletedTask;
	}

	/// <summary>
	/// Raises the <see cref="Connected"/> event and logs an exception of a handler.
	/// </summary>
	private void RaiseConnected(RmpClientConnectedEventArgs args)
	{
		try
		{
			Connected?.Invoke(this, args);
		}
		catch (Exception ex)
		{
			logger?.LogError(ex, "Connected event handler failed");
		}
	}

	/// <summary>
	/// Called whenever data was sent.
	/// </summary>
	/// <param name="clientContext">The connection to the router.</param>
	private Task HandleDataSent(ClientContext clientContext)
	{
		((RmpClientContext)clientContext).UpdateWatchdogSendTimer();
		return Task.CompletedTask;
	}

	/// <summary>
	/// Called whenever data was received.
	/// </summary>
	/// <param name="clientContext">The connection to the router.</param>
	private Task HandleDataReceived(ClientContext clientContext)
	{
		((RmpClientContext)clientContext).UpdateWatchdogReceiveTimer();
		return Task.CompletedTask;
	}

	private async Task RestoreObservations(ClientContext clientContext)
	{
		List<ObserveData> observations;
		lock (desiredObservations)
		{
			foreach (var observation in desiredObservations)
			{
				observation.Handle = null;
			}
			observations = [.. desiredObservations];
		}
		lock (desiredExistenceObservations)
		{
			observations.AddRange(desiredExistenceObservations.Values);
		}
		bool[] areRestored = await Task.WhenAll(observations.Select(RestoreObservation))
			.ConfigureAwait(false);
		var state = areRestored.All(isRestored => isRestored) ?
			ConnectionState.Restored :
			ConnectionState.PartiallyRestored;
		await HandleConnection(state, clientContext).ConfigureAwait(false);
	}

	/// <summary>
	/// Sends the observe request of a desired observation again after a reconnect.
	/// </summary>
	/// <returns>true if the observation was restored; otherwise, false.</returns>
	/// <remarks>
	/// An observation stays desired when its restore fails for any other reason than an error
	/// response of the router, e.g. because the connection dropped again, so that the next
	/// reconnect restores it.
	/// </remarks>
	private async Task<bool> RestoreObservation(ObserveData observation)
	{
		try
		{
			var response = !observation.Existence ?
				await Observe(
					observation.Topic,
					startTime: observation.StartTime,
					endTime: observation.EndTime,
					startCount: observation.StartCount,
					endCount: observation.EndCount,
					priority: observation.Priority,
					exclusive: observation.Exclusive,
					auth: observation.Auth,
					autoRestore: false,
					handler: observation.Handler).ConfigureAwait(false) :
				await ObserveExists(observation.Topic, autoRestore: false, handler: observation.Handler)
					.ConfigureAwait(false);
			if (response.Handle != null)
				SetDesiredObservation(observation, (long)response.Handle);
			return true;
		}
		catch (RemoteException ex)
		{
			RemoveDesiredObservation(observation);
			logger?.LogWarning(
				ex,
				"Router rejected the restore of the observation of topic \"{Topic}\", it is no longer restored: {Error}",
				observation.Topic,
				ex.Message);
			return false;
		}
		catch (Exception ex)
		{
			logger?.LogError(
				ex,
				"Observation of topic \"{Topic}\" could not be restored after a client reconnect",
				observation.Topic);
			return false;
		}
	}

	/// <summary>
	/// Removes a desired observation, unless an existence observation has been replaced by a newer
	/// one of its topic in the meantime.
	/// </summary>
	private void RemoveDesiredObservation(ObserveData observation)
	{
		if (!observation.Existence)
		{
			lock (desiredObservations)
			{
				desiredObservations.Remove(observation);
			}
			return;
		}
		lock (desiredExistenceObservations)
		{
			if (desiredExistenceObservations.GetValueOrDefault(observation.Topic) == observation)
				desiredExistenceObservations.Remove(observation.Topic);
		}
	}

	private async Task RestoreWatchdog()
	{
		try
		{
			if (desiredWatchdogSendInterval > 0)
				await Watchdog(desiredWatchdogSendInterval).ConfigureAwait(false);
		}
		catch (Exception ex)
		{
			logger?.LogError(ex, "Watchdog could not be restored after a client reconnect");
		}
	}

	/// <summary>
	/// Handles a request message received from the router.
	/// </summary>
	/// <param name="message">The request message.</param>
	/// <param name="clientContext">The connection to the router.</param>
	/// <returns>An optional response message for the router.</returns>
	protected virtual async Task<IMessage?> HandleRequest(IMessage message, ClientContext? clientContext)
	{
		var rmpMessage = (RmpMessage)message;
		logger?.LogInformation("Received {Message}", rmpMessage);
		return rmpMessage.Action switch
		{
			null or "" => new RmpMessage(),
			RmpMessage.Actions.Watchdog => await HandleWatchdog(rmpMessage, (RmpClientContext)clientContext!).ConfigureAwait(false),
			RmpMessage.Actions.Post => await HandlePost(rmpMessage, (RmpClientContext)clientContext!).ConfigureAwait(false),
			RmpMessage.Actions.Abort => await HandleAbort(rmpMessage, (RmpClientContext)clientContext!).ConfigureAwait(false),
			RmpMessage.Actions.Progress => await HandleProgress(rmpMessage, (RmpClientContext)clientContext!).ConfigureAwait(false),
			RmpMessage.Actions.Init => await HandleInit(rmpMessage, (RmpClientContext)clientContext!).ConfigureAwait(false),
			_ => throw new NotImplementedException($"Action \"{rmpMessage.Action}\" not implemented."),
		};
	}

	#endregion Connection event handlers

	#region Request handlers

	/// <summary>
	/// Handles a watchdog request.
	/// </summary>
	/// <param name="request">The request message.</param>
	/// <param name="clientContext">The connection to the router.</param>
	/// <returns>An optional response message for the router.</returns>
	protected virtual Task<RmpMessage?> HandleWatchdog(RmpMessage request, ClientContext clientContext)
	{
		if (request.Interval == null)
			throw new ArgumentException("Missing interval.");
		ArgumentOutOfRangeException.ThrowIfNegative((int)request.Interval);
		// Timer supports max. ~24.8 days with Int32 milliseconds
		ArgumentOutOfRangeException.ThrowIfGreaterThan((int)request.Interval, 20 * 86400);

		((RmpClientContext)clientContext).SetWatchdogReceiveTimer((int)request.Interval);
		return Task.FromResult<RmpMessage?>(new RmpMessage());
	}

	/// <summary>
	/// Handles a post request.
	/// </summary>
	/// <param name="request">The request message.</param>
	/// <param name="clientContext">The connection to the router.</param>
	/// <returns>An optional response message for the router.</returns>
	protected virtual async Task<RmpMessage?> HandlePost(RmpMessage request, ClientContext clientContext)
	{
		if (string.IsNullOrWhiteSpace(request.Topic))
			throw new ArgumentException("Missing topic.");
		if (!new Glob(request.Topic).IsFixed)
			throw new ArgumentException("Topic must not be a pattern.");

		var item = PostItem.FromMessage(request);
		return await CallPostHandler(request.Id, request.Topic, item).ConfigureAwait(false);
	}

	/// <summary>
	/// Handles an abort request.
	/// </summary>
	/// <param name="request">The request message.</param>
	/// <param name="clientContext">The connection to the router.</param>
	/// <returns>An optional response message for the router.</returns>
	protected virtual Task<RmpMessage?> HandleAbort(RmpMessage request, ClientContext clientContext)
	{
		if (request.PostId == null)
			throw new ArgumentException("Missing post ID.");

		lock (activePostCancellations)
		{
			if (activePostCancellations.TryGetValue((long)request.PostId, out var cts))
			{
				cts.Cancel();
			}
		}
		return Task.FromResult<RmpMessage?>(new RmpMessage());
	}

	/// <summary>
	/// Handles a progress request.
	/// </summary>
	/// <param name="request">The request message.</param>
	/// <param name="clientContext">The connection to the router.</param>
	/// <returns>An optional response message for the router.</returns>
	protected virtual Task<RmpMessage?> HandleProgress(RmpMessage request, ClientContext clientContext)
	{
		if (request.PostId == null)
			throw new ArgumentException("Missing post ID.");
		if (request.Data == null)
			throw new ArgumentException("Missing data.");

		lock (activePostProgresses)
		{
			if (activePostProgresses.TryGetValue((long)request.PostId, out var progress))
			{
				progress.Report(request);
			}
		}
		return Task.FromResult<RmpMessage?>(new RmpMessage());
	}

	/// <summary>
	/// Handles an init request.
	/// </summary>
	/// <param name="request">The request message.</param>
	/// <param name="clientContext">The connection to the router.</param>
	/// <returns>An optional response message for the router.</returns>
	protected virtual async Task<RmpMessage?> HandleInit(RmpMessage request, ClientContext clientContext)
	{
		if (string.IsNullOrWhiteSpace(request.Topic))
			throw new ArgumentException("Missing topic.");
		if (!new Glob(request.Topic).IsFixed)
			throw new ArgumentException("Topic must not be a pattern.");

		var item = PostItem.FromMessage(request);
		return await CallPostHandler(null, request.Topic, item).ConfigureAwait(false);
	}

	private async Task<RmpMessage> CallPostHandler(long? id, string topic, PostItem item)
	{
		var cts = new CancellationTokenSource();
		try
		{
			if (id != null)
			{
				lock (activePostCancellations)
				{
					activePostCancellations[(long)id] = cts;
				}
			}
			var progressSender = new DelegateProgress<JsonNode>(value =>
			{
				var progressMessage = new RmpMessage
				{
					Action = RmpMessage.Actions.Progress,
					PostId = id,
					Data = value
				};
				client.SendWithoutResponse(progressMessage).Forget(logger);
			});
			JsonNode? result;
			PostContext postContext = new()
			{
				PostItem = item,
				CancellationToken = cts.Token,
				Progress = progressSender,
				HistoryItems = (item as PostItemSet)?.Items
			};
			var topicHandlers = item is PostItemSet || item.Exists == null ?
				postHandlers :
				existHandlers;
			var handler = GetHandler(topicHandlers, topic) ?? PostHandler;
			if (handler != null)
				result = await handler(postContext).ConfigureAwait(false);
			else
				result = null;
			return new RmpMessage
			{
				Data = result
			};
		}
		catch (OperationCanceledException) when (cts.IsCancellationRequested)
		{
			return RmpMessage.FromError(RemoteError.Aborted, "Aborted on request.");
		}
		catch (Exception ex)
		{
			return RmpMessage.FromException(ex);
		}
		finally
		{
			if (id != null)
			{
				lock (activePostCancellations)
				{
					activePostCancellations.Remove((long)id);
				}
				cts.Dispose();
			}
		}
	}

	/// <summary>
	/// Looks up the handler of a topic in <see cref="postHandlers"/> or <see cref="existHandlers"/>
	/// under the lock that their writers take.
	/// </summary>
	/// <returns>The handler of the topic, or null if none is registered.</returns>
	private static PostHandlerDelegate? GetHandler(
		Dictionary<string, PostHandlerDelegate> handlers,
		string topic)
	{
		lock (handlers)
		{
			return handlers.GetValueOrDefault(topic);
		}
	}

	/// <summary>
	/// Gets or sets a delegate that is called when a post or init request is received. This handler
	/// is not called for topics that are being observed with a dedicated handler.
	/// </summary>
	public PostHandlerDelegate? PostHandler { get; set; }

	#endregion Request handlers
}

/// <summary>
/// Provides data for the <see cref="RmpClient.Connected"/> event.
/// </summary>
public class RmpClientConnectedEventArgs : EventArgs
{
	/// <summary>
	/// Gets a value indicating whether an earlier connection of the client had completed its
	/// handshake; false for the first connection.
	/// </summary>
	public bool IsReconnected { get; init; }

	/// <summary>
	/// Gets a value indicating whether every desired observation was restored; true when there
	/// were none.
	/// </summary>
	public bool IsRestored { get; init; }
}
