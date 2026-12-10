using System.Collections.Concurrent;
using System.Diagnostics;
using System.Security.Claims;
using System.Security.Principal;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp.Internal;
using Unclassified.Messaging.Rmp.Util;
using Unclassified.Messaging.Util;

namespace Unclassified.Messaging.Rmp;

/// <summary>
/// Provides an RMP router that listens for client connections and routes messages between them.
/// </summary>
public class RmpRouter : IAsyncDisposable
{
	#region Private data

	/// <summary>
	/// The logger instance.
	/// </summary>
	protected readonly ILogger? logger;

	private readonly RmpSerializerFactory serializerFactory;
	private readonly MessagingCore server;

	/// <summary>
	/// Either observe or post requests (in any number each) may be processed at any time, not both
	/// types. Observe requests have a higher lock priority than posts.
	/// Note that only the notification of observing clients is protected by the lock, not the
	/// actual sending of posted items to the clients.
	/// </summary>
	private readonly MultiStateLock pubSubLock = new();

	/// <summary>
	/// The active topic buffers.
	/// </summary>
	protected Dictionary<string, ITopicBuffer> topicBuffers = [];

	/// <summary>
	/// Indicates whether the router is being disposed, so that no more topic buffers are returned.
	/// Protected by locking <see cref="topicBuffers"/>.
	/// </summary>
	private bool isTopicBufferCreationStopped;

	/// <summary>
	/// A collection of topics that are known to exist. If an observer matches a registered topic
	/// that does not yet have a topic buffer, the topic buffer will be created in weak mode, i.e.
	/// only if it is not the default implementation. This allows storage-backed topic buffers to
	/// provide data before they were created due to a post request.
	/// </summary>
	protected ConcurrentBag<string> registeredTopics = [];

	/// <summary>
	/// A collection of topic patterns (as regular expressions) that are known to possibly exist. If
	/// an observer for a single topic (without wildcards) matches a registered topic pattern that
	/// does not yet have a topic buffer, the topic buffer will be created in weak mode, i.e. only
	/// if it is not the default implementation. This allows storage-backed topic buffers to provide
	/// data before they were created due to a post request.
	/// </summary>
	protected ConcurrentBag<string> registeredTopicPatterns = [];

	private Task? serverTask;

	/// <summary>
	/// A callback for the unit tests that is called when the observer loop of a client has ended,
	/// after an exception that ended it was logged.
	/// </summary>
	internal Action<ClientContext>? observerLoopEnded;

	#endregion Private data

	#region Constructors

	/// <summary>
	/// Creates an RMP router.
	/// </summary>
	/// <param name="options">Options.</param>
	/// <param name="logger">The logger.</param>
	public RmpRouter(MessagingOptions? options = null, ILogger<RmpRouter>? logger = null)
	{
		this.logger = logger;
		serializerFactory = new RmpSerializerFactory(true)
		{
			GetAuthMethods = GetAuthMethodsInternal,
			ValidateReceivedHandshake = async (serializer, clientContext) =>
			{
				var (confirmation, identity) = await ValidateClientHandshakeInternal(serializer.ReceivedData!, clientContext).ConfigureAwait(false);
				serializer.FinalConfirmation = confirmation;
				if (identity != null)
					((RmpClientContext)clientContext).Identity = identity;
				return true;
			}
		};
		server = new MessagingCore(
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

	private readonly object loopClientLock = new();
	private RmpClient? loopClient;
	private Task? loopClientConnectionTask;

	/// <summary>
	/// Indicates whether <see cref="DisposeAsync"/> has started, so that no internal client is
	/// returned any more. Protected by locking <see cref="loopClientLock"/>.
	/// </summary>
	private bool isDisposing;

	/// <summary>
	/// Gets the internal client instance that is connected to this router. This client has the same
	/// capabilities as any other client but connects directly to the router without external
	/// communication. If the internal client has not been created yet, it will be created first.
	/// </summary>
	/// <param name="logger">A separate logger for the client. If unset, the router's logger is used.</param>
	/// <returns>The router's internal client instance.</returns>
	/// <exception cref="ObjectDisposedException">The router is being disposed or was
	///   disposed.</exception>
	public RmpClient GetClient(ILogger? logger = null)
	{
		lock (loopClientLock)
		{
			ObjectDisposedException.ThrowIf(isDisposing, this);
			if (loopClient == null)
			{
				loopClient = new RmpClient(logger: logger ?? this.logger);
				var loopConnection = loopClient.ConnectLoopback();
				var identity = new ClaimsIdentity(
				[
					new Claim(ClaimTypes.Name, "router")
				]);
				loopClientConnectionTask = RunClientConnection(loopConnection.OtherEnd, identity);
			}
			return loopClient;
		}
	}

	#region Start/stop methods

	/// <summary>
	/// Starts the server listening for incoming TCP connections.
	/// </summary>
	/// <param name="ipAddress">The local IP address to listen on.</param>
	/// <param name="port">The local TCP port to listen on, or 0 to let the system assign a free
	///   port.</param>
	/// <returns>The TCP port that the server listens on.</returns>
	public int StartServer(string ipAddress, int port)
	{
		var listener = new TcpConnectionListener(ipAddress, port);
		serverTask = server.RunServer([listener]);
		ThrowIfServerFailed();
		return listener.Port;
	}

	/// <summary>
	/// Starts the server listening for incoming TCP connections.
	/// </summary>
	/// <param name="ipAddress">The local IP address to listen on.</param>
	/// <param name="ports">The local TCP ports to listen on.</param>
	public void StartServer(string ipAddress, IEnumerable<int> ports)
	{
		var listeners = ports.Select(port => new TcpConnectionListener(ipAddress, port));
		serverTask = server.RunServer(listeners);
		ThrowIfServerFailed();
	}

	/// <summary>
	/// Throws the exception of a server that could not start listening.
	/// </summary>
	/// <remarks>
	/// <see cref="MessagingCore.RunServer"/> starts its listeners before it waits for the first
	/// time, so if a listener cannot start, its task has already failed when it returns.
	/// </remarks>
	private void ThrowIfServerFailed()
	{
		if (serverTask?.IsFaulted == true)
			serverTask.GetAwaiter().GetResult();
	}

	/// <summary>
	/// Runs an already open client connection.
	/// </summary>
	/// <param name="connection">The client connection.</param>
	/// <param name="identity">An identity to assign to the connection.</param>
	public Task RunClientConnection(IConnection connection, IIdentity? identity = null)
	{
		return server.RunServerConnection(connection, c => ((RmpClientContext)c).Identity = identity);
	}

	/// <summary>
	/// Stops the server and waits until all client connections are closed.
	/// </summary>
	public async ValueTask DisposeAsync()
	{
		lock (loopClientLock)
		{
			isDisposing = true;
		}
		await DisposeAsyncCore().ConfigureAwait(false);
		//pubSubLock.Dispose();   // Apparently this lock is needed a bit longer...

		GC.SuppressFinalize(this);
	}

	/// <summary>
	/// Stops the server and waits until all client connections are closed.
	/// </summary>
	protected virtual async ValueTask DisposeAsyncCore()
	{
		if (loopClient != null && loopClientConnectionTask != null)
		{
			// Disconnect internal client before the server closes the connection from the other
			// side, also because the client's loopback connection cannot be reconnected to the
			// router.
			await loopClient.DisposeAsync().ConfigureAwait(false);
			await loopClientConnectionTask.ConfigureAwait(false);
		}
		server.Stop();
		if (serverTask != null)
			await serverTask.ConfigureAwait(false);

		// A post that had to wait for the lock can still be running on the thread pool and asks for
		// a topic buffer now. From here on it gets none.
		List<ITopicBuffer> disposingTopicBuffers;
		lock (topicBuffers)
		{
			isTopicBufferCreationStopped = true;
			disposingTopicBuffers = [.. topicBuffers.Values];
			topicBuffers.Clear();
		}
		Parallel.ForEach(disposingTopicBuffers, topicBuffer => topicBuffer.Dispose());
	}

	#endregion Start/stop methods

	#region Connection event handlers

	/// <summary>
	/// Handles an opened or closed client connection.
	/// </summary>
	/// <param name="state">The new connection state.</param>
	/// <param name="clientContext">The client connection.</param>
	protected virtual Task HandleConnection(ConnectionState state, ClientContext clientContext)
	{
		var rmpClientContext = (RmpClientContext)clientContext;
		switch (state)
		{
			case ConnectionState.Connected:
				logger?.LogInformation("Client is connected from: {Address}", clientContext.Connection.Address);
				RunObserverLoop(rmpClientContext).Forget(logger);
				break;
			case ConnectionState.HandshakeComplete:
				break;
			case ConnectionState.Disconnected:
				logger?.LogInformation("Client is disconnected from: {Address}", clientContext.Connection.Address);
				rmpClientContext.GoodBye();
				break;
		}
		return Task.CompletedTask;
	}

	/// <summary>
	/// Called whenever data was sent.
	/// </summary>
	/// <param name="clientContext">The client connection.</param>
	private Task HandleDataSent(ClientContext clientContext)
	{
		((RmpClientContext)clientContext).UpdateWatchdogSendTimer();
		return Task.CompletedTask;
	}

	/// <summary>
	/// Called whenever data was received.
	/// </summary>
	/// <param name="clientContext">The client connection.</param>
	private Task HandleDataReceived(ClientContext clientContext)
	{
		((RmpClientContext)clientContext).UpdateWatchdogReceiveTimer();
		return Task.CompletedTask;
	}

	/// <summary>
	/// Runs the observer loop of a client and logs an exception that ends it.
	/// </summary>
	/// <param name="observerClientContext">The connected client that is observing topics.</param>
	private async Task RunObserverLoop(RmpClientContext observerClientContext)
	{
		try
		{
			await NotifyObserver(observerClientContext).ConfigureAwait(false);
		}
		catch (Exception ex)
		{
			logger?.LogError(ex, "Observer loop exception: {Message}", ex.Message);
		}
		finally
		{
			observerLoopEnded?.Invoke(observerClientContext);
		}
	}

	/// <summary>
	/// Background task that forwards posted items to observers.
	/// </summary>
	/// <param name="observerClientContext">The connected client that is observing topics.</param>
	/// <returns>The task object representing the asynchronous operation.</returns>
	private async Task NotifyObserver(RmpClientContext observerClientContext)
	{
		// The client context disposes its CTS when the client disconnects, which can happen while a
		// pass of this loop still sends to the client. The token stays usable after that and the
		// context cancels it before disposing it, so the next wait ends with a cancellation.
		CancellationToken stopToken;
		try
		{
			stopToken = observerClientContext.NotifySubscribersCts.Token;
		}
		catch (ObjectDisposedException)
		{
			// The client has already disconnected
			return;
		}

		while (true)
		{
			try
			{
				await observerClientContext.NotifyObserversEvent.WaitAsync(stopToken).ConfigureAwait(false);
			}
			catch (OperationCanceledException)
			{
				return;
			}

			var items = new List<InternalPostItem>();
			while (observerClientContext.PostQueue.TryDequeue(out var item))
			{
				items.Add(item);
			}
			if (items.Count > 0)
			{
				// Recheck all observed topics in case the client has already unobserved a topic for
				// which a message was still queued.
				var observedTopics = new HashSet<(string Topic, bool Exists)>(items
					.Select(i => (Topic: i.Topic!, Exists: i.Exists != null))
					.Distinct()
					.Where(x => x.Exists ?
						observerClientContext.IsObservingExists(x.Topic) :
						observerClientContext.IsObserving(x.Topic)));

				foreach (var item in items)
				{
					if (observedTopics.Contains((item.Topic!, item.Exists != null)))
					{
						if (item is PostItemSet set)
						{
							var message = new RmpMessage
							{
								Action = RmpMessage.Actions.Init,
								Topic = item.Topic,
								Items = new JsonArray(set.Items.Select(i => i.ToJsonNode(withTopic: false)).ToArray())
							};
							await server.SendWithoutResponse(message, observerClientContext.Connection).ConfigureAwait(false);
						}
						else if (item is PostItemEx itemEx)
						{
							// A single post item is forwarded to an observer
							var message = item.ToMessage();
							message.Id = observerClientContext.GetNextMessageId();
							message.Action = RmpMessage.Actions.Post;
							message.User = itemEx.User;
							if (item.Confirm)
							{
								// A confirmation from the observer was requested by the caller.
								// Set up all necessary links to forward abort calls in forward
								// direction and progress reports in reverse direction.
								if (itemEx.Progress != null)
								{
									var progressSender = new DelegateProgress<RmpMessage>(progressMessage =>
									{
										progressMessage.Action = RmpMessage.Actions.Progress;
										// The post ID is always set when a confirmation is requested
										progressMessage.PostId = itemEx.SenderPostId;
										// Data and potentially other fields remain as set by the callee
										// Add fields known to the router
										progressMessage.Instance = itemEx.ObserverInstance;
										progressMessage.User = observerClientContext.Identity?.Name;
										itemEx.Progress.Report(progressMessage);
									});
									observerClientContext.ProgressReporterById.TryAdd((long)message.Id, progressSender);
								}

								RmpMessage response;
								// An abort request will only inform the observer, their response
								// will still be awaited (unlike timeouts)
								try
								{
									using (itemEx.AbortCancellationToken.Register(() => Abort().Forget(logger)))
									{
										response = (RmpMessage)await server.SendWithResponse(message, observerClientContext.Connection, itemEx.TimeoutCancellationToken).ConfigureAwait(false);
									}
									response.Id = null;
								}
								catch (OperationCanceledException) when (itemEx.TimeoutCancellationToken.IsCancellationRequested)
								{
									response = RmpMessage.FromError(RemoteError.Timeout, "No confirmation received in time.");
									// Also send an abort message to the observer so that it knows
									// that we're no longer interested in the result
									Abort().Forget(logger);
								}
								catch (Exception ex)
								{
									response = RmpMessage.FromException(ex);
								}
								finally
								{
									if (itemEx.Progress != null)
										observerClientContext.ProgressReporterById.TryRemove((long)message.Id, out _);
								}
								response.User = observerClientContext.Identity?.Name;
								response.Instance = itemEx.ObserverInstance;
								itemEx.ConfirmationResponse?.TrySetResultAsync(response);
							}
							else
							{
								await server.SendWithoutResponse(message, observerClientContext.Connection).ConfigureAwait(false);
							}

							async Task Abort()
							{
								var abortMessage = new RmpMessage
								{
									Action = RmpMessage.Actions.Abort,
									PostId = message.Id
								};
								await server.SendWithoutResponse(abortMessage, observerClientContext.Connection).ConfigureAwait(false);
							}
						}
					}
				}
			}
		}
	}

	/// <summary>
	/// Handles a request message received from a client.
	/// </summary>
	/// <param name="message">The request message.</param>
	/// <param name="clientContext">The client that sent the message.</param>
	/// <returns>An optional response message for the client.</returns>
	protected virtual async Task<IMessage?> HandleRequest(IMessage message, ClientContext clientContext)
	{
		var rmpMessage = (RmpMessage)message;
		logger?.LogInformation("Received {Message} from {Address}", rmpMessage, clientContext.Connection.Address);
		return rmpMessage.Action switch
		{
			null or "" => new RmpMessage(),
			RmpMessage.Actions.Ping => await HandlePing(rmpMessage, (RmpClientContext)clientContext).ConfigureAwait(false),
			RmpMessage.Actions.Watchdog => await HandleWatchdog(rmpMessage, (RmpClientContext)clientContext).ConfigureAwait(false),
			RmpMessage.Actions.Observe => await HandleObserve(rmpMessage, (RmpClientContext)clientContext).ConfigureAwait(false),
			RmpMessage.Actions.Unobserve => await HandleUnobserve(rmpMessage, (RmpClientContext)clientContext).ConfigureAwait(false),
			RmpMessage.Actions.Post => await HandlePost(rmpMessage, (RmpClientContext)clientContext).ConfigureAwait(false),
			RmpMessage.Actions.Abort => await HandleAbort(rmpMessage, (RmpClientContext)clientContext).ConfigureAwait(false),
			RmpMessage.Actions.Progress => await HandleProgress(rmpMessage, (RmpClientContext)clientContext).ConfigureAwait(false),
			_ => throw new NotImplementedException($"Action \"{rmpMessage.Action}\" not implemented."),
		};
	}

	#endregion Connection event handlers

	#region Request handlers

	/// <summary>
	/// Handles a ping request.
	/// </summary>
	/// <param name="request">The request message.</param>
	/// <param name="clientContext">The client that sent the message.</param>
	/// <returns>An optional response message for the client.</returns>
	protected virtual Task<RmpMessage?> HandlePing(RmpMessage request, ClientContext clientContext)
	{
		return Task.FromResult<RmpMessage?>(new RmpMessage
		{
			Time = (long)(DateTime.UtcNow - DateTime.UnixEpoch).TotalMilliseconds
		});
	}

	/// <summary>
	/// Handles a watchdog request.
	/// </summary>
	/// <param name="request">The request message.</param>
	/// <param name="clientContext">The client that sent the message.</param>
	/// <returns>An optional response message for the client.</returns>
	protected virtual async Task<RmpMessage?> HandleWatchdog(RmpMessage request, ClientContext clientContext)
	{
		if (request.Interval == null)
			throw new ArgumentException("Missing interval.");
		ArgumentOutOfRangeException.ThrowIfNegative((int)request.Interval);
		// Timer supports max. ~24.8 days with Int32 milliseconds
		ArgumentOutOfRangeException.ThrowIfGreaterThan((int)request.Interval, 20 * 86400);

		var rmpClientContext = (RmpClientContext)clientContext;

		rmpClientContext.SetWatchdogReceiveTimer((int)request.Interval);

		// Respond with same watchdog interval towards the client
		try
		{
			var message = new RmpMessage
			{
				Action = RmpMessage.Actions.Watchdog,
				Interval = request.Interval
			};
			rmpClientContext.SetWatchdogSendTimer((int)request.Interval);
			await server.SendWithoutResponse(message, rmpClientContext.Connection).ConfigureAwait(false);
		}
		catch (Exception ex)
		{
			logger?.LogError(ex, "Failed to request same watchdog setting from the client");
		}
		return new RmpMessage();
	}

	/// <summary>
	/// Handles an observe request.
	/// </summary>
	/// <param name="request">The request message.</param>
	/// <param name="clientContext">The client that sent the message.</param>
	/// <returns>An optional response message for the client.</returns>
	protected virtual async Task<RmpMessage?> HandleObserve(RmpMessage request, ClientContext clientContext)
	{
		var rmpClientContext = (RmpClientContext)clientContext;

		if (!string.IsNullOrWhiteSpace(request.Topic))
		{
			var topicGlob = new Glob(request.Topic);
			var startTime = RmpMessage.DeserializeDateTime(request.Start);
			var endTime = RmpMessage.DeserializeDateTime(request.End);
			if (request.StartCount < 0) request.StartCount = 0;
			if (request.EndCount < 0) request.EndCount = 0;
			if (!topicGlob.IsFixed && request.Exclusive == true)
				throw new ArgumentException("Exclusive observers cannot use topic patterns.");
			lock (server.ServerClients)
			{
				if (request.Exclusive == true)
				{
					// If this registration is exclusive, there must be no other registrations matching the same name, exclusive or not.
					if (server.ServerClients.Values
						.Cast<RmpClientContext>()
						.Any(o => o.IsObserving(request.Topic)))
						throw new ArgumentException($"The topic '{request.Topic}' cannot be observed exclusively because another matching observer already exists.");
				}
				else
				{
					// If this registration is not exclusive, there must be no other exclusive registrations matching the same name.
					if (server.ServerClients.Values
						.Cast<RmpClientContext>()
						.Any(o => o.IsObservingExclusively(topicGlob.GetRegex())))
						throw new ArgumentException($"The topic '{request.Topic}' cannot be observed because another exclusive observer matching the topic already exists.");
				}
			}

			PrepareObservation(rmpClientContext, request.Topic, startTime, request.StartCount);

			long handle;
			bool added;
			await pubSubLock.WaitAsync(2).ConfigureAwait(false);
			try
			{
				var state = GetTopicObserverState();

				(handle, added) = await rmpClientContext.Observe(
					request.Topic,
					request.Priority,
					request.Exclusive,
					request.RequireAuth,
					startTime,
					endTime,
					request.StartCount,
					request.EndCount,
					InitializeObserver).ConfigureAwait(false);
				if (!rmpClientContext.PostQueue.IsEmpty)
					rmpClientContext.NotifyObserversEvent.Set();

				if (added)
					CompareObserverState(state);
			}
			catch (Exception ex)
			{
				return RmpMessage.FromError(RemoteError.InternalError, ex.Message);
			}
			finally
			{
				await pubSubLock.LeaveAsync().ConfigureAwait(false);
			}

			return new RmpMessage
			{
				Handle = handle,
				Added = added
			};
		}
		else if (!string.IsNullOrWhiteSpace(request.ExistsTopic))
		{
			if (!new Glob(request.ExistsTopic).IsFixed)
				throw new ArgumentException("Exist observers cannot use topic patterns.");

			bool added;
			await pubSubLock.WaitAsync(3).ConfigureAwait(false);
			try
			{
				added = rmpClientContext.ObserveExists(request.ExistsTopic);

				// Always send the current exists state immediately
				var serverClients = server.ServerClients;
				List<RmpClientContext> clients;
				lock (serverClients)
				{
					clients = serverClients.Values.Cast<RmpClientContext>().ToList();
				}
				bool exists = clients.Any(c => c.IsObserving(
					request.ExistsTopic,
					auth => HasClientAuthorizationInternal(rmpClientContext, auth)));
				rmpClientContext.PostQueue.Enqueue(new PostItemEx
				{
					Topic = request.ExistsTopic,
					Exists = exists
				});
				rmpClientContext.NotifyObserversEvent.Set();
			}
			catch (Exception ex)
			{
				return RmpMessage.FromError(RemoteError.InternalError, ex.Message);
			}
			finally
			{
				await pubSubLock.LeaveAsync().ConfigureAwait(false);
			}

			return new RmpMessage
			{
				Added = added
			};
		}
		else
		{
			throw new ArgumentException("Insufficient data set.");
		}
	}

	/// <summary>
	/// Handles an unobserve request.
	/// </summary>
	/// <param name="request">The request message.</param>
	/// <param name="clientContext">The client that sent the message.</param>
	/// <returns>An optional response message for the client.</returns>
	protected virtual async Task<RmpMessage?> HandleUnobserve(RmpMessage request, ClientContext clientContext)
	{
		var rmpClientContext = (RmpClientContext)clientContext;

		if (!string.IsNullOrWhiteSpace(request.Topic) || request.Handle != null)
		{
			string? topic = request.Topic;
			long? handle = null;
			bool removed;
			await pubSubLock.WaitAsync(2).ConfigureAwait(false);
			try
			{
				var state = GetTopicObserverState();

				if (!string.IsNullOrWhiteSpace(topic))
				{
					(handle, removed) = rmpClientContext.Unobserve(topic);
				}
				else
				{
					(topic, removed) = rmpClientContext.Unobserve((int)request.Handle!);
					if (removed)
						handle = request.Handle;
				}

				if (removed)
					CompareObserverState(state);
			}
			catch (Exception ex)
			{
				return RmpMessage.FromError(RemoteError.InternalError, ex.Message);
			}
			finally
			{
				await pubSubLock.LeaveAsync().ConfigureAwait(false);
			}

			var response = new RmpMessage
			{
				Topic = topic,
				Handle = handle,
				Removed = removed
			};
			return response;
		}
		else if (!string.IsNullOrWhiteSpace(request.ExistsTopic))
		{
			if (!new Glob(request.ExistsTopic).IsFixed)
				throw new ArgumentException("Exist observers cannot use topic patterns.");

			bool removed;
			await pubSubLock.WaitAsync(3).ConfigureAwait(false);
			try
			{
				removed = rmpClientContext.UnobserveExists(request.ExistsTopic);
			}
			catch (Exception ex)
			{
				return RmpMessage.FromError(RemoteError.InternalError, ex.Message);
			}
			finally
			{
				await pubSubLock.LeaveAsync().ConfigureAwait(false);
			}

			var response = new RmpMessage
			{
				Removed = removed
			};
			return response;
		}
		else
		{
			throw new ArgumentException("Insufficient data set.");
		}
	}

	/// <summary>
	/// Handles a post request.
	/// </summary>
	/// <param name="request">The request message.</param>
	/// <param name="clientContext">The client that sent the message.</param>
	/// <returns>An optional response message for the client.</returns>
	protected virtual async Task<RmpMessage?> HandlePost(RmpMessage request, ClientContext clientContext)
	{
		var rmpClientContext = (RmpClientContext)clientContext;
		ValidatePostRequest(request, rmpClientContext);

		var item = PostItem.FromMessage(request);
		// All items added to topic buffers must have a time. So timestamp all received items.
		if (item.Time == null)
			item.Time = DateTime.UtcNow;
		// A confirmation cannot be delivered if the request has no message ID, so let's not waste
		// any effort in that case
		if (request.Id == null)
			item.Confirm = false;

		bool doProcess = await PreProcessPostItem(item, request, rmpClientContext).ConfigureAwait(false);
		if (!doProcess)
		{
			// A discarded item reaches no observer, so a requested confirmation has no results
			return request.Id != null && request.Confirm ?
				new RmpMessage { Data = new JsonArray() } :
				new RmpMessage();
		}

		CancellationTokenSource? timeoutCts = null;
		CancellationTokenSource? abortCts = null;
		bool isConfirmed = request.Id != null && request.Confirm;
		if (isConfirmed)
		{
			if (request.Timeout != null)
			{
				var timeout = TimeSpan.FromSeconds((long)request.Timeout);
				timeoutCts = new CancellationTokenSource(timeout);
			}
			abortCts = new CancellationTokenSource();
			rmpClientContext.PostAbortCtsById.TryAdd((long)request.Id!, abortCts);
		}

		var cancellationToken = rmpClientContext.NullConnectionCancellationToken;
		// The confirmations that the observers still send when the caller has stopped waiting
		Task? unawaitedConfirmations = null;
		try
		{
			List<Task<RmpMessage>> confirmationResponses;
			await pubSubLock.WaitAsync(1, cancellationToken).ConfigureAwait(false);
			try
			{
				confirmationResponses = DispatchPostItem(
					item,
					request,
					rmpClientContext,
					timeoutCts?.Token ?? CancellationToken.None,
					abortCts?.Token ?? CancellationToken.None);
			}
			finally
			{
				await pubSubLock.LeaveAsync().ConfigureAwait(false);
			}

			if (!isConfirmed)
				return new RmpMessage();

			// Wait for confirmations from all observers before sending a response.
			// If no observers were found, the list is empty and an empty result array will be
			// sent immediately.
			var allConfirmations = Task.WhenAll(confirmationResponses);
			try
			{
				await allConfirmations.WaitAsync(cancellationToken).ConfigureAwait(false);
			}
			catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
			{
				unawaitedConfirmations = allConfirmations;
				throw;
			}
			catch
			{
				// There should be no exceptions. Error responses from observers that have been
				// thrown as exception automatically have also been converted back to an error
				// message for this list. If there is an exception, the corresponding response
				// will be ignored.
			}
			return new RmpMessage
			{
				Data = new JsonArray([.. confirmationResponses
					.Where(task => task.IsCompletedSuccessfully)
					.Select(task => task.Result)
					.Select(message => JsonSerializer.SerializeToNode(message, SourceGenerationContext.Default.RmpMessage))])
			};
		}
		finally
		{
			if (unawaitedConfirmations != null)
			{
				ReleasePostWhenConfirmed(
					unawaitedConfirmations,
					request,
					rmpClientContext,
					timeoutCts,
					abortCts)
					.Forget(logger);
			}
			else
			{
				ReleasePost(request, rmpClientContext, timeoutCts, abortCts);
			}
		}
	}

	/// <summary>
	/// Checks the topic and the confirmation timeout of a post request, and whether the client may
	/// post to the topic.
	/// </summary>
	private void ValidatePostRequest(RmpMessage request, RmpClientContext rmpClientContext)
	{
		if (string.IsNullOrWhiteSpace(request.Topic))
			throw new ArgumentException("Missing topic.");
		if (!new Glob(request.Topic).IsFixed)
			throw new ArgumentException("Topic must not be a pattern.");
		if (request.Id != null && request.Confirm && request.Timeout != null)
		{
			if (request.Timeout <= 0)
				throw new ArgumentException("Confirmation timeout must be a positive number.");
			if (request.Timeout > RmpMessage.MaxTimeoutSeconds)
				throw new ArgumentException("Confirmation timeout exceeds maximum value.");
		}

		if (!CanClientPostToTopicInternal(rmpClientContext, request.Topic))
			throw new UnauthorizedAccessException("Not allowed to post to this topic.");
	}

	/// <summary>
	/// Adds a posted item to its topic buffer, unless it requests a confirmation, and queues it
	/// for each observer that it is routed to.
	/// </summary>
	/// <returns>The confirmations of the observers, empty if the item requests none.</returns>
	/// <remarks>
	/// Must be called while holding <see cref="pubSubLock"/> in the post state, so that an observer
	/// that is added meanwhile does not receive the item both from the buffer and as a post.
	/// </remarks>
	private List<Task<RmpMessage>> DispatchPostItem(
		PostItem item,
		RmpMessage request,
		RmpClientContext rmpClientContext,
		CancellationToken timeoutCancelToken,
		CancellationToken abortCancelToken)
	{
		var confirmationResponses = new List<Task<RmpMessage>>();
		if (!item.Confirm && rmpClientContext.AddToTopicBuffer)
		{
			// Add item to local buffer.
			// This must be done in the lock to prevent new observers after adding to the buffer
			// 1. be initialised from the buffer, and
			// 2. then be served as observers again below.
			var topicBuffer = GetOrCreateTopicBuffer(item.Topic!, weak: false);
			topicBuffer?.Add(item, rmpClientContext);
		}

		// Notify observer tasks (routing is asynchronous)
		IEnumerable<RmpClientContext> observers;
		lock (server.ServerClients)
		{
			observers = server.ServerClients.Values.Cast<RmpClientContext>().ToList();
		}
		observers = observers.Where(o => o.IsObserving(
			item.Topic!,
			auth => HasClientAuthorizationInternal(rmpClientContext, auth)));
		if (!request.Self)
			observers = observers.Where(o => o != rmpClientContext);
		observers = observers.Where(o => CanClientObserveTopicInternal(o, item.Topic!));
		if (!string.IsNullOrWhiteSpace(request.User))
			observers = observers.Where(o => o.Identity?.Name == request.User);
		if (request.Single)
		{
			observers = observers
				.OrderByDescending(o => o.GetTopicPriorityAndTime(item.Topic!))
				.Take(1);
		}

		int observerInstance = 1;
		foreach (var observer in observers)
		{
			var itemExCopy = new PostItemEx(item);
			if (observer != rmpClientContext)
				itemExCopy.Self = false;
			if (!request.Anonymous)
				itemExCopy.User = rmpClientContext.Identity?.Name;
			if (itemExCopy.Confirm)
			{
				itemExCopy.ConfirmationResponse = new TaskCompletionSource<RmpMessage>();
				confirmationResponses.Add(itemExCopy.ConfirmationResponse.Task);
				itemExCopy.TimeoutCancellationToken = timeoutCancelToken;
				itemExCopy.AbortCancellationToken = abortCancelToken;
				itemExCopy.Progress = new DelegateProgress<RmpMessage>(message =>
				{
					if (rmpClientContext.Connection is NullConnection)
					{
						rmpClientContext.NullConnectionProgress?.Report(message);
					}
					else
					{
						server.SendWithoutResponse(message, rmpClientContext.Connection)
							.Forget(logger);
					}
				});
				itemExCopy.SenderPostId = request.Id;
				itemExCopy.ObserverInstance = observerInstance++;
			}
			observer.PostQueue.Enqueue(itemExCopy);
			// Wake up observer immediately because we can only enqueue a single item at a
			// time and we don't know when more items might arrive
			observer.NotifyObserversEvent.Set();
		}
		return confirmationResponses;
	}

	/// <summary>
	/// Releases the timeout and abort of a confirmed post once all its observers have answered.
	/// </summary>
	/// <remarks>
	/// The caller of the post may stop waiting before that. The observers still answer, and their
	/// timeout and an abort must keep working until then: a disposed timeout never elapses.
	/// </remarks>
	private static async Task ReleasePostWhenConfirmed(
		Task confirmations,
		RmpMessage request,
		RmpClientContext rmpClientContext,
		CancellationTokenSource? timeoutCts,
		CancellationTokenSource? abortCts)
	{
		// WhenAny does not throw, the outcome of the confirmations does not matter here
		await Task.WhenAny(confirmations).ConfigureAwait(false);
		ReleasePost(request, rmpClientContext, timeoutCts, abortCts);
	}

	/// <summary>
	/// Releases the timeout and abort of a post.
	/// </summary>
	private static void ReleasePost(
		RmpMessage request,
		RmpClientContext rmpClientContext,
		CancellationTokenSource? timeoutCts,
		CancellationTokenSource? abortCts)
	{
		timeoutCts?.Dispose();
		abortCts?.Dispose();
		if (request.Id != null && abortCts != null)
			rmpClientContext.PostAbortCtsById.TryRemove((long)request.Id, out _);
	}

	/// <summary>
	/// Handles an abort request.
	/// </summary>
	/// <param name="request">The request message.</param>
	/// <param name="clientContext">The client that sent the message.</param>
	/// <returns>An optional response message for the client.</returns>
	protected virtual Task<RmpMessage?> HandleAbort(RmpMessage request, ClientContext clientContext)
	{
		var rmpClientContext = (RmpClientContext)clientContext;

		if (request.PostId == null)
			throw new ArgumentException("Missing post ID.");

		if (rmpClientContext.PostAbortCtsById.TryGetValue((long)request.PostId, out var cts))
		{
			try
			{
				cts.Cancel();
			}
			catch (ObjectDisposedException)
			{
				// CancellationTokenSource was just removed. This is the same situation as if we
				// hadn't found the post ID in the first place.
			}
		}
		return Task.FromResult<RmpMessage?>(new RmpMessage());
	}

	/// <summary>
	/// Handles a progress request.
	/// </summary>
	/// <param name="request">The request message.</param>
	/// <param name="clientContext">The client that sent the message.</param>
	/// <returns>An optional response message for the client.</returns>
	protected virtual Task<RmpMessage?> HandleProgress(RmpMessage request, ClientContext clientContext)
	{
		var rmpClientContext = (RmpClientContext)clientContext;

		if (request.PostId == null)
			throw new ArgumentException("Missing post ID.");
		if (request.Data == null)
			throw new ArgumentException("Missing data.");

		// A progress report was received. It should be extended with the sender's data and be
		// forwarded to the original caller. A delegate that does that is in the connection's data.
		if (rmpClientContext.ProgressReporterById.TryGetValue((long)request.PostId, out var progress))
		{
			progress.Report(request);
		}
		return Task.FromResult<RmpMessage?>(new RmpMessage());
	}

	#endregion Request handlers

	#region Request methods

	/// <summary>
	/// Submits a post request without a connection.
	/// </summary>
	/// <param name="topic">The topic to post to.</param>
	/// <param name="data">The data to post to the topic.</param>
	/// <param name="time">The time of the data.</param>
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
	/// <param name="connectionAddress">The client address of any connection this request may
	///   originate from.</param>
	/// <param name="identity">An identity to assign to the request. Used for authorization
	///   checking.</param>
	/// <param name="addToTopicBuffer">Specifies whether the data shall be added to the topic
	///   buffer. Set this to false when the item was originally created by a topic buffer data
	///   store and should only be published, not stored again.</param>
	/// <param name="cancellationToken">When cancelled, the response will no longer be awaited, and
	///   the returned Task is cancelled. The observers are not aborted and their answers are
	///   discarded.</param>
	/// <returns>The response message with result data.</returns>
#pragma warning disable CA1068   // CancellationToken parameters must come last
	public async Task<RmpMessage?> Post(
		string topic,
		JsonNode? data = null,
		DateTime? time = null,
		bool single = false,
		string? user = null,
		bool anonymous = false,
		bool confirm = false,
		TimeSpan? timeout = null,
		IProgress<RmpMessage>? progress = null,
		CancellationToken abortCancellationToken = default,
		string? connectionAddress = null,
		IIdentity? identity = null,
		bool addToTopicBuffer = true,
		CancellationToken cancellationToken = default)
#pragma warning restore CA1068   // CancellationToken parameters must come last
	{
		// Prepare data to simulate incoming request message
		var request = new RmpMessage
		{
			Id = 1,
			Action = RmpMessage.Actions.Post,
			Topic = topic,
			Data = data,
			Time = RmpMessage.SerializeDateTime(time),
			Single = single,
			User = user,
			Anonymous = anonymous,
			Confirm = confirm,
			Timeout = RmpMessage.SerializeTimeout(timeout, nameof(timeout))
		};
		var connection = new NullConnection(connectionAddress);
		var clientContext = new RmpClientContext(connection, server)
		{
			Identity = identity,
			NullConnectionProgress = progress,
			NullConnectionCancellationToken = cancellationToken,
			AddToTopicBuffer = addToTopicBuffer
		};

		// Handle simulated request message
		using (abortCancellationToken.Register(() =>
		{
			// There is no entry before HandlePost has added it, after it has released the post, or
			// when the post item was discarded
			if (!confirm)
				return;
			if (!clientContext.PostAbortCtsById.TryGetValue((long)request.Id, out var cts))
				return;
			try
			{
				cts.Cancel();
			}
			catch (ObjectDisposedException)
			{
				// CancellationTokenSource was just removed. This is the same situation as if we
				// hadn't found the post ID in the first place.
			}
		}))
		{
			var response = await HandlePost(request, clientContext).ConfigureAwait(false);
			if (response != null)
				response.Id = null;
			return response;
		}
	}

	/// <summary>
	/// Gets items from a topic buffer.
	/// </summary>
	/// <param name="topic">The topic to get items from. If no special topic buffer exists, an empty
	///   collection is returned.</param>
	/// <param name="startTime">The earliest time to get items from. If unset, no items are looked
	///   up by time.</param>
	/// <param name="endTime">The latest time to get items up to. If unset, there is no end time
	///   limit.</param>
	/// <param name="startCount">The number of additional items to get before
	///   <paramref name="startTime"/>; if that is unset, the latest items up to
	///   <paramref name="endTime"/> or now.</param>
	/// <param name="endCount">The number of additional items to get after
	///   <paramref name="endTime"/>.</param>
	/// <returns>The post items.</returns>
	public IEnumerable<PostItem> GetTopicItems(
		string topic, DateTime? startTime, DateTime? endTime, int startCount, int endCount)
	{
		var topicBuffer = GetOrCreateTopicBuffer(topic, weak: true);
		if (topicBuffer == null)
			return [];
		return topicBuffer.GetItems(startTime, endTime, startCount, endCount, null);
	}

	#endregion Request methods

	#region Observer helper methods

	private async Task InitializeObserver(
		RmpClientContext clientContext,
		string topic,
		DateTime? startTime,
		DateTime? endTime,
		int startCount,
		int endCount,
		bool isHistoryHidden)
	{
		// Don't bother the client with an init message if it didn't request any historic data
		if (startTime == null && startCount == 0 && endTime == null && endCount == 0)
			return;

		// All matching topics apply to the realm from the method's parameter.
		var matchingTopicBuffers = new Dictionary<string, ITopicBuffer>();

		// Collect all existing topic buffers
		var glob = new Glob(topic);
		lock (topicBuffers)
		{
			foreach (var topicBuffer in topicBuffers.Values.Where(tb => glob.IsMatch(tb.Topic)))
			{
				matchingTopicBuffers.Add(topicBuffer.Topic, topicBuffer);
			}
		}

		// Add all registered topics
		foreach (string regTopic in registeredTopics)
		{
			if (!matchingTopicBuffers.ContainsKey(regTopic) && glob.IsMatch(regTopic))
			{
				var topicBuffer = GetOrCreateTopicBuffer(regTopic, weak: true);
				if (topicBuffer != null)
				{
					matchingTopicBuffers.Add(topicBuffer.Topic, topicBuffer);
				}
			}
		}

		// Add topic if it matches any registered topic pattern (not for wildcard subscriptions)
		if (glob.IsFixed && !matchingTopicBuffers.ContainsKey(topic))
		{
			foreach (string regTopicPattern in registeredTopicPatterns)
			{
				if (Regex.IsMatch(topic, regTopicPattern, RegexOptions.CultureInvariant))
				{
					var topicBuffer = GetOrCreateTopicBuffer(topic, weak: true);
					if (topicBuffer != null)
					{
						matchingTopicBuffers.Add(topicBuffer.Topic, topicBuffer);
						break;
					}
				}
			}
		}

		// For wildcard subscriptions, we can try to retrieve all available topics and match against those
		if (!glob.IsFixed)
		{
			foreach (string availableTopic in GetAvailableTopics())
			{
				if (!matchingTopicBuffers.ContainsKey(availableTopic) && glob.IsMatch(availableTopic))
				{
					var topicBuffer = GetOrCreateTopicBuffer(availableTopic, weak: true);
					if (topicBuffer != null)
					{
						matchingTopicBuffers.Add(topicBuffer.Topic, topicBuffer);
					}
				}
			}
		}

		List<Task> tasks = [];
		foreach (var topicBuffer in matchingTopicBuffers.Values)
		{
			if (!CanClientObserveTopicInternal(clientContext, topicBuffer.Topic))
				continue;

			tasks.Add(Task.Run(() =>
			{
				List<PostItem> items = isHistoryHidden ?
					[] :
					topicBuffer.GetItems(startTime, endTime, startCount, endCount, clientContext).ToList();
				// Always send the set of init items, even if empty. This allows the observer to know
				// when the data is complete and that it doesn't need to wait longer.
				clientContext.PostQueue.Enqueue(new PostItemSet(topicBuffer.Topic, items));
			}));
		}
		await Task.WhenAll(tasks).ConfigureAwait(false);

		// Send empty items set if the topic buffer does not exist (not for wildcard observers).
		// This allows the observer to know when the data is complete and that it doesn't need to
		// wait longer.
		if (glob.IsFixed && !matchingTopicBuffers.ContainsKey(topic))
		{
			clientContext.PostQueue.Enqueue(new PostItemSet(topic, []));
		}
	}

	private class TopicObserverState
	{
		public required IEnumerable<RmpClientContext> Clients;
		public List<(RmpClientContext ExistenceObserver, string Topic, bool Exists)> Entries = [];
	}

	private TopicObserverState GetTopicObserverState()
	{
		var serverClients = server.ServerClients;
		List<RmpClientContext> clients;
		lock (serverClients)
		{
			clients = serverClients.Values.Cast<RmpClientContext>().ToList();
		}

		var state = new TopicObserverState()
		{
			Clients = clients
		};
		// Iterate all clients that may be observing existence of a topic observer
		foreach (var existenceObserver in clients)
		{
			// Iterate all topics that the client is observing for existence
			foreach (string topic in existenceObserver.ExistsObservations)
			{
				bool exists = clients.Any(c => c.IsObserving(
					topic,
					auth => HasClientAuthorizationInternal(existenceObserver, auth)));
				state.Entries.Add((existenceObserver, topic, exists));
			}
		}
		return state;
	}

	private void CompareObserverState(TopicObserverState previousState)
	{
		var notifiedClients = new HashSet<RmpClientContext>();
		// Iterate all clients and topics that have been collected before
		foreach (var (existenceObserver, topic, exists) in previousState.Entries)
		{
			bool existsNow = previousState.Clients.Any(c => c.IsObserving(
				topic,
				auth => HasClientAuthorizationInternal(existenceObserver, auth)));
			if (existsNow != exists)
			{
				existenceObserver.PostQueue.Enqueue(new PostItemEx
				{
					Topic = topic,
					Exists = existsNow
				});
				notifiedClients.Add(existenceObserver);
			}
		}
		foreach (var existenceObserver in notifiedClients)
		{
			if (!existenceObserver.PostQueue.IsEmpty)
				existenceObserver.NotifyObserversEvent.Set();
		}
	}

	/// <summary>
	/// Determines whether any observer currently exists for the specified topic.
	/// </summary>
	/// <param name="topic">The topic to check.</param>
	/// <returns>true if there is an observer; otherwise, false.</returns>
	public bool IsTopicObserved(string topic)
	{
		lock (server.ServerClients)
		{
			return server.ServerClients.Values
				.Cast<RmpClientContext>()
				.Any(c => c.IsObserving(topic, auth => HasClientAuthorizationInternal(c, auth)));
		}
	}

	#endregion Observer helper methods

	#region Topic buffers

	/// <summary>
	/// Returns a topic buffer for post items. If the topic does not exist yet, it may be created
	/// and added.
	/// </summary>
	/// <param name="topic">The topic to post to.</param>
	/// <param name="weak">Specifies that only non-default implementations should be created. If
	///   the topic does not match a specialized topic buffer implementation, null is returned.</param>
	/// <returns>A <see cref="ITopicBuffer"/> object, or null if there is none for a weak request or
	///   the router is being disposed.</returns>
	/// <remarks>
	/// See the remarks of the <see cref="CreateTopicBuffer"/> method for an explanation of the
	/// <paramref name="weak"/> parameter.
	/// </remarks>
	protected virtual ITopicBuffer? GetOrCreateTopicBuffer(string topic, bool weak)
	{
		lock (topicBuffers)
		{
			if (isTopicBufferCreationStopped)
				return null;

			if (!topicBuffers.TryGetValue(topic, out var topicBuffer))
			{
				topicBuffer = CreateTopicBuffer(topic, weak);
				if (topicBuffer != null)
				{
					topicBuffers.Add(topic, topicBuffer);
				}
			}
			return topicBuffer;
		}
	}

	/// <summary>
	/// Creates a new topic buffer for posted items.
	/// </summary>
	/// <param name="topic">The topic to post to.</param>
	/// <param name="weak">Specifies that only non-default implementations should be created. If
	///   the topic does not match a specialized topic buffer implementation, null is returned.</param>
	/// <returns>An <see cref="ITopicBuffer"/> object. If null is returned, no buffer will be
	///   used for the topic this time. <see cref="CreateTopicBuffer"/> will be called again for
	///   the next post request.</returns>
	/// <remarks>
	/// <para>
	/// The base method creates a new instance of the <see cref="MemoryTopicBuffer"/> class.
	/// </para>
	/// <para>
	/// Weak mode is used together with registered topics and patterns to provide storage-backed
	/// topic buffers for observers before new data was posted to them. The default
	/// <see cref="MemoryTopicBuffer"/> class is always empty when created, so it needs not be
	/// created for an observer that wants initial data. Storage-backed topic buffer
	/// implementations, however, can provide data when created, so they must be created for an
	/// observer. Any topic buffer is always created when new data is posted to a topic.
	/// </para>
	/// </remarks>
	protected virtual ITopicBuffer? CreateTopicBuffer(string topic, bool weak = false)
	{
		if (weak)
			return null;
		return new MemoryTopicBuffer(topic);
	}

	/// <summary>
	/// Returns all available topics for which non-default topic buffers could be created.
	/// </summary>
	/// <returns>The available topics.</returns>
	/// <remarks>
	/// <para>
	/// These topics are retrieved and matched when a wildcard subscription is requested by a
	/// client. Normally those can only be matched against explicitly registered topics (besides
	/// already existing topic buffers), but not against registered topic patterns. To allow such
	/// wildcard subscriptions, too, the derived class can make an effort to gather all available
	/// topics that might be relevant for a client subscription with historic data.
	/// </para>
	/// <para>
	/// If this method is not overridden, it returns an empty sequence and effectively makes it
	/// impossible to retrieve initial subscription items for wildcard subscriptions with topics
	/// that do not exist yet and are only registered through a pattern.
	/// </para>
	/// </remarks>
	protected virtual IEnumerable<string> GetAvailableTopics()
	{
		return [];
	}

	#endregion Topic buffers

	#region Extension methods

	/// <summary>
	/// Returns the authentication methods to offer to a client in the server handshake.
	/// </summary>
	/// <param name="clientContext">The client connection.</param>
	/// <param name="identity">The identity assigned to the connection.</param>
	/// <returns>The authentication methods.</returns>
	protected virtual string[]? GetAuthMethods(ClientContext clientContext, IIdentity? identity)
	{
		return null;
	}

	private string[]? GetAuthMethodsInternal(ClientContext clientContext, IIdentity? identity)
	{
		if (clientContext.Connection is LoopbackConnection)
			return null;
		return GetAuthMethods(clientContext, identity);
	}

	/// <summary>
	/// Called when a handshake was received from a client to validate the data.
	/// </summary>
	/// <param name="handshakeData">The received handshake data from the client.</param>
	/// <param name="clientContext">The client connection.</param>
	/// <returns>The handshake confirmation for the client; and an identity to assign to the
	///   connection, if authenticated.</returns>
	protected virtual Task<(string Confirmation, IIdentity? Identity)> ValidateClientHandshake(
		RmpHandshakeData handshakeData, ClientContext clientContext)
	{
		return Task.FromResult<(string, IIdentity?)>(default);
	}

	private Task<(string Confirmation, IIdentity? Identity)> ValidateClientHandshakeInternal(
		RmpHandshakeData handshakeData, ClientContext clientContext)
	{
		if (clientContext.Connection is LoopbackConnection)
			return Task.FromResult<(string, IIdentity?)>(("OK", null));
		return ValidateClientHandshake(handshakeData, clientContext);
	}

	/// <summary>
	/// Called when a client is observing a topic, after the request was validated and before the
	/// observation was actually registered. Overriding this method allows on-demand preparation of
	/// topic buffers that a client is interested in.
	/// </summary>
	/// <param name="clientContext">The client.</param>
	/// <param name="topic">The observed topic. May be a pattern expression.</param>
	/// <param name="startTime">The earliest time to send buffered items from. If unset, no items
	///   are looked up by time.</param>
	/// <param name="startCount">The number of additional buffered items to send before
	///   <paramref name="startTime"/>.</param>
	/// <remarks>
	/// The base method does nothing and does not need to be called from derived classes.
	/// </remarks>
	protected virtual void PrepareObservation(
		ClientContext clientContext, string topic, DateTime? startTime, int startCount)
	{
	}

	/// <summary>
	/// Determines whether a client is allowed to receive post items of a topic. Any client can
	/// always observe any topic but will only receive data for allowed topics.
	/// </summary>
	/// <param name="clientContext">The client.</param>
	/// <param name="topic">The topic. No pattern expressions allowed.</param>
	/// <remarks>
	/// The base method allows all requests and does not need to be called from derived classes.
	/// </remarks>
	protected virtual bool CanClientObserveTopic(ClientContext clientContext, string topic)
	{
		return true;
	}

	private bool CanClientObserveTopicInternal(ClientContext clientContext, string topic)
	{
		if (clientContext.Connection is LoopbackConnection)
			return true;
		return CanClientObserveTopic(clientContext, topic);
	}

	/// <summary>
	/// Determines whether a client is allowed to post items to a topic. If a client tries to post
	/// to a disallowed topic, an error is returned.
	/// </summary>
	/// <param name="clientContext">The client.</param>
	/// <param name="topic">The topic. No pattern expressions allowed.</param>
	/// <remarks>
	/// The base method allows all requests and does not need to be called from derived classes.
	/// </remarks>
	protected virtual bool CanClientPostToTopic(ClientContext clientContext, string topic)
	{
		return true;
	}

	private bool CanClientPostToTopicInternal(ClientContext clientContext, string topic)
	{
		if (clientContext.Connection is LoopbackConnection)
			return true;
		return CanClientPostToTopic(clientContext, topic);
	}

	/// <summary>
	/// Determines whether a client has a required authorization for posting to an observer. A
	/// client will only see those observers whose required authorization it has. This includes
	/// existence observations. When posting with confirmation request to a topic that has no
	/// visible observers (as to the required authorization), an empty result set is returned.
	/// </summary>
	/// <param name="clientContext">The client.</param>
	/// <param name="identity">The identity assigned to the connection.</param>
	/// <param name="auth">The required authorization.</param>
	/// <remarks>
	/// The base method denies all requests and does not need to be called from derived classes.
	/// </remarks>
	protected virtual bool HasClientAuthorization(
		ClientContext clientContext, IIdentity? identity, string auth)
	{
		return false;
	}

	private bool HasClientAuthorizationInternal(RmpClientContext clientContext, string auth)
	{
		if (clientContext.Connection is LoopbackConnection)
			return true;
		return HasClientAuthorization(clientContext, clientContext.Identity, auth);
	}

	/// <summary>
	/// Preprocesses a post item before it is added to the topic buffer and dispatched to observers.
	/// </summary>
	/// <param name="item">The received post item. This can be modified as desired.</param>
	/// <param name="request">The original request message.</param>
	/// <param name="clientContext">The client that sent the message.</param>
	/// <returns>true to continue processing the item; false to discard the item.</returns>
	/// <remarks>
	/// A discarded item is neither buffered nor dispatched. If the post requests a confirmation, it
	/// gets an empty result set, as if no observer had received the item.
	/// </remarks>
	protected virtual Task<bool> PreProcessPostItem(
		PostItem item, RmpMessage request, ClientContext clientContext)
	{
		return Task.FromResult(true);
	}

	#endregion Extension methods
}
