using System.Collections.Concurrent;
using System.Security.Principal;
using System.Text.RegularExpressions;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp.Util;

namespace Unclassified.Messaging.Rmp.Internal;

internal class RmpClientContext : ClientContext
{
	#region Private data

	private readonly List<TopicObservation> topicObservations = [];
	private int lastObservationHandle;
	private readonly HashSet<string> existsObservations = [];
	private readonly Timer watchdogSendTimer;
	private readonly Timer watchdogReceiveTimer;

	#endregion Private data

	#region Constructor

	protected internal RmpClientContext(IConnection connection, MessagingCore messagingCore)
		: base(connection, messagingCore)
	{
		watchdogSendTimer = new Timer(HandleWatchdogSendTimerElapsed);
		watchdogReceiveTimer = new Timer(HandleWatchdogReceiveTimerElapsed);
	}

	#endregion Constructor

	internal SemaphoreSlim SendMutex { get; } = new SemaphoreSlim(1, 1);

	/// <summary>
	/// Gets or sets the identity for this connection.
	/// </summary>
	public IIdentity? Identity { get; set; }

	public bool AddToTopicBuffer { get; set; } = true;

	/// <summary>
	/// Gets or sets a value indicating whether an earlier connection of the <see cref="RmpClient"/>
	/// had completed its handshake before this one; used on the client side only.
	/// </summary>
	internal bool IsReconnected { get; set; }

	#region Post properties

	/// <summary>
	/// The post items to be forwarded to the observer on this connection.
	/// </summary>
	internal ConcurrentQueue<InternalPostItem> PostQueue { get; } = new();

	internal AsyncAutoResetEventSingle NotifyObserversEvent { get; } = new();

	internal CancellationTokenSource NotifySubscribersCts { get; } = new();

	internal ConcurrentDictionary<long, CancellationTokenSource> PostAbortCtsById { get; } = [];

	internal ConcurrentDictionary<long, IProgress<RmpMessage>> ProgressReporterById { get; } = [];

	internal IProgress<RmpMessage>? NullConnectionProgress { get; set; }

	/// <summary>
	/// Gets or sets the token that ends the wait of a post through
	/// <see cref="RmpRouter.Post"/>, which has no connection to cancel the wait otherwise.
	/// </summary>
	internal CancellationToken NullConnectionCancellationToken { get; set; }

	#endregion Post properties

	#region Observations

	internal async Task<(long Handle, bool Added)> Observe(
		string topic,
		int prio,
		bool exclusive,
		string? requireAuth,
		DateTime? startTime,
		DateTime? endTime,
		int startCount,
		int endCount,
		Func<RmpClientContext, string, DateTime?, DateTime?, int, int, bool, Task> initialize)
	{
		long handle;
		bool added;
		lock (topicObservations)
		{
			var observation = topicObservations.FirstOrDefault(o => o.Topic == topic);
			added = observation == null;
			if (observation == null)
			{
				var glob = new Glob(topic);
				observation = new TopicObservation
				{
					Handle = ++lastObservationHandle,
					Topic = topic,
					Regex = !glob.IsFixed ? glob.GetRegex() : null,
					Priority = prio,
					Exclusive = exclusive,
					RequireAuth = requireAuth
				};
				topicObservations.Add(observation);
			}
			handle = observation.Handle;
		}
		// Always send the requested data, no matter whether the observation was already active.
		// An observation with a required authorization gets no history items because the posting
		// client of a buffered item is unknown.
		bool isHistoryHidden = !string.IsNullOrWhiteSpace(requireAuth);
		await initialize(this, topic, startTime, endTime, startCount, endCount, isHistoryHidden)
			.ConfigureAwait(false);
		return (handle, added);
	}

	internal bool ObserveExists(string topic)
	{
		lock (existsObservations)
		{
			return existsObservations.Add(topic);
		}
	}

	internal (long? Handle, bool Removed) Unobserve(string topic)
	{
		lock (topicObservations)
		{
			var observation = topicObservations.FirstOrDefault(o => o.Topic == topic);
			if (observation == null)
			{
				return (null, false);
			}
			topicObservations.Remove(observation);
			return (observation.Handle, true);
		}
	}

	internal (string? Topic, bool Removed) Unobserve(long handle)
	{
		lock (topicObservations)
		{
			var observation = topicObservations.FirstOrDefault(o => o.Handle == handle);
			if (observation == null)
			{
				return (null, false);
			}
			topicObservations.Remove(observation);
			return (observation.Topic, true);
		}
	}

	internal bool UnobserveExists(string topic)
	{
		lock (existsObservations)
		{
			return existsObservations.Remove(topic);
		}
	}

	/// <summary>
	/// Determines whether the client is observing the topic.
	/// </summary>
	/// <param name="topic">The topic to test.</param>
	/// <param name="checkClientAuth">A delegate that determines whether the asking client has the
	///   matching observation's required authorization.</param>
	/// <returns>true if the client is observing the topic; otherwise, false.</returns>
	internal bool IsObserving(string topic, Func<string, bool>? checkClientAuth = null)
	{
		lock (topicObservations)
		{
			return topicObservations.Any(o =>
				(o.Regex?.IsMatch(topic) ?? o.Topic == topic) &&
				(string.IsNullOrWhiteSpace(o.RequireAuth) ||
					checkClientAuth == null ||
					checkClientAuth(o.RequireAuth)));
		}
	}

	internal bool IsObservingExclusively(Regex regex)
	{
		lock (topicObservations)
		{
			return topicObservations.Any(o => o.Exclusive && regex.IsMatch(o.Topic));
		}
	}

	internal (int, DateTime) GetTopicPriorityAndTime(string topic)
	{
		lock (topicObservations)
		{
			var matching = topicObservations.Where(o => o.Regex?.IsMatch(topic) ?? o.Topic == topic).ToList();
			int maxPrio = matching.Max(o => o.Priority);
			DateTime latestTime = matching.Where(o => o.Priority == maxPrio).Max(o => o.Time);
			return (maxPrio, latestTime);
		}
	}

	internal bool IsObservingExists(string topic)
	{
		lock (existsObservations)
		{
			return existsObservations.Contains(topic);
		}
	}

	internal IEnumerable<string> ExistsObservations
	{
		get
		{
			lock (existsObservations)
			{
				return existsObservations.ToList();
			}
		}
	}

	#endregion Observations

	#region Watchdog members

	internal int WatchdogSendIntervalSeconds { get; private set; }

	internal void SetWatchdogSendTimer(int seconds)
	{
		WatchdogSendIntervalSeconds = seconds;
		UpdateWatchdogSendTimer();
	}

	internal void UpdateWatchdogSendTimer()
	{
		int seconds = WatchdogSendIntervalSeconds;
		// Set send timer to half of the timeout, with some jitter
		double div = 2 + (Random.Shared.NextDouble() - 0.5) / 10;
		watchdogSendTimer.Change(seconds > 0 ? (int)(seconds * 1000 / div) : Timeout.Infinite, Timeout.Infinite);
	}

	private void HandleWatchdogSendTimerElapsed(object? state)
	{
		// The method catches all exceptions itself
		SendWatchdogMessage().Forget(null);
	}

	private async Task SendWatchdogMessage()
	{
		try
		{
			var message = new RmpMessage();
			await messagingCore.SendWithoutResponse(message, Connection).ConfigureAwait(false);
		}
		catch
		{
			// Nothing we can do. The connection was either already closed, or it will be
			// dropped by the other side if no data was sent within the watchdog interval.
		}
	}

	internal int WatchdogReceiveIntervalSeconds { get; private set; }

	internal void SetWatchdogReceiveTimer(int seconds)
	{
		WatchdogReceiveIntervalSeconds = seconds;
		watchdogReceiveTimer.Change(seconds > 0 ? seconds * 1000 : Timeout.Infinite, Timeout.Infinite);
	}

	internal void UpdateWatchdogReceiveTimer()
	{
		int seconds = WatchdogReceiveIntervalSeconds;
		watchdogReceiveTimer.Change(seconds > 0 ? seconds * 1000 : Timeout.Infinite, Timeout.Infinite);
	}

	private void HandleWatchdogReceiveTimerElapsed(object? state)
	{
		// The method catches all exceptions itself
		CloseAfterWatchdogTimeout().Forget(null);
	}

	private async Task CloseAfterWatchdogTimeout()
	{
		try
		{
			// Send an error message, in case it may be heard
			var message = RmpMessage.FromError(RemoteError.Watchdog, "Watchdog timeout, disconnecting.");
			await messagingCore.SendWithoutResponse(message, Connection).ConfigureAwait(false);
		}
		catch
		{
			// Nothing we can do. Continue with the rest.
		}

		try
		{
			await Connection.Flush(CancellationToken.None).ConfigureAwait(false);
			Connection.Close();
		}
		catch
		{
			// Nothing we can do.
		}
	}

	#endregion Watchdog members

	internal void GoodBye()
	{
		NotifySubscribersCts.Cancel();

		// Abort all post requests initiated by this client when disconnecting
		foreach (long key in PostAbortCtsById.Keys.ToList())
		{
			if (PostAbortCtsById.TryRemove(key, out var cts))
			{
				try
				{
					cts.Cancel();
				}
				catch (ObjectDisposedException)
				{
					// CancellationTokenSource was already disposed/removed elsewhere
				}
				finally
				{
					cts.Dispose();
				}
			}
		}

		watchdogSendTimer.Dispose();
		watchdogReceiveTimer.Dispose();
		NotifySubscribersCts.Dispose();
		SendMutex.Dispose();
	}

	private class TopicObservation
	{
		public int Handle;
		public required string Topic;
		public Regex? Regex;
		public int Priority;
		public bool Exclusive;
		public string? RequireAuth;
		public DateTime Time = DateTime.UtcNow;
	}
}
