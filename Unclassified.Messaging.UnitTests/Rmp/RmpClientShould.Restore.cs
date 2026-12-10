using System.Text.Json.Nodes;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;
using static Unclassified.Messaging.UnitTests.TestSupport.LoopbackTcp;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Rmp;

public sealed partial class RmpClientShould
{
	/// <summary>
	/// Checks that an observation restored after a reconnect requests the history from the same
	/// times before now and with the same counts as the original observation.
	/// </summary>
	/// <remarks>
	/// The client reconnects after at least 500 ms, so a restored start or end time that equals the
	/// original one shows that the client has kept the absolute time.
	/// </remarks>
	[TestMethod]
	public async Task RequestSameHistoryPeriodWhenRestoringObservation()
	{
		await using var router = new RequestRecordingRouter();
		int port = StartLoopbackServer(router);
		await using var client = await ConnectLoopbackClient(
			new RmpClient(),
			port,
			TestContext.CancellationToken);
		var startTime = DateTime.UtcNow.AddHours(-1);
		var endTime = DateTime.UtcNow.AddMinutes(-30);
		await client.Observe(
			"test.1",
			startTime: startTime,
			endTime: endTime,
			startCount: 2,
			endCount: 3,
			cancellationToken: TestContext.CancellationToken);

		router.DropClientConnections();
		var restoredRequest = await router
			.WaitForRequestAfterReconnect(request => request.Topic == "test.1")
			.WaitAsync(WaitLimit, TestContext.CancellationToken);

		AssertShiftedByReconnect(startTime, RmpMessage.DeserializeDateTime(restoredRequest.Start));
		AssertShiftedByReconnect(endTime, RmpMessage.DeserializeDateTime(restoredRequest.End));
		Assert.AreEqual(2, restoredRequest.StartCount);
		Assert.AreEqual(3, restoredRequest.EndCount);
	}

	/// <summary>
	/// Checks that the handler of an observation receives posts again after the observation was
	/// restored.
	/// </summary>
	[TestMethod]
	public async Task PassPostsToHandlerAfterRestoringObservation()
	{
		await using var router = new RequestRecordingRouter();
		int port = StartLoopbackServer(router);
		await using var client = await ConnectLoopbackClient(
			new RmpClient(),
			port,
			TestContext.CancellationToken);
		var receivedData = new TaskCompletionSource<int>(
			TaskCreationOptions.RunContinuationsAsynchronously);
		await client.Observe(
			"test.1",
			handler: context =>
			{
				receivedData.TrySetResult(context.PostItem.Data!.GetValue<int>());
				return Task.FromResult<JsonNode?>(null);
			},
			cancellationToken: TestContext.CancellationToken);
		router.DropClientConnections();
		await router
			.WaitForRequestAfterReconnect(request => request.Topic == "test.1")
			.WaitAsync(WaitLimit, TestContext.CancellationToken);

		await router.Post("test.1", data: 1, cancellationToken: TestContext.CancellationToken);
		int data = await receivedData.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual(1, data);
	}

	/// <summary>
	/// Checks that an existence observation is restored after a reconnect, also when the router
	/// did not add it because the client already observed the existence of the topic.
	/// </summary>
	[TestMethod]
	[DataRow(false)]
	[DataRow(true)]
	public async Task RestoreExistenceObservation(bool isAlreadyObserved)
	{
		await using var router = new RequestRecordingRouter();
		int port = StartLoopbackServer(router);
		await using var client = await ConnectLoopbackClient(
			new RmpClient(),
			port,
			TestContext.CancellationToken);
		if (isAlreadyObserved)
		{
			await client.ObserveExists(
				"test.1",
				autoRestore: false,
				cancellationToken: TestContext.CancellationToken);
		}
		await client.ObserveExists("test.1", cancellationToken: TestContext.CancellationToken);

		router.DropClientConnections();
		var restoredRequest = await router
			.WaitForRequestAfterReconnect(request => request.ExistsTopic == "test.1")
			.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual(RmpMessage.Actions.Observe, restoredRequest.Action);
	}

	/// <summary>
	/// Checks that a reconnect restores no observation that was requested without automatic
	/// restore, or that was unobserved.
	/// </summary>
	/// <remarks>
	/// The client sends all restored observations at once, before it waits for any response, so
	/// the request for "test.drop" would arrive before the ping that follows the restore of
	/// "test.keep". The test relies on the router having received it by the time that it answers
	/// the ping.
	/// </remarks>
	[TestMethod]
	[DataRow(false, false)]
	[DataRow(true, false)]
	[DataRow(false, true)]
	[DataRow(true, true)]
	public async Task RestoreOnlyDesiredObservations(bool isUnobserved, bool isExistence)
	{
		await using var router = new RequestRecordingRouter();
		int port = StartLoopbackServer(router);
		await using var client = await ConnectLoopbackClient(
			new RmpClient(),
			port,
			TestContext.CancellationToken);
		await Observe(client, "test.keep", isExistence, true, TestContext.CancellationToken);
		if (isUnobserved)
		{
			await Observe(client, "test.drop", isExistence, true, TestContext.CancellationToken);
			if (isExistence)
				await client.UnobserveExists("test.drop", TestContext.CancellationToken);
			else
				await client.Unobserve("test.drop", TestContext.CancellationToken);
		}
		else
		{
			await Observe(client, "test.drop", isExistence, false, TestContext.CancellationToken);
		}

		router.DropClientConnections();
		await router
			.WaitForRequestAfterReconnect(request => GetTopic(request) == "test.keep")
			.WaitAsync(WaitLimit, TestContext.CancellationToken);
		await client.Ping(cancellationToken: TestContext.CancellationToken);

		Assert.DoesNotContain("test.drop", router.GetTopicsAfterReconnect());
	}

	/// <summary>
	/// Checks that an observation whose restore ended because the connection dropped again is
	/// restored after the next reconnect.
	/// </summary>
	[TestMethod]
	[DataRow(false)]
	[DataRow(true)]
	public async Task RestoreObservationAgainWhenConnectionDropsDuringRestore(bool isExistence)
	{
		await using var router = new RequestRecordingRouter();
		int port = StartLoopbackServer(router);
		await using var client = await ConnectLoopbackClient(
			new RmpClient(),
			port,
			TestContext.CancellationToken);
		await Observe(client, "test.1", isExistence, true, TestContext.CancellationToken);
		router.FailFirstRestore("test.1", isRejected: false);

		router.DropClientConnections();
		var restoredRequest = await router
			.WaitForRequestAfterReconnect(request => GetTopic(request) == "test.1")
			.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual(RmpMessage.Actions.Observe, restoredRequest.Action);
	}

	/// <summary>
	/// Checks that an observation whose restore the router answers with an error is logged as a
	/// warning and not restored after the next reconnect.
	/// </summary>
	/// <remarks>
	/// As in <see cref="RestoreOnlyDesiredObservations"/>, the test relies on the router having
	/// received all restored observations by the time that it answers the ping.
	/// </remarks>
	[TestMethod]
	[DataRow(false)]
	[DataRow(true)]
	public async Task ForgetObservationWhenRouterRejectsItsRestore(bool isExistence)
	{
		await using var router = new RequestRecordingRouter();
		int port = StartLoopbackServer(router);
		var logger = new WarningRecordingLogger();
		await using var client = await ConnectLoopbackClient(
			new RmpClient(logger: logger),
			port,
			TestContext.CancellationToken);
		await Observe(client, "test.keep", isExistence, true, TestContext.CancellationToken);
		await Observe(client, "test.rejected", isExistence, true, TestContext.CancellationToken);
		router.FailFirstRestore("test.rejected", isRejected: true);

		router.DropClientConnections();
		string warning = await logger.FirstWarning.WaitAsync(WaitLimit, TestContext.CancellationToken);
		router.DropClientConnections();
		await router
			.WaitForRequestAfterReconnect(request => GetTopic(request) == "test.keep")
			.WaitAsync(WaitLimit, TestContext.CancellationToken);
		await client.Ping(cancellationToken: TestContext.CancellationToken);

		Assert.Contains("\"test.rejected\"", warning);
		Assert.DoesNotContain("test.rejected", router.GetTopicsAfterReconnect());
	}

	/// <summary>
	/// Checks that the watchdog interval of the client is set again after a reconnect.
	/// </summary>
	[TestMethod]
	public async Task RestoreWatchdogAfterReconnect()
	{
		await using var router = new RequestRecordingRouter();
		int port = StartLoopbackServer(router);
		await using var client = await ConnectLoopbackClient(
			new RmpClient(),
			port,
			TestContext.CancellationToken);
		await client.Watchdog(60, TestContext.CancellationToken);

		router.DropClientConnections();
		var restoredRequest = await router
			.WaitForRequestAfterReconnect(request => request.Action == RmpMessage.Actions.Watchdog)
			.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual(60, restoredRequest.Interval);
	}

	/// <summary>
	/// Checks that <see cref="RmpClient.Connected"/> is raised on the first connection, as not
	/// reconnected and with nothing to restore.
	/// </summary>
	[TestMethod]
	public async Task RaiseConnectedOnFirstConnection()
	{
		await using var router = new RequestRecordingRouter();
		int port = StartLoopbackServer(router);
		await using var client = new RmpClient();
		var connectedEvents = Channel.CreateUnbounded<RmpClientConnectedEventArgs>();
		client.Connected += (sender, args) => connectedEvents.Writer.TryWrite(args);

		await ConnectLoopbackClient(client, port, TestContext.CancellationToken);
		var connectedArgs = await ReadNext(connectedEvents);

		Assert.IsFalse(connectedArgs.IsReconnected);
		Assert.IsTrue(connectedArgs.IsRestored);
	}

	/// <summary>
	/// Checks that <see cref="RmpClient.Connected"/> is raised after a reconnect once the router has
	/// handled the restored observation.
	/// </summary>
	[TestMethod]
	public async Task RaiseConnectedAfterRestoringObservations()
	{
		await using var router = new RequestRecordingRouter();
		int port = StartLoopbackServer(router);
		await using var client = new RmpClient();
		var connectedEvents = Channel.CreateUnbounded<(
			RmpClientConnectedEventArgs Args,
			bool IsRestoreHandled)>();
		client.Connected += (sender, args) =>
		{
			bool isRestoreHandled = router
				.WaitForRequestAfterReconnect(request => request.Topic == "test.1")
				.IsCompleted;
			connectedEvents.Writer.TryWrite((args, isRestoreHandled));
		};
		await ConnectLoopbackClient(client, port, TestContext.CancellationToken);
		await ReadNext(connectedEvents);
		await client.Observe("test.1", cancellationToken: TestContext.CancellationToken);

		router.DropClientConnections();
		var (connectedArgs, isRestoreHandled) = await ReadNext(connectedEvents);

		Assert.IsTrue(connectedArgs.IsReconnected);
		Assert.IsTrue(connectedArgs.IsRestored);
		Assert.IsTrue(isRestoreHandled);
	}

	/// <summary>
	/// Checks that <see cref="RmpClient.Connected"/> is raised after a reconnect as not restored when
	/// the router answers the restore of an observation with an error.
	/// </summary>
	[TestMethod]
	public async Task RaiseConnectedNotRestoredWhenRouterRejectsRestore()
	{
		await using var router = new RequestRecordingRouter();
		int port = StartLoopbackServer(router);
		await using var client = new RmpClient();
		var connectedEvents = Channel.CreateUnbounded<RmpClientConnectedEventArgs>();
		client.Connected += (sender, args) => connectedEvents.Writer.TryWrite(args);
		await ConnectLoopbackClient(client, port, TestContext.CancellationToken);
		await ReadNext(connectedEvents);
		await client.Observe("test.1", cancellationToken: TestContext.CancellationToken);
		router.FailFirstRestore("test.1", isRejected: true);

		router.DropClientConnections();
		var connectedArgs = await ReadNext(connectedEvents);

		Assert.IsTrue(connectedArgs.IsReconnected);
		Assert.IsFalse(connectedArgs.IsRestored);
	}

	/// <summary>
	/// Asserts that a restored time is later than the original time by about the reconnect delay.
	/// </summary>
	private static void AssertShiftedByReconnect(DateTime originalTime, DateTime? restoredTime)
	{
		Assert.IsNotNull(restoredTime);
		double shiftSeconds = (restoredTime.Value - originalTime).TotalSeconds;
		Assert.IsGreaterThanOrEqualTo(0.4, shiftSeconds);
		Assert.IsLessThan(10.0, shiftSeconds);
	}

	/// <summary>
	/// Observes a topic, or the existence of its observers.
	/// </summary>
	private static Task<RmpMessage> Observe(
		RmpClient client,
		string topic,
		bool isExistence,
		bool autoRestore,
		CancellationToken cancellationToken) =>
		isExistence ?
			client.ObserveExists(topic, autoRestore, cancellationToken: cancellationToken) :
			client.Observe(topic, autoRestore: autoRestore, cancellationToken: cancellationToken);

	/// <summary>
	/// Waits for the next item that is written to a channel.
	/// </summary>
	private async Task<T> ReadNext<T>(Channel<T> channel) =>
		await channel.Reader
			.ReadAsync(TestContext.CancellationToken)
			.AsTask()
			.WaitAsync(WaitLimit, TestContext.CancellationToken);

	/// <summary>
	/// Returns the topic of a request, or its existence topic.
	/// </summary>
	private static string? GetTopic(RmpMessage request) => request.Topic ?? request.ExistsTopic;

	/// <summary>
	/// A router that records the requests it receives and can drop the connections of its clients.
	/// </summary>
	/// <remarks>
	/// The router records only the requests of the clients that have connected after the latest
	/// drop of their connections.
	/// </remarks>
	private sealed class RequestRecordingRouter : RmpRouter
	{
		private readonly Lock sync = new();
		private readonly List<ClientContext> connectedClients = [];
		private readonly HashSet<ClientContext> droppedClients = [];
		private readonly List<RmpMessage> requestsAfterReconnect = [];
		private readonly List<RmpMessage> handledRequestsAfterReconnect = [];
		private readonly List<RequestWaiter> waiters = [];
		private string? failingRestoreTopic;
		private bool isRestoreRejected;

		/// <summary>
		/// Closes the connections of all clients that are connected now.
		/// </summary>
		public void DropClientConnections()
		{
			List<ClientContext> clients;
			lock (sync)
			{
				clients = [.. connectedClients];
				connectedClients.Clear();
				ForgetClients(clients);
			}
			foreach (var client in clients)
			{
				client.Connection.Close();
			}
		}

		/// <summary>
		/// Lets the first observe request for the topic, or for the existence of its observers, after
		/// a reconnect fail, either by an error response or by closing the connection without a
		/// response.
		/// </summary>
		public void FailFirstRestore(string topic, bool isRejected)
		{
			lock (sync)
			{
				failingRestoreTopic = topic;
				isRestoreRejected = isRejected;
			}
		}

		/// <summary>
		/// Waits until the router has handled a matching request of a client that has connected
		/// after <see cref="DropClientConnections"/>.
		/// </summary>
		public Task<RmpMessage> WaitForRequestAfterReconnect(Func<RmpMessage, bool> predicate)
		{
			lock (sync)
			{
				var handledRequest = handledRequestsAfterReconnect.FirstOrDefault(predicate);
				if (handledRequest != null)
					return Task.FromResult(handledRequest);
				var waiter = new RequestWaiter(predicate);
				waiters.Add(waiter);
				return waiter.Handled.Task;
			}
		}

		/// <summary>
		/// Returns the topics or existence topics of the requests that the router has received after
		/// <see cref="DropClientConnections"/>.
		/// </summary>
		public List<string?> GetTopicsAfterReconnect()
		{
			lock (sync)
			{
				return requestsAfterReconnect.Select(GetTopic).ToList();
			}
		}

		protected override Task HandleConnection(ConnectionState state, ClientContext clientContext)
		{
			if (state == ConnectionState.Connected)
			{
				lock (sync)
				{
					connectedClients.Add(clientContext);
				}
			}
			return base.HandleConnection(state, clientContext);
		}

		protected override async Task<IMessage?> HandleRequest(
			IMessage message,
			ClientContext clientContext)
		{
			var request = (RmpMessage)message;
			bool isAfterReconnect;
			bool isFailing;
			lock (sync)
			{
				isAfterReconnect = IsReconnected(clientContext);
				if (isAfterReconnect)
					requestsAfterReconnect.Add(request);
				isFailing =
					isAfterReconnect &&
					request.Action == RmpMessage.Actions.Observe &&
					GetTopic(request) == failingRestoreTopic;
				if (isFailing)
				{
					failingRestoreTopic = null;
					if (!isRestoreRejected)
					{
						connectedClients.Remove(clientContext);
						ForgetClients([clientContext]);
					}
				}
			}
			if (isFailing)
				return FailRestore(clientContext);
			var response = await base.HandleRequest(message, clientContext);
			lock (sync)
			{
				if (IsReconnected(clientContext))
				{
					handledRequestsAfterReconnect.Add(request);
					foreach (var waiter in waiters.Where(waiter => waiter.Predicate(request)))
					{
						waiter.Handled.TrySetResult(request);
					}
				}
			}
			return response;
		}

		/// <summary>
		/// Answers a failing restore with an error response, or closes its connection.
		/// </summary>
		private IMessage? FailRestore(ClientContext clientContext)
		{
			if (isRestoreRejected)
				throw new RemoteException(RemoteError.Unauthorized, "Restore rejected.");
			clientContext.Connection.Close();
			return null;
		}

		/// <summary>
		/// Marks the clients as dropped and discards the requests recorded so far.
		/// </summary>
		/// <remarks>
		/// Must be called with the lock held.
		/// </remarks>
		private void ForgetClients(IEnumerable<ClientContext> clients)
		{
			droppedClients.UnionWith(clients);
			requestsAfterReconnect.Clear();
			handledRequestsAfterReconnect.Clear();
		}

		/// <summary>
		/// Determines whether the client has connected after the latest drop of a connection.
		/// </summary>
		/// <remarks>
		/// Must be called with the lock held.
		/// </remarks>
		private bool IsReconnected(ClientContext clientContext) =>
			droppedClients.Count > 0 &&
			!droppedClients.Contains(clientContext);

		private sealed record RequestWaiter(Func<RmpMessage, bool> Predicate)
		{
			public TaskCompletionSource<RmpMessage> Handled { get; } =
				new(TaskCreationOptions.RunContinuationsAsynchronously);
		}
	}

	/// <summary>
	/// A logger that provides the message of the first warning.
	/// </summary>
	private sealed class WarningRecordingLogger : ILogger
	{
		private readonly TaskCompletionSource<string> firstWarning =
			new(TaskCreationOptions.RunContinuationsAsynchronously);

		public Task<string> FirstWarning => firstWarning.Task;

		public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

		public bool IsEnabled(LogLevel logLevel) => true;

		public void Log<TState>(
			LogLevel logLevel,
			EventId eventId,
			TState state,
			Exception? exception,
			Func<TState, Exception?, string> formatter)
		{
			if (logLevel == LogLevel.Warning)
				firstWarning.TrySetResult(formatter(state, exception));
		}
	}
}
