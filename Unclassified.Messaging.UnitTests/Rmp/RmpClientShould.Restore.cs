using System.Text.Json.Nodes;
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
	/// time before now as the original observation.
	/// </summary>
	/// <remarks>
	/// The client reconnects after at least 500 ms, so a restored start time that equals the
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
		await client.Observe(
			"test.1",
			startTime: startTime,
			cancellationToken: TestContext.CancellationToken);

		router.DropClientConnections();
		var restoredRequest = await router
			.WaitForRequestAfterReconnect(request => request.Topic == "test.1")
			.WaitAsync(WaitLimit, TestContext.CancellationToken);

		var restoredStartTime = RmpMessage.DeserializeDateTime(restoredRequest.Start);
		Assert.IsNotNull(restoredStartTime);
		double shiftSeconds = (restoredStartTime.Value - startTime).TotalSeconds;
		Assert.IsGreaterThanOrEqualTo(0.4, shiftSeconds);
		Assert.IsLessThan(10.0, shiftSeconds);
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
	[DataRow(false)]
	[DataRow(true)]
	public async Task RestoreOnlyDesiredObservations(bool isUnobserved)
	{
		await using var router = new RequestRecordingRouter();
		int port = StartLoopbackServer(router);
		await using var client = await ConnectLoopbackClient(
			new RmpClient(),
			port,
			TestContext.CancellationToken);
		await client.Observe("test.keep", cancellationToken: TestContext.CancellationToken);
		if (isUnobserved)
		{
			await client.Observe("test.drop", cancellationToken: TestContext.CancellationToken);
			await client.Unobserve("test.drop", TestContext.CancellationToken);
		}
		else
		{
			await client.Observe(
				"test.drop",
				autoRestore: false,
				cancellationToken: TestContext.CancellationToken);
		}

		router.DropClientConnections();
		await router
			.WaitForRequestAfterReconnect(request => request.Topic == "test.keep")
			.WaitAsync(WaitLimit, TestContext.CancellationToken);
		await client.Ping(cancellationToken: TestContext.CancellationToken);

		Assert.DoesNotContain("test.drop", router.GetTopicsAfterReconnect());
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
	/// A router that records the requests it receives and can drop the connections of its clients.
	/// </summary>
	private sealed class RequestRecordingRouter : RmpRouter
	{
		private readonly Lock sync = new();
		private readonly List<ClientContext> connectedClients = [];
		private readonly HashSet<ClientContext> droppedClients = [];
		private readonly List<RmpMessage> requestsAfterReconnect = [];
		private readonly List<RmpMessage> handledRequestsAfterReconnect = [];
		private readonly List<RequestWaiter> waiters = [];

		/// <summary>
		/// Closes the connections of all clients that are connected now.
		/// </summary>
		public void DropClientConnections()
		{
			List<ClientContext> clients;
			lock (sync)
			{
				clients = [.. connectedClients];
				droppedClients.UnionWith(clients);
			}
			foreach (var client in clients)
			{
				client.Connection.Close();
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
		/// Returns the topics of the requests that the router has received after
		/// <see cref="DropClientConnections"/>.
		/// </summary>
		public List<string?> GetTopicsAfterReconnect()
		{
			lock (sync)
			{
				return requestsAfterReconnect.Select(request => request.Topic).ToList();
			}
		}

		protected override Task OnConnection(ConnectionState state, ClientContext clientContext)
		{
			if (state == ConnectionState.Connected)
			{
				lock (sync)
				{
					connectedClients.Add(clientContext);
				}
			}
			return base.OnConnection(state, clientContext);
		}

		protected override async Task<IMessage?> OnRequest(
			IMessage message,
			ClientContext clientContext)
		{
			var request = (RmpMessage)message;
			bool isAfterReconnect;
			lock (sync)
			{
				isAfterReconnect =
					droppedClients.Count > 0 &&
					!droppedClients.Contains(clientContext);
				if (isAfterReconnect)
					requestsAfterReconnect.Add(request);
			}
			var response = await base.OnRequest(message, clientContext);
			if (isAfterReconnect)
			{
				lock (sync)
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

		private sealed record RequestWaiter(Func<RmpMessage, bool> Predicate)
		{
			public TaskCompletionSource<RmpMessage> Handled { get; } =
				new(TaskCreationOptions.RunContinuationsAsynchronously);
		}
	}
}
