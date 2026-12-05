using System.Collections.Concurrent;
using System.Net;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests how the client ends its requests and restores its observations when its connection to the
/// router ends.
/// </summary>
[TestClass]
public sealed class RmpClientShould
{
	private readonly TestContext testContext;

	public RmpClientShould(TestContext testContext)
	{
		this.testContext = testContext;
	}

	/// <remarks>
	/// The router only answers a confirmed post when every observer has answered or the timeout has
	/// elapsed. Once the client is gone, that answer can no longer arrive, so the wait must end with
	/// the connection.
	/// </remarks>
	[TestMethod]
	public async Task FailPendingConfirmedPostWhenDisposed()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var handlerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		await client.Observe(
			"test.1",
			handler: async _ =>
			{
				handlerEntered.TrySetResult();
				await Task.Delay(Timeout.Infinite, testContext.CancellationToken);
				return null;
			},
			cancellationToken: testContext.CancellationToken);
		var post = client.Post(
			"test.1",
			data: 1,
			self: true,
			single: true,
			confirm: true,
			timeout: TimeSpan.FromSeconds(30),
			cancellationToken: testContext.CancellationToken);
		await handlerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10), testContext.CancellationToken);

		await client.DisposeAsync();

		await Assert.ThrowsExactlyAsync<InvalidOperationException>(
			() => post.WaitAsync(TimeSpan.FromSeconds(5), testContext.CancellationToken));
	}

	/// <summary>
	/// Checks that an observation restored after a reconnect requests the history from the same
	/// time before now as the original observation.
	/// </summary>
	/// <remarks>
	/// The in-process client cannot reconnect, so this test connects over TCP on the loopback
	/// interface, and the router drops the connection.
	/// </remarks>
	[TestMethod]
	public async Task RequestSameHistoryPeriodWhenRestoringObservation()
	{
		await using var router = new ObserveRecordingRouter();
		int port = router.StartServer(IPAddress.Loopback.ToString(), 0);
		await using var client = new RmpClient();
		client.ConnectTcp(IPAddress.Loopback.ToString(), port);
		await client.Connected
			.WaitAsync(TimeSpan.FromSeconds(10), testContext.CancellationToken);
		var startTime = DateTime.UtcNow.AddHours(-1);
		await client.Observe(
			"test.1",
			startTime: startTime,
			cancellationToken: testContext.CancellationToken);

		router.CloseClientConnections();
		var restoredStartTime = await router.SecondObserveStartTime
			.WaitAsync(TimeSpan.FromSeconds(10), testContext.CancellationToken);

		Assert.IsNotNull(restoredStartTime);
		Assert.AreEqual(0, (restoredStartTime.Value - startTime).TotalSeconds, 10);
	}

	/// <summary>
	/// A router that records the start time of the observe requests it receives and can drop the
	/// connections of its clients.
	/// </summary>
	private sealed class ObserveRecordingRouter : RmpRouter
	{
		private readonly ConcurrentQueue<ClientContext> clientContexts = new();

		private readonly TaskCompletionSource<DateTime?> secondObserveStartTime =
			new(TaskCreationOptions.RunContinuationsAsynchronously);

		private int observeCount;

		/// <summary>
		/// Completes with the requested start time of the second observe request.
		/// </summary>
		public Task<DateTime?> SecondObserveStartTime => secondObserveStartTime.Task;

		public void CloseClientConnections()
		{
			while (clientContexts.TryDequeue(out var clientContext))
			{
				clientContext.Connection.Close();
			}
		}

		protected override Task<RmpMessage?> OnObserve(
			RmpMessage request,
			ClientContext clientContext)
		{
			clientContexts.Enqueue(clientContext);
			if (Interlocked.Increment(ref observeCount) == 2)
			{
				secondObserveStartTime.TrySetResult(RmpMessage.DeserializeDateTime(request.Start));
			}
			return base.OnObserve(request, clientContext);
		}
	}
}
