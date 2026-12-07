using System.Text.Json.Nodes;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Rmp;
using static Unclassified.Messaging.UnitTests.TestSupport.LoopbackTcp;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests the requests that the router rejects.
/// </summary>
[TestClass]
public sealed class RmpRouterShouldFailTo
{
	public TestContext TestContext { get; set; }

	/// <summary>
	/// Checks that a post to a topic that the sender may not post to is rejected and not kept in
	/// the topic buffer.
	/// </summary>
	[TestMethod]
	public async Task PostToTopicWithoutPermission()
	{
		await using var router = new RmpRouterShould.AuthorizingRouter();

		var ex = await Assert.ThrowsExactlyAsync<UnauthorizedAccessException>(
			() => router.Post(
				"readonly.1",
				data: 1,
				cancellationToken: TestContext.CancellationToken));

		Assert.AreEqual("Not allowed to post to this topic.", ex.Message);
		Assert.IsEmpty(router.GetTopicItems("readonly.1", null, null, 10, 0));
	}

	/// <summary>
	/// Checks that the wait of a confirmed post ends with a cancellation when its token is
	/// cancelled before an observer has answered.
	/// </summary>
	[TestMethod]
	public async Task ConfirmPostWhenWaitIsCancelled()
	{
		await using var router = new RmpRouter();
		var handlerEntered = new TaskCompletionSource(
			TaskCreationOptions.RunContinuationsAsynchronously);
		await router.GetClient().Observe(
			"test.1",
			handler: async context =>
			{
				handlerEntered.TrySetResult();
				await Task.Delay(WaitLimit, context.CancellationToken);
				return null;
			},
			cancellationToken: TestContext.CancellationToken);
		using var postCts = CancellationTokenSource.CreateLinkedTokenSource(
			TestContext.CancellationToken);
		var post = router.Post(
			"test.1",
			confirm: true,
			timeout: TimeSpan.FromSeconds(30),
			cancellationToken: postCts.Token);
		await handlerEntered.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		postCts.Cancel();

		await Assert.ThrowsAsync<OperationCanceledException>(() => post.WaitAsync(WaitLimit));
	}

	/// <summary>
	/// Checks that a post to a missing topic or to a pattern is rejected.
	/// </summary>
	[TestMethod]
	[DataRow(" ", "Missing topic.")]
	[DataRow("test.*", "Topic must not be a pattern.")]
	public async Task PostToInvalidTopic(string topic, string expectedMessage)
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();

		var ex = await Assert.ThrowsExactlyAsync<RemoteException>(
			() => client.Post(topic, data: 1, cancellationToken: TestContext.CancellationToken));

		Assert.AreEqual(RemoteError.InvalidData, ex.Code);
		Assert.EndsWith(expectedMessage, ex.Message);
	}

	/// <summary>
	/// Checks that a confirmed post request with a timeout of 0, a negative timeout or one above
	/// the maximum is rejected.
	/// </summary>
	/// <remarks>
	/// <see cref="RmpClient.Post"/> checks the timeout itself, so the request is sent over a raw
	/// connection.
	/// </remarks>
	[TestMethod]
	[DataRow(0, "Confirmation timeout must be a positive number.")]
	[DataRow(-1, "Confirmation timeout must be a positive number.")]
	[DataRow(int.MaxValue / 1000 + 1, "Confirmation timeout exceeds maximum value.")]
	public async Task ConfirmPostWithInvalidTimeout(int timeoutSeconds, string expectedMessage)
	{
		await using var router = new RmpRouter();
		int port = StartLoopbackServer(router);
		using var connection = await RawRmpConnection.Connect(port, TestContext.CancellationToken);
		var request = new JsonObject
		{
			["id"] = 1,
			["action"] = RmpMessage.Actions.Post,
			["topic"] = "test.1",
			["confirm"] = true,
			["timeout"] = timeoutSeconds
		};

		await connection.Send(request, TestContext.CancellationToken);
		var response = await connection
			.Receive(TestContext.CancellationToken)
			.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual("invalidData", (string?)response!["error"]);
		Assert.EndsWith(expectedMessage, (string?)response["errorMessage"]);
	}

	/// <summary>
	/// Checks that a confirmed post with a timeout that is zero, negative or longer than the router
	/// accepts once rounded up to whole seconds is rejected.
	/// </summary>
	[TestMethod]
	[DataRow(0L)]
	[DataRow(-500L)]
	[DataRow(2_147_483_001L)]
	public async Task PostWithTimeoutOutOfRange(long timeoutMilliseconds)
	{
		await using var router = new RmpRouter();

		await Assert.ThrowsExactlyAsync<ArgumentOutOfRangeException>(
			() => router.Post(
				"test.1",
				confirm: true,
				timeout: TimeSpan.FromMilliseconds(timeoutMilliseconds),
				cancellationToken: TestContext.CancellationToken));
	}

	/// <summary>
	/// Checks that the internal client cannot be got once the router is disposed, whether or not
	/// it was created before.
	/// </summary>
	[TestMethod]
	[DataRow(false)]
	[DataRow(true)]
	public async Task GetClientWhenDisposed(bool hasEarlierClient)
	{
		var router = new RmpRouter();
		if (hasEarlierClient)
			router.GetClient();
		await router.DisposeAsync();

		Assert.ThrowsExactly<ObjectDisposedException>(() => router.GetClient());
	}

	/// <summary>
	/// Checks that an exclusive observation of a pattern is rejected.
	/// </summary>
	[TestMethod]
	public async Task ObserveExclusivelyWithPattern()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();

		var ex = await Assert.ThrowsExactlyAsync<RemoteException>(
			() => client.Observe(
				"test.*",
				exclusive: true,
				cancellationToken: TestContext.CancellationToken));

		Assert.AreEqual(RemoteError.InvalidData, ex.Code);
		Assert.EndsWith("Exclusive observers cannot use topic patterns.", ex.Message);
	}

	/// <summary>
	/// Checks that an exclusive observation is rejected while another client observes the topic.
	/// </summary>
	[TestMethod]
	public async Task ObserveExclusivelyWhenOtherObserverExists()
	{
		await using var router = new RmpRouter();
		int port = StartLoopbackServer(router);
		await using var tcpClient = await ConnectLoopbackClient(
			new RmpClient(),
			port,
			TestContext.CancellationToken);
		await router.GetClient().Observe(
			"test.1",
			cancellationToken: TestContext.CancellationToken);

		var ex = await Assert.ThrowsExactlyAsync<RemoteException>(
			() => tcpClient.Observe(
				"test.1",
				exclusive: true,
				cancellationToken: TestContext.CancellationToken));

		Assert.AreEqual(RemoteError.InvalidData, ex.Code);
	}

	/// <summary>
	/// Checks that an observation of a topic, or of a pattern that matches it, is rejected while
	/// another client observes the topic exclusively.
	/// </summary>
	[TestMethod]
	[DataRow("test.1")]
	[DataRow("test.*")]
	public async Task ObserveWhenExclusiveObserverExists(string topic)
	{
		await using var router = new RmpRouter();
		int port = StartLoopbackServer(router);
		await using var tcpClient = await ConnectLoopbackClient(
			new RmpClient(),
			port,
			TestContext.CancellationToken);
		await router.GetClient().Observe(
			"test.1",
			exclusive: true,
			cancellationToken: TestContext.CancellationToken);

		var ex = await Assert.ThrowsExactlyAsync<RemoteException>(
			() => tcpClient.Observe(topic, cancellationToken: TestContext.CancellationToken));

		Assert.AreEqual(RemoteError.InvalidData, ex.Code);
	}

	/// <summary>
	/// Checks that a watchdog request without an interval, or with an interval below 0 or above
	/// 20 days, is rejected.
	/// </summary>
	/// <remarks>
	/// <see cref="RmpClient.Watchdog"/> checks the interval itself, so the request is sent over a
	/// raw connection.
	/// </remarks>
	[TestMethod]
	[DataRow(-1)]
	[DataRow(20 * 86400 + 1)]
	[DataRow(null)]
	public async Task SetWatchdogWithInvalidInterval(int? intervalSeconds)
	{
		await using var router = new RmpRouter();
		int port = StartLoopbackServer(router);
		using var connection = await RawRmpConnection.Connect(port, TestContext.CancellationToken);
		var request = new JsonObject { ["id"] = 1, ["action"] = RmpMessage.Actions.Watchdog };
		if (intervalSeconds != null)
			request["interval"] = intervalSeconds;

		await connection.Send(request, TestContext.CancellationToken);
		var response = await connection
			.Receive(TestContext.CancellationToken)
			.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual("invalidData", (string?)response!["error"]);
	}
}
