using System.Net;
using System.Text.Json.Nodes;
using Unclassified.Messaging.Rmp;
using static Unclassified.Messaging.UnitTests.TestSupport.LoopbackTcp;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests the requests that the client rejects or cannot complete.
/// </summary>
[TestClass]
public sealed class RmpClientShouldFailTo
{
	public TestContext TestContext { get; set; }

	/// <summary>
	/// Checks that a confirmed post whose client is disposed while it waits for the confirmation
	/// fails with an <see cref="InvalidOperationException"/>.
	/// </summary>
	/// <remarks>
	/// The router only answers a confirmed post when every observer has answered or the timeout has
	/// elapsed. Once the client is gone, that answer can no longer arrive, so the wait must end with
	/// the connection.
	/// </remarks>
	[TestMethod]
	public async Task CompleteConfirmedPostWhenDisposed()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var handlerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		await client.Observe(
			"test.1",
			handler: async _ =>
			{
				handlerEntered.TrySetResult();
				await Task.Delay(Timeout.Infinite, TestContext.CancellationToken);
				return null;
			},
			cancellationToken: TestContext.CancellationToken);
		var post = client.Post(
			"test.1",
			data: 1,
			self: true,
			single: true,
			confirm: true,
			timeout: TimeSpan.FromSeconds(30),
			cancellationToken: TestContext.CancellationToken);
		await handlerEntered.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		await client.DisposeAsync();

		await Assert.ThrowsExactlyAsync<InvalidOperationException>(
			() => post.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken));
	}

	/// <summary>
	/// Checks that an observe request without a topic is rejected.
	/// </summary>
	[TestMethod]
	[DataRow("")]
	[DataRow(" ")]
	public async Task ObserveWithoutTopic(string topic)
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();

		var ex = await Assert.ThrowsExactlyAsync<ArgumentException>(
			() => client.Observe(topic, cancellationToken: TestContext.CancellationToken));

		Assert.AreEqual("Missing topic.", ex.Message);
	}

	/// <summary>
	/// Checks that an observe request for a pattern with a handler is rejected.
	/// </summary>
	[TestMethod]
	public async Task ObservePatternWithHandler()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();

		var ex = await Assert.ThrowsExactlyAsync<ArgumentException>(
			() => client.Observe(
				"test.*",
				handler: _ => Task.FromResult<JsonNode?>(null),
				cancellationToken: TestContext.CancellationToken));

		Assert.AreEqual("Topic must not be a pattern when using a handler function.", ex.Message);
	}

	/// <summary>
	/// Checks that a client that was already started cannot connect again.
	/// </summary>
	[TestMethod]
	public async Task ConnectTcpWhenAlreadyStarted()
	{
		await using var router = new RmpRouter();
		int port = StartLoopbackServer(router);
		await using var client = new RmpClient();
		client.ConnectTcp(IPAddress.Loopback.ToString(), port);

		var ex = Assert.ThrowsExactly<InvalidOperationException>(
			() => client.ConnectTcp(IPAddress.Loopback.ToString(), port));

		Assert.AreEqual("The client was already started.", ex.Message);
	}

	/// <summary>
	/// Checks that a post of a client that is not connected fails with an
	/// <see cref="InvalidOperationException"/>.
	/// </summary>
	[TestMethod]
	public async Task PostWhileNotConnected()
	{
		await using var client = new RmpClient();

		await Assert.ThrowsExactlyAsync<InvalidOperationException>(
			() => client.Post("test.1", cancellationToken: TestContext.CancellationToken));
	}

	/// <summary>
	/// Checks that a confirmed post with a timeout that is zero, negative or longer than the router
	/// accepts once rounded up to whole seconds is rejected before it is sent.
	/// </summary>
	[TestMethod]
	[DataRow(0L)]
	[DataRow(-500L)]
	[DataRow(2_147_483_001L)]
	public async Task PostWithTimeoutOutOfRange(long timeoutMilliseconds)
	{
		await using var client = new RmpClient();

		await Assert.ThrowsExactlyAsync<ArgumentOutOfRangeException>(
			() => client.Post(
				"test.1",
				confirm: true,
				timeout: TimeSpan.FromMilliseconds(timeoutMilliseconds),
				cancellationToken: TestContext.CancellationToken));
	}

	/// <summary>
	/// Checks that a watchdog interval below 0 or above 20 days is rejected.
	/// </summary>
	[TestMethod]
	[DataRow(-1)]
	[DataRow(20 * 86400 + 1)]
	public async Task SetWatchdogWithIntervalOutOfRange(int intervalSeconds)
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();

		await Assert.ThrowsExactlyAsync<ArgumentOutOfRangeException>(
			() => client.Watchdog(intervalSeconds, TestContext.CancellationToken));
	}
}
