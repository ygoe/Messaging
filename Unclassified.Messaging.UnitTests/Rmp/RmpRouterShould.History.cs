using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using Unclassified.Messaging.Rmp;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Rmp;

public sealed partial class RmpRouterShould
{
	/// <summary>
	/// Checks that an observer receives the buffered items between its start and end time, and the
	/// end count of items after that.
	/// </summary>
	[TestMethod]
	[DataRow(0, "2")]
	[DataRow(1, "2, 3")]
	public async Task SendHistoryBetweenStartAndEndTime(int endCount, string expectedData)
	{
		await using var router = new RmpRouter();
		var now = DateTime.UtcNow;
		for (int i = 1; i <= 3; i++)
		{
			await router.Post(
				"test.1",
				data: i,
				time: now.AddSeconds(i - 4),
				cancellationToken: TestContext.CancellationToken);
		}
		var client = router.GetClient();
		var historyItems = new TaskCompletionSource<IReadOnlyList<PostItem>>(
			TaskCreationOptions.RunContinuationsAsynchronously);

		await client.Observe(
			"test.1",
			startTime: now.AddSeconds(-2.5),
			endTime: now.AddSeconds(-1.5),
			endCount: endCount,
			handler: context =>
			{
				if (context.HistoryItems != null)
					historyItems.TrySetResult(context.HistoryItems);
				return Task.FromResult<JsonNode?>(null);
			},
			cancellationToken: TestContext.CancellationToken);
		var items = await historyItems.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual(expectedData, string.Join(", ", items.Select(item => (int?)item.Data)));
	}

	/// <summary>
	/// Checks that an observer of a topic without a topic buffer receives an empty history.
	/// </summary>
	[TestMethod]
	public async Task SendEmptyHistoryForTopicWithoutBuffer()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var historyItems = new TaskCompletionSource<IReadOnlyList<PostItem>>(
			TaskCreationOptions.RunContinuationsAsynchronously);

		await client.Observe(
			"test.1",
			startCount: 1,
			handler: context =>
			{
				if (context.HistoryItems != null)
					historyItems.TrySetResult(context.HistoryItems);
				return Task.FromResult<JsonNode?>(null);
			},
			cancellationToken: TestContext.CancellationToken);
		var items = await historyItems.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.IsEmpty(items);
	}

	/// <summary>
	/// Checks that an observer that requires an authorization receives an empty history of a topic
	/// with buffered items.
	/// </summary>
	[TestMethod]
	public async Task SendEmptyHistoryToAuthObserver()
	{
		await using var router = new RmpRouter();
		await router.Post("test.1", data: 1, cancellationToken: TestContext.CancellationToken);
		var client = router.GetClient();
		var historyItems = new TaskCompletionSource<IReadOnlyList<PostItem>>(
			TaskCreationOptions.RunContinuationsAsynchronously);

		await client.Observe(
			"test.1",
			auth: "admin",
			startCount: 1,
			handler: context =>
			{
				if (context.HistoryItems != null)
					historyItems.TrySetResult(context.HistoryItems);
				return Task.FromResult<JsonNode?>(null);
			},
			cancellationToken: TestContext.CancellationToken);
		var items = await historyItems.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.IsEmpty(items);
	}

	/// <summary>
	/// Checks that an observer of a pattern receives one history for each topic buffer that matches
	/// the pattern.
	/// </summary>
	[TestMethod]
	public async Task SendHistoryOfEachMatchingTopicForPattern()
	{
		await using var router = new RmpRouter();
		foreach (string topic in new[] { "test.1", "test.2", "other.1" })
		{
			await router.Post(topic, data: 1, cancellationToken: TestContext.CancellationToken);
		}
		var client = router.GetClient();
		var historyTopics = new ConcurrentQueue<string>();
		var allHistoriesReceived = new TaskCompletionSource(
			TaskCreationOptions.RunContinuationsAsynchronously);
		client.PostHandler = context =>
		{
			if (context.HistoryItems != null)
			{
				historyTopics.Enqueue($"{context.PostItem.Topic}: {context.HistoryItems.Count}");
				if (historyTopics.Count == 2)
					allHistoriesReceived.TrySetResult();
			}
			return Task.FromResult<JsonNode?>(null);
		};

		await client.Observe(
			"test.*",
			startCount: 5,
			cancellationToken: TestContext.CancellationToken);
		await allHistoriesReceived.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreSequenceEqual(["test.1: 1", "test.2: 1"], historyTopics.Order());
	}

	/// <summary>
	/// Checks that a client that may not observe a topic receives no history of it.
	/// </summary>
	/// <remarks>
	/// The router sends the histories of the two observations in the order of the observe requests,
	/// so a history of "secret.1" would arrive before that of "open.1". The test relies on the
	/// client having passed it to its handler by the time that it passes the history of "open.1".
	/// </remarks>
	[TestMethod]
	public async Task SendNoHistoryToObserverWithoutPermission()
	{
		await using var router = new AuthorizingRouter();
		await router.Post("secret.1", data: 1, cancellationToken: TestContext.CancellationToken);
		await router.Post("open.1", data: 2, cancellationToken: TestContext.CancellationToken);
		int port = LoopbackTcp.StartLoopbackServer(router);
		await using var client = await ConnectTcpClient(port);
		var historyTopics = new ConcurrentQueue<string?>();
		var openHistoryReceived = new TaskCompletionSource(
			TaskCreationOptions.RunContinuationsAsynchronously);
		client.PostHandler = context =>
		{
			if (context.HistoryItems != null)
			{
				historyTopics.Enqueue(context.PostItem.Topic);
				if (context.PostItem.Topic == "open.1")
					openHistoryReceived.TrySetResult();
			}
			return Task.FromResult<JsonNode?>(null);
		};

		await client.Observe(
			"secret.1",
			startCount: 1,
			cancellationToken: TestContext.CancellationToken);
		await client.Observe(
			"open.1",
			startCount: 1,
			cancellationToken: TestContext.CancellationToken);
		await openHistoryReceived.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreSequenceEqual(["open.1"], historyTopics);
	}
}
