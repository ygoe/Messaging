using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using System.Threading.Channels;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests how the client passes received items to its handlers and answers for them, and how it
/// restores its observations when its connection to the router ends.
/// </summary>
/// <remarks>
/// The in-process client of a router cannot reconnect, so the tests of a restore connect over TCP
/// on the loopback interface, and their router drops the connection.
/// </remarks>
[TestClass]
public sealed partial class RmpClientShould
{
	public TestContext TestContext { get; set; }

	/// <summary>
	/// Checks that the handler of an observation receives the buffered items that it requested.
	/// </summary>
	[TestMethod]
	public async Task PassRequestedHistoryToHandler()
	{
		await using var router = new RmpRouter();
		var now = DateTime.UtcNow;
		await router.Post(
			"test.1",
			data: 1,
			time: now.AddSeconds(-2),
			cancellationToken: TestContext.CancellationToken);
		await router.Post(
			"test.1",
			data: 2,
			time: now.AddSeconds(-1),
			cancellationToken: TestContext.CancellationToken);
		var client = router.GetClient();
		await client.ConnectedTask.WaitAsync(WaitLimit, TestContext.CancellationToken);
		var historyItems = new TaskCompletionSource<IReadOnlyList<PostItem>>(
			TaskCreationOptions.RunContinuationsAsynchronously);

		await client.Observe(
			"test.1",
			startCount: 2,
			handler: context =>
			{
				if (context.HistoryItems != null)
					historyItems.TrySetResult(context.HistoryItems);
				return Task.FromResult<JsonNode?>(null);
			},
			cancellationToken: TestContext.CancellationToken);
		var items = await historyItems.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreSequenceEqual([1, 2], items.Select(item => item.Data!.GetValue<int>()));
	}

	/// <summary>
	/// Checks that a post to a topic that the client observes without a handler of its own, through
	/// a pattern, is passed to <see cref="RmpClient.PostHandler"/>.
	/// </summary>
	[TestMethod]
	public async Task PassPostWithoutTopicHandlerToPostHandler()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var receivedTopics = new ConcurrentQueue<string?>();
		client.PostHandler = context =>
		{
			receivedTopics.Enqueue(context.PostItem.Topic);
			return Task.FromResult<JsonNode?>(null);
		};
		await client.Observe("test.*", cancellationToken: TestContext.CancellationToken);

		await PostConfirmed(client, "test.1");

		Assert.AreSequenceEqual(["test.1"], receivedTopics);
	}

	/// <summary>
	/// Checks that the existence of an observer is passed to the handler of the existence
	/// observation.
	/// </summary>
	[TestMethod]
	public async Task PassExistenceItemToExistHandler()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var existItem = new TaskCompletionSource<PostItem>(
			TaskCreationOptions.RunContinuationsAsynchronously);

		await client.ObserveExists(
			"test.1",
			handler: context =>
			{
				existItem.TrySetResult(context.PostItem);
				return Task.FromResult<JsonNode?>(null);
			},
			cancellationToken: TestContext.CancellationToken);
		var item = await existItem.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.IsFalse(item.Exists);
	}

	/// <summary>
	/// Checks that an exception from a handler reaches the poster as an error result with the code
	/// and message of the exception.
	/// </summary>
	[TestMethod]
	[DataRow(true, "notFound", "Nothing here.")]
	[DataRow(false, "internalError", "Broken.")]
	public async Task ReturnHandlerExceptionAsErrorResult(
		bool isRemoteException,
		string expectedError,
		string expectedMessage)
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		await client.Observe(
			"test.1",
			handler: _ => throw (isRemoteException ?
				new RemoteException(RemoteError.NotFound, "Nothing here.") :
				new InvalidOperationException("Broken.")),
			cancellationToken: TestContext.CancellationToken);

		var response = await PostConfirmed(client, "test.1");

		var result = response.Data!.AsArray().Single()!;
		Assert.AreEqual(expectedError, (string?)result["error"]);
		Assert.AreEqual(expectedMessage, (string?)result["errorMessage"]);
	}

	/// <summary>
	/// Checks that an abort of a confirmed post cancels the token of the handler, which then
	/// answers that it was aborted.
	/// </summary>
	[TestMethod]
	public async Task CancelHandlerWhenPostIsAborted()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var handlerEntered = new TaskCompletionSource(
			TaskCreationOptions.RunContinuationsAsynchronously);
		await client.Observe(
			"test.1",
			handler: async context =>
			{
				handlerEntered.TrySetResult();
				await Task.Delay(WaitLimit, context.CancellationToken);
				return "not aborted";
			},
			cancellationToken: TestContext.CancellationToken);
		using var abortCts = new CancellationTokenSource();
		var post = client.Post(
			"test.1",
			self: true,
			confirm: true,
			timeout: TimeSpan.FromSeconds(30),
			abortCancellationToken: abortCts.Token,
			cancellationToken: TestContext.CancellationToken);
		await handlerEntered.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		abortCts.Cancel();
		var response = await post.WaitAsync(WaitLimit * 2, TestContext.CancellationToken);

		Assert.AreEqual("aborted", (string?)response.Data!.AsArray().Single()!["error"]);
	}

	/// <summary>
	/// Checks that the progress that a handler reports reaches the progress handler of the poster.
	/// </summary>
	[TestMethod]
	public async Task ForwardHandlerProgressToPoster()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var progress = new FirstReportProgress<RmpMessage>();
		await client.Observe(
			"test.1",
			handler: async context =>
			{
				context.Progress.Report(50);
				// The poster takes progress only until the response, so it must not overtake it
				await progress.Reported.WaitAsync(WaitLimit, TestContext.CancellationToken);
				return null;
			},
			cancellationToken: TestContext.CancellationToken);

		await client.Post(
			"test.1",
			self: true,
			confirm: true,
			timeout: TimeSpan.FromSeconds(30),
			progress: progress,
			cancellationToken: TestContext.CancellationToken);

		var message = await progress.Reported.WaitAsync(WaitLimit, TestContext.CancellationToken);
		Assert.AreEqual(50, message.Data!.GetValue<int>());
	}

	/// <summary>
	/// Checks that the handler that was registered for a topic before an observe request that the
	/// router rejects receives the posts to that topic again.
	/// </summary>
	[TestMethod]
	public async Task KeepPreviousHandlerWhenObserveFails()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var receivedBy = new ConcurrentQueue<string>();
		await client.Observe(
			"test.1",
			handler: CreateRecordingHandler(receivedBy, "previous"),
			cancellationToken: TestContext.CancellationToken);
		// The router rejects an exclusive observer while another observer of the topic exists
		await Assert.ThrowsExactlyAsync<RemoteException>(
			() => client.Observe(
				"test.1",
				exclusive: true,
				handler: CreateRecordingHandler(receivedBy, "failed"),
				cancellationToken: TestContext.CancellationToken));

		await PostConfirmed(client, "test.1");

		Assert.AreSequenceEqual(["previous"], receivedBy);
	}

	/// <summary>
	/// Checks that a topic is no longer passed to its handler after it was unobserved, but to
	/// <see cref="RmpClient.PostHandler"/> when the topic is observed again without a handler.
	/// </summary>
	[TestMethod]
	public async Task RemoveHandlerWhenUnobserving()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var receivedBy = new ConcurrentQueue<string>();
		client.PostHandler = CreateRecordingHandler(receivedBy, "general");
		await client.Observe(
			"test.1",
			handler: CreateRecordingHandler(receivedBy, "topic"),
			cancellationToken: TestContext.CancellationToken);

		await client.Unobserve("test.1", TestContext.CancellationToken);
		await client.Observe("test.1", cancellationToken: TestContext.CancellationToken);
		await PostConfirmed(client, "test.1");

		Assert.AreSequenceEqual(["general"], receivedBy);
	}

	/// <summary>
	/// Checks that the existence of an observer is no longer passed to the existence handler of a
	/// topic after its existence was unobserved, but to <see cref="RmpClient.PostHandler"/> when the
	/// existence of the topic is observed again without a handler.
	/// </summary>
	[TestMethod]
	public async Task RemoveExistHandlerWhenUnobservingExistence()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var receivedBy = Channel.CreateUnbounded<string>();
		client.PostHandler = CreateSignallingHandler(receivedBy, "general");
		await client.ObserveExists(
			"test.1",
			handler: CreateSignallingHandler(receivedBy, "topic"),
			cancellationToken: TestContext.CancellationToken);
		string firstReceiver = await receivedBy.Reader
			.ReadAsync(TestContext.CancellationToken)
			.AsTask()
			.WaitAsync(WaitLimit, TestContext.CancellationToken);

		await client.UnobserveExists("test.1", TestContext.CancellationToken);
		await client.ObserveExists("test.1", cancellationToken: TestContext.CancellationToken);
		string secondReceiver = await receivedBy.Reader
			.ReadAsync(TestContext.CancellationToken)
			.AsTask()
			.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreSequenceEqual(["topic", "general"], [firstReceiver, secondReceiver]);
	}

	/// <summary>
	/// Checks that the timeout of a confirmed post is sent rounded up to whole seconds.
	/// </summary>
	[TestMethod]
	[DataRow(500, 1)]
	[DataRow(1900, 2)]
	[DataRow(2000, 2)]
	public async Task SendTimeoutRoundedUpToWholeSeconds(
		long timeoutMilliseconds,
		int expectedSeconds)
	{
		await using var router = new TimeoutRecordingRouter();
		var client = router.GetClient();

		await client.Post(
			"test.1",
			confirm: true,
			timeout: TimeSpan.FromMilliseconds(timeoutMilliseconds),
			cancellationToken: TestContext.CancellationToken);

		Assert.AreEqual(expectedSeconds, router.ReceivedTimeout);
	}

	/// <summary>
	/// Sends a post to the client itself that requests a confirmation, so that the handlers have
	/// run when it returns.
	/// </summary>
	private Task<RmpMessage> PostConfirmed(RmpClient client, string topic) =>
		client.Post(
			topic,
			data: 1,
			self: true,
			confirm: true,
			timeout: TimeSpan.FromSeconds(5),
			cancellationToken: TestContext.CancellationToken);

	/// <summary>
	/// Creates a handler that records its name for each post item it receives.
	/// </summary>
	private static RmpClient.PostHandlerDelegate CreateRecordingHandler(
		ConcurrentQueue<string> receivedBy,
		string name) =>
		context =>
		{
			if (context.HistoryItems == null)
				receivedBy.Enqueue(name);
			return Task.FromResult<JsonNode?>(null);
		};

	/// <summary>
	/// Creates a handler that writes its name to a channel for each post item it receives.
	/// </summary>
	private static RmpClient.PostHandlerDelegate CreateSignallingHandler(
		Channel<string> receivedBy,
		string name) =>
		context =>
		{
			receivedBy.Writer.TryWrite(name);
			return Task.FromResult<JsonNode?>(null);
		};

	/// <summary>
	/// A router that records the timeout of the last post request it received.
	/// </summary>
	private sealed class TimeoutRecordingRouter : RmpRouter
	{
		/// <summary>
		/// Gets the timeout of the last post request, in seconds.
		/// </summary>
		public int? ReceivedTimeout { get; private set; }

		protected override Task<RmpMessage?> HandlePost(RmpMessage request, ClientContext clientContext)
		{
			ReceivedTimeout = request.Timeout;
			return base.HandlePost(request, clientContext);
		}
	}
}
