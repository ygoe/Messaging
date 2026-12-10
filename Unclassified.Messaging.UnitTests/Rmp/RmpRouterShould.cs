using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests how the router routes posts to observers, what it keeps in its topic buffers and sends
/// as history, and how it treats its clients and topic buffers until its disposal.
/// </summary>
/// <remarks>
/// Most tests use the in-process client of the router. The tests that need more than one client,
/// or a client that the router asks its hooks for, connect over TCP on the loopback interface.
/// A confirmed post serves as the anchor of a test: when it returns, the router has dispatched the
/// item and every handler that received it has run.
/// </remarks>
[TestClass]
public sealed partial class RmpRouterShould
{
	public TestContext TestContext { get; set; }

	/// <summary>
	/// Checks that a post that arrives once the router is disposed is accepted, but creates no
	/// topic buffer.
	/// </summary>
	[TestMethod]
	public async Task AcceptPostOnceDisposedWithoutKeepingIt()
	{
		var router = new TopicBufferReadingRouter();
		await router.DisposeAsync();

		await router.Post("test.1", data: 1, cancellationToken: TestContext.CancellationToken);

		Assert.IsFalse(router.HasTopicBuffer("test.1"));
	}

	/// <summary>
	/// Checks that the disposal disposes every topic buffer and creates none for a post that runs
	/// during the disposal.
	/// </summary>
	[TestMethod]
	public async Task DisposeEveryTopicBufferWhilePostAsksForNewOne()
	{
		const int topicCount = 20;
		var router = new DisposalTrackingRouter(isPostingOnDispose: true);
		for (int i = 0; i < topicCount; i++)
		{
			await router.Post($"test.{i}", cancellationToken: TestContext.CancellationToken);
		}

		await router.DisposeAsync();

		Assert.AreEqual(topicCount, router.DisposedCount);
		Assert.HasCount(topicCount, router.CreatedTopics);
	}

	/// <summary>
	/// Checks that a second disposal disposes no topic buffer again.
	/// </summary>
	[TestMethod]
	public async Task DisposeEachTopicBufferOnceWhenDisposedTwice()
	{
		var router = new DisposalTrackingRouter(isPostingOnDispose: false);
		await router.Post("test.1", cancellationToken: TestContext.CancellationToken);
		await router.Post("test.2", cancellationToken: TestContext.CancellationToken);

		await router.DisposeAsync();
		await router.DisposeAsync();

		Assert.AreEqual(2, router.DisposedCount);
	}

	/// <summary>
	/// Checks that the topic buffer that an observer with history of a registered or available
	/// topic causes is created once and kept for later observers and posts.
	/// </summary>
	[TestMethod]
	[DataRow("registered.1", "registered.1")]
	[DataRow("pattern.1", "pattern.1")]
	[DataRow("available.*", "available.1")]
	public async Task KeepTopicBufferCreatedForObserverOfRegisteredTopic(
		string observedTopic,
		string bufferTopic)
	{
		await using var router = new RegisteredTopicRouter();

		await router.GetClient().Observe(
			observedTopic,
			startCount: 1,
			cancellationToken: TestContext.CancellationToken);
		await router.GetClient().Observe(
			observedTopic,
			startCount: 1,
			cancellationToken: TestContext.CancellationToken);
		await router.Post(bufferTopic, cancellationToken: TestContext.CancellationToken);

		Assert.AreSequenceEqual([bufferTopic], router.CreatedTopics);
	}

	/// <summary>
	/// Checks that the disposal disposes the topic buffer that an observer with history of a
	/// registered or available topic causes.
	/// </summary>
	[TestMethod]
	[DataRow("registered.1")]
	[DataRow("pattern.1")]
	[DataRow("available.*")]
	public async Task DisposeTopicBufferCreatedForObserverOfRegisteredTopic(string observedTopic)
	{
		var router = new RegisteredTopicRouter();
		await router.GetClient().Observe(
			observedTopic,
			startCount: 1,
			cancellationToken: TestContext.CancellationToken);

		await router.DisposeAsync();

		Assert.AreEqual(1, router.DisposedCount);
	}

	/// <summary>
	/// Checks that an item that the preprocessing discards does not reach an observer, also when
	/// the post requests a confirmation.
	/// </summary>
	[TestMethod]
	public async Task DispatchNoConfirmedPostDiscardedByPreprocessing()
	{
		await using var router = new DiscardingRouter();
		var client = router.GetClient();
		var receivedItems = new ConcurrentQueue<PostItem>();
		await client.Observe(
			"test.1",
			handler: context =>
			{
				receivedItems.Enqueue(context.PostItem);
				return Task.FromResult<JsonNode?>(null);
			},
			cancellationToken: TestContext.CancellationToken);

		await client.Post(
			"test.1",
			data: 1,
			self: true,
			confirm: true,
			timeout: TimeSpan.FromSeconds(5),
			cancellationToken: TestContext.CancellationToken);

		Assert.IsEmpty(receivedItems);
	}

	/// <summary>
	/// Checks that an item of a post without a confirmation that the preprocessing discards does
	/// not reach an observer.
	/// </summary>
	/// <remarks>
	/// The router sends the items to an observer in the order of the posts, so the discarded item
	/// would arrive before the item of the confirmed post that follows it. The test relies on the
	/// client having passed it to its handler by the time that the confirmation has come back.
	/// </remarks>
	[TestMethod]
	public async Task DispatchNoUnconfirmedPostDiscardedByPreprocessing()
	{
		await using var router = new DiscardingRouter();
		var client = router.GetClient();
		var receivedTopics = new ConcurrentQueue<string?>();
		client.PostHandler = context =>
		{
			receivedTopics.Enqueue(context.PostItem.Topic);
			return Task.FromResult<JsonNode?>(null);
		};
		await client.Observe("test.1", cancellationToken: TestContext.CancellationToken);
		await client.Observe("anchor.1", cancellationToken: TestContext.CancellationToken);

		await client.Post(
			"test.1",
			data: 1,
			self: true,
			cancellationToken: TestContext.CancellationToken);
		await PostConfirmed(client, "anchor.1");

		Assert.AreSequenceEqual(["anchor.1"], receivedTopics);
	}

	/// <summary>
	/// Checks that an item of a post without a confirmation that the preprocessing discards is not
	/// kept in the topic buffer.
	/// </summary>
	[TestMethod]
	public async Task KeepNoUnconfirmedPostDiscardedByPreprocessing()
	{
		await using var router = new DiscardingRouter();
		var client = router.GetClient();

		await client.Post("test.1", data: 1, cancellationToken: TestContext.CancellationToken);

		Assert.IsEmpty(router.GetTopicItems("test.1", null, null, 10, 0));
	}

	/// <summary>
	/// Checks that a confirmed post whose item the preprocessing discards gets an empty result set.
	/// </summary>
	[TestMethod]
	public async Task ConfirmDiscardedPostWithEmptyResults()
	{
		await using var router = new DiscardingRouter();
		var client = router.GetClient();
		await client.Observe(
			"test.1",
			handler: _ => Task.FromResult<JsonNode?>(1),
			cancellationToken: TestContext.CancellationToken);

		var response = await PostConfirmed(client, "test.1");

		Assert.IsEmpty(response.Data!.AsArray());
	}

	/// <summary>
	/// Checks that only a post without a confirmation is kept in the topic buffer.
	/// </summary>
	[TestMethod]
	[DataRow(false, 1)]
	[DataRow(true, 0)]
	public async Task BufferOnlyUnconfirmedPosts(bool isConfirmed, int expectedCount)
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();

		await client.Post(
			"test.1",
			data: 1,
			confirm: isConfirmed,
			timeout: TimeSpan.FromSeconds(5),
			cancellationToken: TestContext.CancellationToken);

		Assert.HasCount(expectedCount, router.GetTopicItems("test.1", null, null, 10, 0));
	}

	/// <summary>
	/// Checks that an observer of the existence of a topic observer is notified when an observer of
	/// the topic appears and disappears.
	/// </summary>
	[TestMethod]
	public async Task NotifyExistenceObserverWhenObserverAppearsAndDisappears()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var existences = Channel.CreateUnbounded<bool?>();
		await client.ObserveExists(
			"test.1",
			handler: context =>
			{
				existences.Writer.TryWrite(context.PostItem.Exists);
				return Task.FromResult<JsonNode?>(null);
			},
			cancellationToken: TestContext.CancellationToken);
		bool? initialExistence = await ReadExistence(existences);

		await client.Observe("test.1", cancellationToken: TestContext.CancellationToken);
		bool? appearedExistence = await ReadExistence(existences);
		await client.Unobserve("test.1", TestContext.CancellationToken);
		bool? disappearedExistence = await ReadExistence(existences);

		Assert.AreSequenceEqual(
			[false, true, false],
			[initialExistence, appearedExistence, disappearedExistence]);
	}

	/// <summary>
	/// Checks that the internal client connects while many internal clients connect at once.
	/// </summary>
	/// <remarks>
	/// Many handshakes at once load the thread pool, so that a handshake message can arrive before
	/// the other thread of that side waits for it. The test takes the thread pool for itself, and its
	/// timeout lies below the handshake timeout of 15 s. A client that does not connect in time
	/// fails the test with a <see cref="TimeoutException"/>.
	/// </remarks>
	[TestMethod, DoNotParallelize]
	public async Task ConnectInternalClientWhenThreadPoolIsBusy()
	{
		var connectLoops = Enumerable.Range(0, 64)
			.Select(_ => Task.Run(
				() => ConnectInternalClients(20),
				TestContext.CancellationToken))
			.ToArray();

		await Task.WhenAll(connectLoops);
	}

	/// <summary>
	/// Checks that the observer loop of a client that disconnects while a post to it waits for its
	/// confirmation ends without logging an error.
	/// </summary>
	/// <remarks>
	/// The observer loop of a client goes round once more after the client has disconnected while a
	/// post to it waited for its confirmation. By then the client's notification CTS is disposed.
	/// The loop ends on the thread pool after the disconnect, so the test waits for the router's
	/// <see cref="RmpRouter.observerLoopEnded"/> callback.
	/// </remarks>
	[TestMethod]
	public async Task EndObserverLoopQuietlyWhenObserverDisconnectsDuringPost()
	{
		var logger = new ErrorCollectingLogger();
		var router = new RmpRouter(logger: logger);
		var observerLoopEnded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		router.observerLoopEnded = _ => observerLoopEnded.TrySetResult();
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
		var post = router.Post(
			"test.1",
			confirm: true,
			cancellationToken: TestContext.CancellationToken);
		await handlerEntered.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		await router.DisposeAsync();
		await post.WaitAsync(WaitLimit, TestContext.CancellationToken);
		await observerLoopEnded.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		Assert.AreEqual("", string.Join(Environment.NewLine, logger.Errors));
	}

	private async Task ConnectInternalClients(int count)
	{
		for (int i = 0; i < count; i++)
		{
			await using var router = new RmpRouter();
			await router.GetClient().ConnectedTask
				.WaitAsync(WaitLimit, TestContext.CancellationToken);
		}
	}

	/// <summary>
	/// Sends a post from the client to itself that requests a confirmation.
	/// </summary>
	private Task<RmpMessage> PostConfirmed(RmpClient client, string topic) =>
		client.Post(
			topic,
			data: 1,
			self: true,
			confirm: true,
			timeout: TimeSpan.FromSeconds(5),
			cancellationToken: TestContext.CancellationToken);

	private async Task<bool?> ReadExistence(Channel<bool?> existences) =>
		await existences.Reader
			.ReadAsync(TestContext.CancellationToken)
			.AsTask()
			.WaitAsync(WaitLimit, TestContext.CancellationToken);

	/// <summary>
	/// Creates a handler that answers with its name.
	/// </summary>
	private static RmpClient.PostHandlerDelegate CreateNamedHandler(string name) =>
		_ => Task.FromResult<JsonNode?>(name);

	/// <summary>
	/// Returns the result data of each observer of a confirmed post, in the order of the names.
	/// </summary>
	private static string FormatResultNames(RmpMessage? response) =>
		string.Join(
			", ",
			response!.Data!.AsArray()
				.Select(result => (string?)result!["data"])
				.Order());

	/// <summary>
	/// A logger that keeps the messages of all errors.
	/// </summary>
	private sealed class ErrorCollectingLogger : ILogger<RmpRouter>
	{
		private readonly ConcurrentQueue<string> errors = new();

		public IEnumerable<string> Errors => errors;

		public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

		public bool IsEnabled(LogLevel logLevel) => true;

		public void Log<TState>(
			LogLevel logLevel,
			EventId eventId,
			TState state,
			Exception? exception,
			Func<TState, Exception?, string> formatter)
		{
			if (logLevel >= LogLevel.Error)
				errors.Enqueue(formatter(state, exception));
		}
	}

	/// <summary>
	/// A router whose preprocessing discards every post item of the topics "test.*".
	/// </summary>
	private sealed class DiscardingRouter : RmpRouter
	{
		protected override Task<bool> PreProcessPostItem(
			PostItem item,
			RmpMessage request,
			ClientContext clientContext) =>
			Task.FromResult(item.Topic?.StartsWith("test.", StringComparison.Ordinal) != true);
	}

	/// <summary>
	/// A router that gives a test access to its topic buffers.
	/// </summary>
	private sealed class TopicBufferReadingRouter : RmpRouter
	{
		public bool HasTopicBuffer(string topic)
		{
			lock (topicBuffers)
			{
				return topicBuffers.ContainsKey(topic);
			}
		}
	}

	/// <summary>
	/// A router that records the topics of the topic buffers it creates and counts their disposals.
	/// Its topic buffers can post to a new topic when they are disposed, like a post that waited
	/// for the router's lock and continues during its disposal.
	/// </summary>
	private sealed class DisposalTrackingRouter(bool isPostingOnDispose) : RmpRouter
	{
		private readonly ConcurrentQueue<string> createdTopics = new();
		private int disposedCount;

		public IEnumerable<string> CreatedTopics => createdTopics;

		public int DisposedCount => disposedCount;

		public void HandleBufferDisposed(string topic)
		{
			Interlocked.Increment(ref disposedCount);
			if (isPostingOnDispose)
				Post($"late.{topic}").GetAwaiter().GetResult();
		}

		protected override ITopicBuffer? CreateTopicBuffer(string topic, bool weak = false)
		{
			if (weak)
				return null;
			createdTopics.Enqueue(topic);
			return new TrackingBuffer(topic, () => HandleBufferDisposed(topic));
		}
	}

	/// <summary>
	/// A router with a registered topic "registered.1", a registered topic pattern for
	/// "pattern.&lt;number&gt;" and the available topic "available.1", that creates a weak topic
	/// buffer for each of them, records their topics and counts their disposals.
	/// </summary>
	private sealed class RegisteredTopicRouter : RmpRouter
	{
		private readonly ConcurrentQueue<string> createdTopics = new();
		private int disposedCount;

		public RegisteredTopicRouter()
		{
			registeredTopics.Add("registered.1");
			registeredTopicPatterns.Add(@"^pattern\.[0-9]+\z");
		}

		public IEnumerable<string> CreatedTopics => createdTopics;

		public int DisposedCount => disposedCount;

		protected override ITopicBuffer? CreateTopicBuffer(string topic, bool weak = false)
		{
			createdTopics.Enqueue(topic);
			return new TrackingBuffer(topic, () => Interlocked.Increment(ref disposedCount));
		}

		protected override IEnumerable<string> GetAvailableTopics() => ["available.1"];
	}

	/// <summary>
	/// A topic buffer that keeps no items and reports its disposal.
	/// </summary>
	private sealed class TrackingBuffer(string topic, Action onDisposed) : ITopicBuffer
	{
		public string Topic => topic;

		public void Add(PostItem postItem, ClientContext? clientContext)
		{
		}

		public IEnumerable<PostItem> GetItems(
			DateTime? startTime,
			DateTime? endTime,
			int startCount,
			int endCount,
			ClientContext? clientContext) =>
			[];

		public void Dispose() => onDisposed();
	}
}
