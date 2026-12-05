using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests how the router treats posts that its preprocessing discards or that run during its
/// disposal, and the connection of its internal client.
/// </summary>
[TestClass]
public sealed class RmpRouterShould
{
	private readonly TestContext testContext;

	public RmpRouterShould(TestContext testContext)
	{
		this.testContext = testContext;
	}

	[TestMethod]
	public async Task ReturnNoTopicBufferOnceDisposed()
	{
		var router = new TopicBufferReadingRouter();

		await router.DisposeAsync();

		Assert.IsNull(router.GetTopicBuffer("test.1"));
	}

	[TestMethod]
	public async Task AcceptPostOnceDisposedWithoutKeepingIt()
	{
		var router = new TopicBufferReadingRouter();
		await router.DisposeAsync();

		await router.Post(
			"test.1",
			data: 1,
			abortCancellationToken: testContext.CancellationToken);

		Assert.IsFalse(router.HasTopicBuffer("test.1"));
	}

	[TestMethod]
	public async Task DisposeEveryTopicBufferWhileAPostAsksForANewOne()
	{
		const int topicCount = 20;
		var router = new PostingOnDisposeRouter();
		for (int i = 0; i < topicCount; i++)
		{
			await router.Post(
				$"test.{i}",
				abortCancellationToken: testContext.CancellationToken);
		}

		await router.DisposeAsync();

		Assert.AreEqual(topicCount, router.DisposedCount);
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
			cancellationToken: testContext.CancellationToken);

		await client.Post(
			"test.1",
			data: 1,
			self: true,
			confirm: true,
			timeout: TimeSpan.FromSeconds(5),
			cancellationToken: testContext.CancellationToken);

		Assert.IsEmpty(receivedItems);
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
			cancellationToken: testContext.CancellationToken);

		var response = await client.Post(
			"test.1",
			data: 1,
			self: true,
			confirm: true,
			timeout: TimeSpan.FromSeconds(5),
			cancellationToken: testContext.CancellationToken);

		Assert.IsEmpty(response.Data!.AsArray());
	}

	/// <remarks>
	/// Many handshakes at once load the thread pool, so that a handshake message can arrive before
	/// the other thread of that side waits for it. The test takes the thread pool for itself, and its
	/// timeout lies below the handshake timeout of 15 s.
	/// </remarks>
	[TestMethod, DoNotParallelize]
	public async Task ConnectInternalClientWhenThreadPoolIsBusy()
	{
		var connectLoops = Enumerable.Range(0, 64)
			.Select(_ => Task.Run(
				() => ConnectInternalClients(20),
				testContext.CancellationToken))
			.ToArray();

		await Task.WhenAll(connectLoops);

		Assert.IsTrue(connectLoops.All(loop => loop.IsCompletedSuccessfully));
	}

	/// <remarks>
	/// The observer loop of a client goes round once more after the client has disconnected while a
	/// post to it waited for its confirmation. By then the client's notification CTS is disposed.
	/// </remarks>
	[TestMethod]
	public async Task EndObserverLoopQuietlyWhenObserverDisconnectsDuringPost()
	{
		var logger = new ErrorCollectingLogger();
		var router = new RmpRouter(logger: logger);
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
		var post = router.Post("test.1", confirm: true);
		await handlerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10), testContext.CancellationToken);

		await router.DisposeAsync();
		await post.WaitAsync(TimeSpan.FromSeconds(10), testContext.CancellationToken);
		// The observer loop ends on the thread pool after the disconnect
		await Task.Delay(200, testContext.CancellationToken);

		Assert.AreEqual("", string.Join(Environment.NewLine, logger.Errors));
	}

	private async Task ConnectInternalClients(int count)
	{
		for (int i = 0; i < count; i++)
		{
			await using var router = new RmpRouter();
			await router.GetClient().Connected
				.WaitAsync(TimeSpan.FromSeconds(10), testContext.CancellationToken);
		}
	}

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
	/// A router whose preprocessing discards every post item.
	/// </summary>
	private sealed class DiscardingRouter : RmpRouter
	{
		protected override Task<bool> PreProcessPostItem(
			PostItem item,
			RmpMessage request,
			ClientContext clientContext) =>
			Task.FromResult(false);
	}

	/// <summary>
	/// A router that gives a test access to its topic buffers.
	/// </summary>
	private sealed class TopicBufferReadingRouter : RmpRouter
	{
		public ITopicBuffer? GetTopicBuffer(string topic) =>
			GetOrCreateTopicBuffer(topic, weak: false);

		public bool HasTopicBuffer(string topic)
		{
			lock (topicBuffers)
			{
				return topicBuffers.ContainsKey(topic);
			}
		}
	}

	/// <summary>
	/// A router whose topic buffers post to a new topic when they are disposed, like a post that
	/// waited for the router's lock and continues during its disposal.
	/// </summary>
	private sealed class PostingOnDisposeRouter : RmpRouter
	{
		private int disposedCount;

		public int DisposedCount => disposedCount;

		public void OnBufferDisposed(string topic)
		{
			Interlocked.Increment(ref disposedCount);
			Post($"late.{topic}").GetAwaiter().GetResult();
		}

		protected override ITopicBuffer? CreateTopicBuffer(string topic, bool weak = false) =>
			weak ? null : new PostingOnDisposeBuffer(this, topic);
	}

	private sealed class PostingOnDisposeBuffer(PostingOnDisposeRouter router, string topic)
		: ITopicBuffer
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

		public void Dispose() => router.OnBufferDisposed(topic);
	}
}
