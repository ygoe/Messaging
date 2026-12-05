namespace Unclassified.Messaging.UnitTests.TestSupport;

/// <summary>
/// A progress handler that keeps the first reported value.
/// </summary>
internal sealed class FirstReportProgress<T> : IProgress<T>
{
	private readonly TaskCompletionSource<T> reported =
		new(TaskCreationOptions.RunContinuationsAsynchronously);

	/// <summary>
	/// Gets a task that completes with the first reported value.
	/// </summary>
	public Task<T> Reported => reported.Task;

	public void Report(T value) => reported.TrySetResult(value);
}
