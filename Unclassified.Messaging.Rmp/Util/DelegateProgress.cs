namespace Unclassified.Messaging.Rmp.Util;

/// <summary>
/// Provides an <see cref="IProgress{T}"/> that invokes the delegate for each reported progress
/// value.
/// </summary>
/// <typeparam name="T">The type of the progress report value.</typeparam>
/// <param name="action">A delegate to invoke for each reported progress value. No
///	  <see cref="SynchronizationContext"/> is used.</param>
/// <remarks>
/// This class is similar to <see cref="Progress{T}"/> but does not use a
/// <see cref="SynchronizationContext"/> to invoke the handler. This makes it faster and more
/// reliable.
/// </remarks>
public class DelegateProgress<T>(Action<T> action) : IProgress<T>
{
	/// <inheritdoc/>
	public void Report(T value) => action(value);
}
