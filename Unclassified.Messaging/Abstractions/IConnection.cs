namespace Unclassified.Messaging.Abstractions;

/// <summary>
/// Represents a connection between a client and a server.
/// </summary>
public interface IConnection
{
	/// <summary>
	/// Gets a string representation of the remote address of the connection. This can be used as a
	/// key to limit the concurrent connections from a single client.
	/// </summary>
	public string? Address { get; }

	/// <summary>
	/// Gets a value indicating whether the connection bypasses connection limits. This should only
	/// be true for internal or virtual connections.
	/// </summary>
	public bool BypassLimits { get; }

	/// <summary>
	/// Closes the connection.
	/// </summary>
	public void Close();

	/// <summary>
	/// Sends a handshake over the connection.
	/// </summary>
	/// <param name="bytes">The bytes to send.</param>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	public Task SendHandshake(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken);

	/// <summary>
	/// Sends a message over the connection.
	/// </summary>
	/// <param name="bytes">The bytes to send.</param>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	public Task SendMessage(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken);

	/// <summary>
	/// Waits until all data has been sent over the connection. This is only relevant to buffering
	/// connections that may delay the actual transmission.
	/// </summary>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	public Task Flush(CancellationToken cancellationToken);

	/// <summary>
	/// Reads available data from the connection.
	/// </summary>
	/// <param name="buffer">The buffer to read into.</param>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	/// <returns>The number of bytes read from the connection. If the connection is closed, 0 is
	///   returned.</returns>
	public Task<int> Read(Memory<byte> buffer, CancellationToken cancellationToken);
}
