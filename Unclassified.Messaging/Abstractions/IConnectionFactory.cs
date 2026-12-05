namespace Unclassified.Messaging.Abstractions;

/// <summary>
/// Provides methods to create and open a connection from a client to a server. New connections must
/// be provided through this factory as clients can automatically reconnect to the server.
/// </summary>
public interface IConnectionFactory
{
	/// <summary>
	/// Gets a string representation of the remote address of created connections.
	/// </summary>
	public string Target { get; }

	/// <summary>
	/// Creates and opens a new connection.
	/// </summary>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	/// <returns>A new connection.</returns>
	public Task<IConnection> CreateConnection(CancellationToken cancellationToken);
}
