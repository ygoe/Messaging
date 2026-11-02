namespace Unclassified.Messaging.Abstractions;

/// <summary>
/// Provides methods to listen to and accept incoming connections from clients to the server.
/// </summary>
public interface IConnectionListener
{
	/// <summary>
	/// Gets a string representation of the address used for listening for incoming connections.
	/// </summary>
	string LocalAddress { get; }

	/// <summary>
	/// Starts listening for incoming connections.
	/// </summary>
	void Start();

	/// <summary>
	/// Waits for and returns an incoming connection.
	/// </summary>
	/// <param name="cancellationToken">A cancellation token used to propagate notification that
	///   this operation should be canceled.</param>
	/// <returns>The incoming connection.</returns>
	Task<IConnection> AcceptConnection(CancellationToken cancellationToken);

	/// <summary>
	/// Stops listening for incoming connections, effectively stopping the server. Already opened
	/// connections remain open and must be actively closed separately.
	/// </summary>
	void Stop();
}
