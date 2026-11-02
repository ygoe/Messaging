using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.Rmp.Internal;

/// <summary>
/// Creates loop connections for a client to a server.
/// </summary>
public class LoopbackConnectionFactory : IConnectionFactory
{
	/// <summary>
	/// Gets the single loop connection instance of this factory.
	/// </summary>
	public LoopbackConnection Connection { get; } = new();

	/// <summary>
	/// Creates a loop client connection.
	/// </summary>
	public LoopbackConnectionFactory()
	{
	}

	/// <inheritdoc/>
	public string Target => "loop";

	/// <inheritdoc/>
	public Task<IConnection> CreateConnection(CancellationToken cancellationToken)
	{
		return Task.FromResult<IConnection>(Connection);
	}
}
