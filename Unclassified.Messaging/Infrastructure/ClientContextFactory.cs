using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.Infrastructure;

/// <summary>
/// Creates <see cref="ClientContext"/> instances.
/// </summary>
public class ClientContextFactory
{
	/// <summary>
	/// Creates a <see cref="ClientContext"/> instance for a connection.
	/// </summary>
	/// <param name="connection">The connection.</param>
	/// <param name="messagingCore">The messaging instance.</param>
	/// <returns>The new <see cref="ClientContext"/> instance.</returns>
	public virtual ClientContext Create(IConnection connection, MessagingCore messagingCore)
	{
		return new ClientContext(connection, messagingCore);
	}
}
