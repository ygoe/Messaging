using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Infrastructure;

namespace Unclassified.Messaging.Rmp.Internal;

/// <summary>
/// Creates <see cref="RmpClientContext"/> instances.
/// </summary>
public class RmpClientContextFactory : ClientContextFactory
{
	/// <inheritdoc/>
	public override ClientContext Create(IConnection connection, MessagingCore messagingCore)
	{
		return new RmpClientContext(connection, messagingCore);
	}
}
