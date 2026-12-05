using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.Rmp.Internal;

internal class NullConnection : IConnection
{
	public NullConnection(string? address)
	{
		Address = address;
	}

	public string? Address { get; }

	public bool BypassLimits => false;

	public void Close()
	{
	}

	public Task SendHandshake(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken)
	{
		return Task.CompletedTask;
	}

	public Task SendMessage(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken)
	{
		return Task.CompletedTask;
	}

	public Task Flush(CancellationToken cancellationToken)
	{
		return Task.CompletedTask;
	}

	public Task<int> Read(Memory<byte> buffer, CancellationToken cancellationToken)
	{
		return Task.FromResult(0);
	}
}
