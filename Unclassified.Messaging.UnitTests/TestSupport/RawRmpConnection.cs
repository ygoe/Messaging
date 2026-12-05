using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Unclassified.Messaging.UnitTests.TestSupport;

/// <summary>
/// A TCP connection to a router that exchanges RMP messages as JSON objects, without the checks
/// and the behaviour of <see cref="Rmp.RmpClient"/>.
/// </summary>
internal sealed class RawRmpConnection : IDisposable
{
	private readonly TcpClient tcpClient;
	private readonly NetworkStream stream;
	private readonly List<byte> receivedData = [];

	private RawRmpConnection(TcpClient tcpClient)
	{
		this.tcpClient = tcpClient;
		stream = tcpClient.GetStream();
	}

	/// <summary>
	/// Connects to the router on the port of the loopback interface and runs the handshake.
	/// </summary>
	public static async Task<RawRmpConnection> Connect(
		int port,
		CancellationToken cancellationToken)
	{
		const string clientHandshake = "RoutedMessagingProtocol;version=2;serialization=json\n";
		var tcpClient = new TcpClient();
		await tcpClient.ConnectAsync(IPAddress.Loopback, port, cancellationToken);
		var connection = new RawRmpConnection(tcpClient);
		await connection.ReceiveLine(cancellationToken);
		await connection.Send(clientHandshake, cancellationToken);
		string confirmation = await connection.ReceiveLine(cancellationToken);
		if (confirmation != "OK")
		{
			throw new InvalidOperationException(
				$"The router refused the handshake with \"{confirmation}\".");
		}
		return connection;
	}

	public Task Send(JsonObject message, CancellationToken cancellationToken) =>
		Send(message.ToJsonString(), cancellationToken);

	/// <summary>
	/// Receives the next message.
	/// </summary>
	/// <returns>The message, or null if the router has closed the connection.</returns>
	public async Task<JsonObject?> Receive(CancellationToken cancellationToken)
	{
		while (true)
		{
			int length = GetJsonLength();
			if (length > 0)
			{
				byte[] bytes = receivedData.Take(length).ToArray();
				receivedData.RemoveRange(0, length);
				return JsonNode.Parse(bytes)!.AsObject();
			}
			if (!await ReceiveMore(cancellationToken))
				return null;
		}
	}

	public void Dispose()
	{
		tcpClient.Dispose();
	}

	private async Task Send(string text, CancellationToken cancellationToken)
	{
		await stream.WriteAsync(Encoding.UTF8.GetBytes(text), cancellationToken);
	}

	private async Task<string> ReceiveLine(CancellationToken cancellationToken)
	{
		while (true)
		{
			int index = receivedData.IndexOf((byte)'\n');
			if (index >= 0)
			{
				string line = Encoding.UTF8.GetString(receivedData.Take(index).ToArray());
				receivedData.RemoveRange(0, index + 1);
				return line;
			}
			if (!await ReceiveMore(cancellationToken))
				throw new InvalidOperationException("The router closed the connection early.");
		}
	}

	/// <summary>
	/// Finds the length of the first complete JSON value in the received data.
	/// </summary>
	/// <returns>The length in bytes, or 0 if the data holds no complete value yet.</returns>
	private int GetJsonLength()
	{
		var reader = new Utf8JsonReader(receivedData.ToArray(), isFinalBlock: false, default);
		if (reader.Read() && reader.TrySkip())
			return (int)reader.BytesConsumed;
		return 0;
	}

	private async Task<bool> ReceiveMore(CancellationToken cancellationToken)
	{
		byte[] buffer = new byte[256];
		int length;
		try
		{
			length = await stream.ReadAsync(buffer, cancellationToken);
		}
		catch (IOException)
		{
			// The router has reset the connection
			return false;
		}
		receivedData.AddRange(buffer.Take(length));
		return length > 0;
	}
}
