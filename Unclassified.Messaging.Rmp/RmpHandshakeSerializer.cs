using System.Text;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Infrastructure;

namespace Unclassified.Messaging.Rmp;

/// <summary>
/// Provides methods to serialize and deserialize an RMP protocol handshake.
/// </summary>
public class RmpHandshakeSerializer : IHandshakeSerializer
{
	private readonly bool isRouter;
	private readonly string[]? authMethods;
	private readonly Func<RmpHandshakeSerializer, ClientContext, Task<bool>>? validateReceivedHandshake;
	private RmpHandshakeData? sentData;
	private RmpHandshakeData? receivedData;
	private int step;

	/// <summary>
	/// Initializes a new instance of the <see cref="RmpHandshakeSerializer"/> class.
	/// </summary>
	/// <param name="isRouter">Specifies whether the instance is used by a router or client.</param>
	/// <param name="authMethods">The supported authentication methods.</param>
	/// <param name="validateReceivedHandshake">A delegate that is called to validate a received
	///   handshake.</param>
	public RmpHandshakeSerializer(
		bool isRouter,
		string[]? authMethods,
		Func<RmpHandshakeSerializer, ClientContext, Task<bool>>? validateReceivedHandshake)
	{
		this.isRouter = isRouter;
		this.authMethods = authMethods;
		this.validateReceivedHandshake = validateReceivedHandshake;
	}

	/// <inheritdoc/>
	public bool SendFirst => isRouter;

	/// <inheritdoc/>
	public TimeSpan Timeout => TimeSpan.FromSeconds(15);

	/// <summary>
	/// Gets the handshake data that was sent.
	/// </summary>
	public RmpHandshakeData? SentData => sentData;

	/// <summary>
	/// Gets the handshake data that was received.
	/// </summary>
	public RmpHandshakeData? ReceivedData => receivedData;

	/// <summary>
	/// Gets or sets the final confirmation that was sent or received.
	/// </summary>
	public string? FinalConfirmation { get; set; }

	/// <summary>
	/// Gets the number of completed handshake steps. Initially the value is 0 and it is incremented
	/// with every sent or received handshake.
	/// </summary>
	public int Step => step;

	/// <inheritdoc/>
	public byte[] Serialize()
	{
		step++;
		string line;
		if (isRouter)
		{
			if (step == 1)
			{
				// Initial router handshake to client
				sentData = new RmpHandshakeData
				{
					Versions = [2],
					Serializations = ["json"],
					Implementation = "C#",
					AuthenticationMethods = authMethods
				};
			}
			else
			{
				// Response to client handshake
				FinalConfirmation ??= "OK";
				line = FinalConfirmation.Trim() + "\n";
				IsHandshakeComplete = true;
				return Encoding.UTF8.GetBytes(line);
			}
		}
		else
		{
			// Client response to router
			if (sentData == null)
				throw new InvalidOperationException("Cannot send client handshake before receiving router handshake.");
		}
		line = sentData.ToString();
		return Encoding.UTF8.GetBytes(line);
	}

	/// <inheritdoc/>
	public void Deserialize(ReadOnlySpan<byte> bytes, IConnection connection)
	{
		step++;
		string line = Encoding.UTF8.GetString(bytes);
		if (isRouter)
		{
			// Response received from client
			receivedData = RmpHandshakeData.Parse(line);
			if (receivedData.Versions.Length > 1)
				throw new FormatException("Client responded with multiple protocol versions.");
			if (receivedData.Serializations.Length > 1)
				throw new FormatException("Client responded with multiple protocol serializations.");

			if (receivedData.Versions[0] != 2)
				throw new FormatException("Selected protocol version not offered by router.");
			if (receivedData.Serializations[0] != "json")
				throw new FormatException("Selected protocol serialization not offered by router.");
		}
		else
		{
			if (step == 1)
			{
				// Initial handshake from router
				receivedData = RmpHandshakeData.Parse(line);
				if (!receivedData.Versions.Any(v => v == 2))
					throw new FormatException("Required protocol version not offered by router.");
				if (!receivedData.Serializations.Any(s => s == "json"))
					throw new FormatException("Required protocol serialization not offered by router.");

				// Select best match between options offered by router and supported by this client
				sentData = new RmpHandshakeData
				{
					Versions = [2],
					Serializations = ["json"],
					Implementation = "C#"
				};
			}
			else
			{
				// Response to client handshake
				FinalConfirmation = line.Trim();
				IsHandshakeComplete = true;
			}
		}
	}

	/// <inheritdoc/>
	public async Task<bool> ValidateReceivedHandshake(ClientContext clientContext)
	{
		bool continueConnection = true;
		if (validateReceivedHandshake != null)
			continueConnection = await validateReceivedHandshake.Invoke(this, clientContext).ConfigureAwait(false);
		return continueConnection;
	}

	/// <inheritdoc/>
	public int GetHandshakeLength(IList<byte> bytes)
	{
		int index = bytes.IndexOf((byte)'\n');
		if (index >= 0)
			return index + 1;
		return -1;
	}

	/// <inheritdoc/>
	public bool IsHandshakeComplete { get; private set; }

	/// <inheritdoc/>
	public string? MessageSerializationType =>
		(isRouter ? receivedData : sentData)?.Serializations.FirstOrDefault();

	/// <inheritdoc/>
	public void Log(bool sending, ReadOnlySpan<byte> bytes, ILogger logger)
	{
		if (logger.IsEnabled(LogLevel.Trace))
		{
			logger.LogTrace(
				"{Direction} handshake: {Handshake}",
				sending ? "Sending" : "Received",
				Encoding.UTF8.GetString(bytes).TrimEnd());
		}
	}
}

/// <summary>
/// Contains data from the conection handshake.
/// </summary>
public class RmpHandshakeData
{
	/// <summary>
	/// Parses a handshake line into a <see cref="RmpHandshakeData"/> instance.
	/// </summary>
	/// <param name="line">The full received handshake line.</param>
	/// <returns>The handshake data.</returns>
	public static RmpHandshakeData Parse(string line)
	{
		var data = new RmpHandshakeData();
		foreach (var kvp in ParseParameters(line))
		{
			switch (kvp.Key)
			{
				case "version":
					data.Versions = GetValues<int>(kvp.Value);
					break;
				case "serialization":
					data.Serializations = GetValues<string>(kvp.Value);
					break;
				case "implementation":
					data.Implementation = kvp.Value;
					break;
				case "authenticationMethods":
					data.AuthenticationMethods = GetValues<string>(kvp.Value);
					break;
				case "userName":
					data.UserName = Encoding.UTF8.GetString(Convert.FromBase64String(kvp.Value));
					break;
				case "password":
					data.Password = Encoding.UTF8.GetString(Convert.FromBase64String(kvp.Value));
					break;
				case "accessToken":
					data.AccessToken = Encoding.UTF8.GetString(Convert.FromBase64String(kvp.Value));
					break;
			}
		}
		if (data.Versions.Length < 1)
			throw new FormatException("Missing protocol version.");
		if (data.Serializations.Length < 1)
			throw new FormatException("Missing protocol serialization method.");
		return data;
	}

	/// <summary>
	/// Returns a handshake line from the current instance.
	/// </summary>
	/// <returns>The full handshake line.</returns>
	public override string ToString()
	{
		var sb = new StringBuilder();
		sb.Append("RoutedMessagingProtocol");
		sb.Append(";version=").Append(string.Join(',', Versions));
		sb.Append(";serialization=").Append(string.Join(',', Serializations));
		if (Implementation != null)
			sb.Append(";implementation=").Append(Implementation);
		if (AuthenticationMethods?.Length > 0)
			sb.Append(";authenticationMethods=").Append(string.Join(',', AuthenticationMethods));
		if (UserName != null)
			sb.Append(";userName=").Append(Convert.ToBase64String(Encoding.UTF8.GetBytes(UserName)));
		if (Password != null)
			sb.Append(";password=").Append(Convert.ToBase64String(Encoding.UTF8.GetBytes(Password)));
		if (AccessToken != null)
			sb.Append(";accessToken=").Append(Convert.ToBase64String(Encoding.UTF8.GetBytes(AccessToken)));
		sb.Append('\n');
		return sb.ToString();
	}

	/// <summary>
	/// Gets or sets the protocol versions.
	/// </summary>
	public int[] Versions { get; set; } = [];

	/// <summary>
	/// Gets or sets the protocol serialization methods.
	/// </summary>
	public string[] Serializations { get; set; } = [];

	/// <summary>
	/// Gets or sets the protocol implementation description.
	/// </summary>
	public string? Implementation { get; set; }

	/// <summary>
	/// Gets or sets the authentication methods accepted by the router. If the value is null,
	/// authentication is not supported. If the collection contains an empty string, authentication
	/// is optional. The empty string must only occur when other methods are also set.
	/// </summary>
	public string[]? AuthenticationMethods { get; set; }

	/// <summary>
	/// Gets or sets the user name to authenticate with.
	/// </summary>
	public string? UserName { get; set; }

	/// <summary>
	/// Gets or sets the password to authenticate with.
	/// </summary>
	public string? Password { get; set; }

	/// <summary>
	/// Gets or sets the access token.
	/// </summary>
	public string? AccessToken { get; set; }

	private static IEnumerable<KeyValuePair<string, string>> ParseParameters(string line)
	{
		string[] parts = line.Split(';');
		if (parts[0] != "RoutedMessagingProtocol")
			throw new FormatException("Invalid handshake header received from router.");
		return parts
			.Skip(1)
			.Select(part => part.Split('=', 2, StringSplitOptions.TrimEntries))
			.Select(array => KeyValuePair.Create(array[0], array[1]));
	}

	private static T[] GetValues<T>(string str)
	{
		return string.IsNullOrWhiteSpace(str) ?
			[] :
			str
				.Split(',', StringSplitOptions.TrimEntries)
				.Select(s => (T)Convert.ChangeType(s, typeof(T)))
				.ToArray();
	}
}
