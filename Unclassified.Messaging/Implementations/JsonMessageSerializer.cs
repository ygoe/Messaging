using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.Implementations;

/// <summary>
/// Serializes and deserializes messages as JSON objects. The properties of the
/// <typeparamref name="TMessage"/> class should be annotated with
/// <see cref="JsonPropertyNameAttribute"/>, <see cref="JsonIgnoreAttribute"/> and related
/// attributes.
/// </summary>
/// <typeparam name="TMessage">The message type.</typeparam>
public class JsonMessageSerializer<TMessage> : IMessageSerializer
	where TMessage : IMessage, new()
{
	private readonly JsonTypeInfo<TMessage> jsonTypeInfo;
	private readonly JsonMessageFraming messageFraming;

	/// <summary>
	/// Initializes a new instance of the <see cref="JsonMessageSerializer{TMessage}"/> class.
	/// </summary>
	/// <param name="jsonTypeInfo">The JSON serialization type metadata.</param>
	/// <param name="messageFraming">The JSON message framing type.</param>
	public JsonMessageSerializer(JsonTypeInfo<TMessage> jsonTypeInfo, JsonMessageFraming messageFraming)
	{
		this.jsonTypeInfo = jsonTypeInfo;
		this.messageFraming = messageFraming;
	}

	/// <inheritdoc/>
	public IMessage CreateMessage()
	{
		return new TMessage();
	}

	/// <inheritdoc/>
	public byte[] Serialize(IMessage message)
	{
		byte[] messageBytes = JsonSerializer.SerializeToUtf8Bytes(message, jsonTypeInfo);
		switch (messageFraming)
		{
			case JsonMessageFraming.Plain:
				return messageBytes;
			case JsonMessageFraming.LengthPrefix:
				uint length = (uint)messageBytes.Length;
				byte[] frameBytes = new byte[length + 4];
				frameBytes[0] = (byte)(length >> 24);
				frameBytes[1] = (byte)((length >> 16) & 0xff);
				frameBytes[2] = (byte)((length >> 8) & 0xff);
				frameBytes[3] = (byte)(length & 0xff);
				messageBytes.CopyTo(frameBytes.AsMemory(4));
				return frameBytes;
			default:
				throw new InvalidOperationException("Unsupported protocol value: " + messageFraming);
		}
	}

	/// <inheritdoc/>
	public IMessage Deserialize(ReadOnlySpan<byte> bytes, ILogger? logger)
	{
		switch (messageFraming)
		{
			case JsonMessageFraming.Plain:
				return JsonSerializer.Deserialize(bytes, jsonTypeInfo)!;
			case JsonMessageFraming.LengthPrefix:
				return JsonSerializer.Deserialize(bytes[4..], jsonTypeInfo)!;
			default:
				throw new InvalidOperationException("Unsupported protocol value: " + messageFraming);
		}
	}

	/// <inheritdoc/>
	public int GetMessageLength(IList<byte> bytes, ILogger? logger)
	{
		switch (messageFraming)
		{
			case JsonMessageFraming.Plain:
				return GetJsonLength(bytes, logger);
			case JsonMessageFraming.LengthPrefix:
				if (bytes.Count >= 4)
				{
					return 4 + (bytes[0] << 24 | bytes[1] << 16 | bytes[2] << 8 | bytes[3]);
				}
				else
				{
					return -1;
				}
			default:
				throw new InvalidOperationException("Unsupported protocol value: " + messageFraming);
		}
	}

	/// <summary>
	/// Finds the length of a complete JSON object or array in bytes.
	/// </summary>
	/// <param name="bytes">The received data.</param>
	/// <param name="logger">A logger instance for debugging purposes.</param>
	/// <returns>The length of the first complete JSON object, in bytes; otherwise, -1.</returns>
	private static int GetJsonLength(IList<byte> bytes, ILogger? logger)
	{
		var stack = new Stack<char>();
		const bool log = false;
		ILogger? myLogger = log ? logger : null;
		myLogger?.LogTrace("- Finding length of: " + Encoding.UTF8.GetString(bytes.ToArray()) + " length: " + bytes.Count);
		for (int i = 0; i < bytes.Count; i++)
		{
			stack.TryPeek(out char top);
			char c = (char)bytes[i];
			myLogger?.LogTrace($"{i} {c}");
			switch (c)
			{
				case '{':
					if (top != '"' && top != '\'' && top != '\\')
					{
						stack.Push('{');   // begin object
						myLogger?.LogTrace($"- Begin object: {new string(stack.Reverse().ToArray())}");
					}
					break;
				case '}':
					if (top == '{')
					{
						stack.Pop();   // end object
						myLogger?.LogTrace($"- End object: {new string(stack.Reverse().ToArray())}");
						if (stack.Count == 0)
							return i + 1;   // complete object
					}
					break;
				case '[':
					if (top != '"' && top != '\'' && top != '\\')
					{
						stack.Push('[');   // begin array
						myLogger?.LogTrace($"- Begin array: {new string(stack.Reverse().ToArray())}");
					}
					break;
				case ']':
					if (top == '[')
					{
						stack.Pop();   // end array
						myLogger?.LogTrace($"- End array: {new string(stack.Reverse().ToArray())}");
						if (stack.Count == 0)
							return i + 1;   // complete array
					}
					break;
				case '"':
					if (top == '"')
					{
						stack.Pop();   // end string
						myLogger?.LogTrace($"- End string: {new string(stack.Reverse().ToArray())}");
						if (stack.Count == 0)
							return i + 1;   // complete string
					}
					else if (top == '\\')
					{
						stack.Pop();   // end escape sequence
						myLogger?.LogTrace($"- End escape sequence: {new string(stack.Reverse().ToArray())}");
					}
					else if (top != '\'')
					{
						stack.Push('"');   // begin string
						myLogger?.LogTrace($"- Begin string: {new string(stack.Reverse().ToArray())}");
					}
					break;
				case '\'':
					if (top == '\'')
					{
						stack.Pop();   // end string
						myLogger?.LogTrace($"- End string: {new string(stack.Reverse().ToArray())}");
						if (stack.Count == 0)
							return i + 1;   // complete string
					}
					else if (top == '\\')
					{
						stack.Pop();   // end escape sequence
						myLogger?.LogTrace($"- End escape sequence: {new string(stack.Reverse().ToArray())}");
					}
					else if (top != '"')
					{
						stack.Push('\'');   // begin string
						myLogger?.LogTrace($"- Begin string: {new string(stack.Reverse().ToArray())}");
					}
					break;
				case '\\':
					if (top == '"' || top == '\'')
					{
						stack.Push('\\');   // begin escape sequence
						myLogger?.LogTrace($"- Begin escape sequence: {new string(stack.Reverse().ToArray())}");
					}
					else if (top == '\\')
					{
						stack.Pop();   // end escape sequence
						myLogger?.LogTrace($"- End escape sequence: {new string(stack.Reverse().ToArray())}");
					}
					break;
				default:
					if (top == '\\')
					{
						stack.Pop();   // end escape sequence
						myLogger?.LogTrace($"- End escape sequence: {new string(stack.Reverse().ToArray())}");
					}
					break;
			}
		}
		// No complete object or array found
		myLogger?.LogTrace($"- Remaining: {new string(stack.Reverse().ToArray())}");
		return -1;
	}

	/// <inheritdoc/>
	public void Log(bool sending, IMessage message, ReadOnlySpan<byte> bytes, ILogger logger)
	{
		if (logger?.IsEnabled(LogLevel.Trace) == true)
		{
			string messageStr = messageFraming switch
			{
				JsonMessageFraming.LengthPrefix => Encoding.UTF8.GetString(bytes[4..]),
				_ => Encoding.UTF8.GetString(bytes),
			};
			logger.LogTrace($"{(sending ? "Sending" : "Received")} {(message.IsError ? "error" : message.IsResponse ? "response" : "request")}: {messageStr}");
		}
	}
}

/// <summary>
/// Defines message framing methods.
/// </summary>
public enum JsonMessageFraming
{
	/// <summary>
	/// Send plain JSON objects and separate messages by content inspection.
	/// </summary>
	Plain,

	/// <summary>
	/// Send a 32-bit integer message length prefix, in big-endian (network) byte order.
	/// </summary>
	LengthPrefix
}
