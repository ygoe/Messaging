using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.JsonRpc;

/// <summary>
/// The structure of a JSON-RPC message.
/// </summary>
public class JsonRpcMessage : IMessage
{
	/// <summary>The JSON-RPC marker.</summary>
	[JsonPropertyName("jsonrpc")]
	public string? JsonRpc { get; set; } = "2.0";

	/// <inheritdoc/>
	[JsonPropertyName("id"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
	public long? Id { get; set; }

	/// <summary>Gets or sets the name of the called method.</summary>
	[JsonPropertyName("method"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
	public string? Method { get; set; }

	/// <summary>Gets or sets the remote method call arguments.</summary>
	[JsonPropertyName("params"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public JsonNode? Params { get; set; }

	/// <summary>Gets or sets the result of a remote method call.</summary>
	[JsonPropertyName("result"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
	public JsonNode? Result { get; set; }

	/// <summary>Gets or sets the error object of an error response.</summary>
	[JsonPropertyName("error"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
	public JsonRpcError? Error { get; set; }

	/// <inheritdoc/>
	[JsonIgnore]
	public bool IsResponse => string.IsNullOrEmpty(Method);

	/// <inheritdoc/>
	[JsonIgnore]
	public bool IsError => Error != null;

	/// <inheritdoc/>
	public void SetError(RemoteError code, string? message)
	{
		Error = new()
		{
			Code = code switch
			{
				RemoteError.InternalError => -32603,
				RemoteError.InvalidData => -32602,
				RemoteError.NotFound => -32601,
				RemoteError.ParseError => -32700,
				_ => (int)code,
			},
			Message = message
		};
	}

	/// <inheritdoc/>
	public Exception GetException()
	{
		if (Error == null)
			throw new InvalidOperationException("The message does not indicate an error condition.");

		var code = Error.Code switch
		{
			-32603 => RemoteError.InternalError,
			-32602 => RemoteError.InvalidData,
			-32601 => RemoteError.NotFound,
			-32700 => RemoteError.ParseError,
			_ => RemoteError.Unknown,
		};
		return new RemoteException(code, Error.Message ?? code.ToString());
	}

	/// <inheritdoc/>
	public override string? ToString()
	{
		if (!string.IsNullOrEmpty(Method))
		{
			string noResponse = Id == null ? " (no response)" : "";
			return $"Request{noResponse}: {Method}({Params?.ToJsonString(new JsonSerializerOptions { WriteIndented = false })})";
		}
		if (Result != null)
		{
			return $"Result: {Result.ToJsonString(new JsonSerializerOptions { WriteIndented = false })}";
		}
		if (Error != null)
		{
			return Error.ToString();
		}
		return base.ToString();
	}
}

/// <summary>
/// The structure of the error object in a JSON-RPC message.
/// </summary>
public class JsonRpcError
{
	/// <summary>Gets or sets the error code.</summary>
	[JsonPropertyName("code")]
	public int? Code { get; set; }

	/// <summary>Gets or sets the error message.</summary>
	[JsonPropertyName("message")]
	public string? Message { get; set; }

	/// <inheritdoc/>
	public override string ToString()
	{
		return $"Error: {Code}, {Message}";
	}
}
