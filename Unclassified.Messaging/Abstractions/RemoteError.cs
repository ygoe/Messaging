namespace Unclassified.Messaging.Abstractions;

/// <summary>
/// Defines general remote error codes.
/// </summary>
public enum RemoteError
{
	/// <summary>No error.</summary>
	None,
	/// <summary>Unknown error.</summary>
	Unknown,
	/// <summary>The message could not be parsed.</summary>
	ParseError,
	/// <summary>The received response was not awaited by any pending request.</summary>
	UnawaitedResponse,
	/// <summary>Internal error.</summary>
	InternalError,
	/// <summary>The operation is not supported.</summary>
	NotSupported,
	/// <summary>The entity was not found.</summary>
	NotFound,
	/// <summary>The provided data is invalid.</summary>
	InvalidData,
	/// <summary>Unauthorized.</summary>
	Unauthorized,
	/// <summary>The observer did not confirm within the specified time.</summary>
	Timeout,
	/// <summary>The observer was aborted on request.</summary>
	Aborted,
	/// <summary>The connection was idle for too long.</summary>
	Watchdog
}

// NOTE: When changing these enum values, also update RmpMessage.SetError() and RmpMessage.GetException().
