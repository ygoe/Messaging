using System.Security.Claims;
using System.Security.Principal;
using System.Text.Json.Nodes;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;
using ClientContext = Unclassified.Messaging.Infrastructure.ClientContext;

namespace DemoWebAppAsp;

/// <summary>
/// Demonstrates how to derive from <see cref="RmpRouter"/> to authenticate and authorize clients
/// and to answer requests with an in-process client.
/// </summary>
public class MyRouter : RmpRouter
{
	/// <summary>
	/// Initializes a new instance of the <see cref="MyRouter"/> class.
	/// </summary>
	/// <param name="options">The messaging options.</param>
	/// <param name="logger">The logger for the router.</param>
	public MyRouter(MessagingOptions? options = null, ILogger<RmpRouter>? logger = null)
		: base(options, logger)
	{
	}

	/// <summary>
	/// Connects an in-process client that exclusively observes the topic "routerFn" and echoes the
	/// data of each post to it.
	/// </summary>
	/// <param name="clientLogger">The logger for the in-process client.</param>
	public async Task Setup(ILogger? clientLogger = null)
	{
		var client = GetClient(clientLogger);
		await client.Observe("routerFn", exclusive: true, handler: HandleRouterFnPost);
	}

	private Task<JsonNode?> HandleRouterFnPost(PostContext context)
	{
		// Send back echo of the data
		return Task.FromResult(context.PostItem.Data);
	}

	/// <summary>
	/// Offers the authentication methods to a client that is not authenticated yet, e.g. by the
	/// login cookie, and none to an authenticated client.
	/// </summary>
	/// <param name="clientContext">The client connection.</param>
	/// <param name="identity">The identity assigned to the connection.</param>
	/// <returns>The authentication methods, or null if the client is authenticated.</returns>
	protected override string[]? GetAuthMethods(ClientContext clientContext, IIdentity? identity)
	{
		if (identity?.IsAuthenticated != true)
		{
			return ["password", "token", ""];
		}
		return null;
	}

	/// <summary>
	/// Authenticates a client with the access token or the user name and password from its
	/// handshake, and accepts a client that sends neither as anonymous.
	/// </summary>
	/// <param name="handshakeData">The received handshake data from the client.</param>
	/// <param name="connection">The client connection.</param>
	/// <returns>The handshake confirmation for the client; and the authenticated identity, if
	///   any.</returns>
	protected override async Task<(string, IIdentity?)> ValidateClientHandshake(
		RmpHandshakeData handshakeData, ClientContext connection)
	{
		await Task.CompletedTask;
		IIdentity? identity;
		if (!string.IsNullOrEmpty(handshakeData.AccessToken))
		{
			TryAuthenticate(handshakeData.AccessToken, out identity);
		}
		else if (!string.IsNullOrEmpty(handshakeData.UserName) &&
			!string.IsNullOrEmpty(handshakeData.Password))
		{
			TryAuthenticate(handshakeData.UserName, handshakeData.Password, out identity);
		}
		else
		{
			// Allow anonymous connections
			return ("OK", null);
		}

		if (identity != null)
			return ("OK", identity);
		else
			return ("Authentication failed.", null);
	}

	/// <summary>
	/// Tries to authenticate a user by an access token.
	/// </summary>
	/// <remarks>
	/// The demo knows no access tokens and rejects every one.
	/// </remarks>
	/// <param name="accessToken">The access token.</param>
	/// <param name="identity">The authenticated identity, if successful.</param>
	/// <returns>true if the user was authenticated; otherwise, false.</returns>
	public bool TryAuthenticate(string accessToken, out IIdentity identity)
	{
		identity = null!;
		return false;
	}

	/// <summary>
	/// Tries to authenticate a user by user name and password.
	/// </summary>
	/// <remarks>
	/// The demo accepts any user name with the password "password". It is also used for the basic
	/// authentication of the HTTP endpoints in <see cref="Program"/>.
	/// </remarks>
	/// <param name="userName">The user name.</param>
	/// <param name="password">The password.</param>
	/// <param name="identity">The authenticated identity, if successful.</param>
	/// <returns>true if the user was authenticated; otherwise, false.</returns>
	public bool TryAuthenticate(string userName, string password, out IIdentity identity)
	{
		if (password == "password")
		{
			identity = new ClaimsIdentity(
			[
				new Claim(ClaimTypes.Name, userName)
			]);
			return true;
		}
		identity = null!;
		return false;
	}

	/// <summary>
	/// Grants a client the authorization that equals the name of its identity, so that an observer
	/// can require the posts to its topic to come from a specific user.
	/// </summary>
	/// <param name="clientContext">The client.</param>
	/// <param name="identity">The identity assigned to the connection.</param>
	/// <param name="auth">The required authorization.</param>
	protected override bool HasClientAuthorization(ClientContext clientContext, IIdentity? identity, string auth)
	{
		return identity?.Name == auth;
	}
}
