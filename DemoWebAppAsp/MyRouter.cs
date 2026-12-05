using System.Security.Claims;
using System.Security.Principal;
using System.Text.Json.Nodes;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;
using ClientContext = Unclassified.Messaging.Infrastructure.ClientContext;

namespace DemoWebAppAsp;

public class MyRouter : RmpRouter
{
	public MyRouter(MessagingOptions? options = null, ILogger<RmpRouter>? logger = null)
		: base(options, logger)
	{
	}

	public async Task Setup(ILogger? clientLogger = null)
	{
		var client = GetClient(clientLogger);
		await client.Observe("routerFn", exclusive: true, handler: OnRouterFn);
	}

	private Task<JsonNode?> OnRouterFn(PostContext context)
	{
		// Send back echo of the data
		return Task.FromResult(context.PostItem.Data);
	}

	protected override string[]? GetAuthMethods(ClientContext clientContext, IIdentity? identity)
	{
		if (identity?.IsAuthenticated != true)
		{
			return ["password", "token", ""];
		}
		return null;
	}

	protected override async Task<(string, IIdentity?)> OnClientHandshake(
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

	public bool TryAuthenticate(string accessToken, out IIdentity identity)
	{
		identity = null!;
		return false;
	}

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

	protected override bool HasClientAuthorization(ClientContext clientContext, IIdentity? identity, string auth)
	{
		return identity?.Name == auth;
	}
}
