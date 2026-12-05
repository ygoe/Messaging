using System.Globalization;
using System.Net.Http.Headers;
using System.Reflection;
using System.Security.Claims;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;

namespace DemoWebAppAsp;

public class Program
{
	public static async Task Main(string[] args)
	{
		int serverPort = 8000;

		foreach (string arg in args)
		{
			string[] parts = arg.Split('=', 2);
			if (parts.Length == 2)
			{
				switch (parts[0].Trim().ToLowerInvariant())
				{
					case "port": serverPort = int.Parse(parts[1]); break;
					default: Console.WriteLine("Invalid argument: " + arg); return;
				}
			}
		}

		Console.WriteLine($"serverPort: {serverPort}");
		Console.WriteLine();

		var builder = WebApplication.CreateSlimBuilder(args);

		builder.WebHost.ConfigureKestrel((context, serverOptions) =>
		{
			serverOptions.ListenAnyIP(serverPort);
		});

		builder.Services.AddAuthentication(CookieAuthenticationDefaults.AuthenticationScheme)
			.AddCookie();

		var app = builder.Build();

		var rmpLogger = app.Services.GetService<ILogger<RmpRouter>>();
		var rmpClientLogger = app.Services.GetService<ILogger<RmpClient>>();
		var rmpRouter = new MyRouter(
			options: new MessagingOptions
			{
			},
			logger: rmpLogger);
		await rmpRouter.Setup(rmpClientLogger);

		app.UseWebSockets();

		app.Map("/rmp", async context =>
		{
			if (context.WebSockets.IsWebSocketRequest &&
				context.WebSockets.WebSocketRequestedProtocols.Contains("rmp"))
			{
				var webSocket = await context.WebSockets.AcceptWebSocketAsync("rmp");
				string? address = context.Connection.RemoteIpAddress?.ToString();
				var connection = new WebSocketConnection(webSocket, address);
				await rmpRouter.RunClientConnection(connection, context.User.Identity);
			}
			else
			{
				context.Response.StatusCode = 400;
				await context.Response
					.WriteAsync("This URL requires a WebSocket client with the \"rmp\" protocol.");
			}
		});
		app.Map("/", async context =>
		{
			context.Response.ContentType = "text/html; charset=UTF-8";
			var stream = Assembly.GetExecutingAssembly()
				.GetManifestResourceStream("DemoWebAppAsp.wwwroot.index.html");
			if (stream != null)
				await stream.CopyToAsync(context.Response.Body);
			else
				context.Response.StatusCode = 404;
		});
		app.Map("/rmp-client.js", async context =>
		{
			context.Response.ContentType = "text/javascript; charset=UTF-8";
			var stream = Assembly.GetExecutingAssembly()
				.GetManifestResourceStream("DemoWebAppAsp.wwwroot.rmp-client.js");
			if (stream != null)
				await stream.CopyToAsync(context.Response.Body);
			else
				context.Response.StatusCode = 404;
		});

		app.MapPost("/login/{name}", async (HttpContext context, string name) =>
		{
			var claims = new List<Claim> { new(ClaimTypes.Name, name) };
			var claimsIdentity = new ClaimsIdentity(claims, CookieAuthenticationDefaults.AuthenticationScheme);
			await context.SignInAsync(
				CookieAuthenticationDefaults.AuthenticationScheme,
				new ClaimsPrincipal(claimsIdentity),
				new AuthenticationProperties { IsPersistent = true, ExpiresUtc = DateTime.UtcNow.AddMonths(3) });
		});
		app.MapPost("/logout", async context =>
		{
			await context.SignOutAsync(CookieAuthenticationDefaults.AuthenticationScheme);
		});

		app.MapPost("/topic/{topic}", async (HttpContext context, string topic) =>
		{
			TryBasicAuthentication(context, rmpRouter);

			string? address = context.Connection.RemoteIpAddress?.ToString();
			var data = await ReadBodyAsStringOrJson(context);
			bool single = context.Request.Headers["X-Single"].Count > 0;
			string? user = context.Request.Headers["X-User"].FirstOrDefault();
			bool anonymous = context.Request.Headers["X-Anonymous"].Count > 0;
			bool confirm = context.Request.Headers["X-Confirm"].Count > 0;

			var response = await rmpRouter.Post(
				topic,
				data: data,
				single: single,
				user: user,
				anonymous: anonymous,
				confirm: confirm,
				abortCancellationToken: context.RequestAborted,
				connectionAddress: address,
				identity: context.User.Identity);

			if (confirm)
			{
				context.Response.ContentType = "application/json";
				await using var writer = new Utf8JsonWriter(context.Response.Body);
				if (single)
				{
					if ((response?.Data as JsonArray)?.FirstOrDefault() is JsonObject result)
					{
						string? resultUser = result["user"]?.ToString();
						if (resultUser != null)
							context.Response.Headers.Append("X-User", resultUser);
						result["data"]?.WriteTo(writer);
					}
				}
				else
				{
					response?.Data?.WriteTo(writer);
				}
			}
		});
		app.MapGet("/topic/{topic}", async (HttpContext context, string topic) =>
		{
			TryBasicAuthentication(context, rmpRouter);

			string? address = context.Connection.RemoteIpAddress?.ToString();

			DateTime? startTime = null;
			DateTime? endTime = null;
			var styles = DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal;
			if (DateTime.TryParse(
				context.Request.Query["startTime"].FirstOrDefault(),
				CultureInfo.InvariantCulture,
				styles,
				out var startTime2))
			{
				startTime = startTime2;
			}
			if (DateTime.TryParse(
				context.Request.Query["endTime"].FirstOrDefault(),
				CultureInfo.InvariantCulture,
				styles,
				out var endTime2))
			{
				endTime = endTime2;
			}
			_ = int.TryParse(context.Request.Query["startCount"].FirstOrDefault(), out int startCount);
			_ = int.TryParse(context.Request.Query["endCount"].FirstOrDefault(), out int endCount);

			var items = rmpRouter.GetTopicItems(topic, startTime, endTime, startCount, endCount);

			context.Response.ContentType = "application/json";
			await using var writer = new Utf8JsonWriter(context.Response.Body);
			writer.WriteStartArray();
			foreach (var item in items)
			{
				item.ToJsonNode(true).WriteTo(writer);
			}
			writer.WriteEndArray();
		});

		app.Run();
	}

	private static async Task<JsonNode?> ReadBodyAsStringOrJson(HttpContext context)
	{
		if (context.Request.ContentType == "application/json")
		{
			return await JsonNode.ParseAsync(context.Request.Body);
		}
		else
		{
			string? encodingStr = context.Request.Headers.ContentEncoding.FirstOrDefault();
			var encoding = encodingStr != null ? Encoding.GetEncoding(encodingStr) : Encoding.UTF8;
			using var streamReader = new StreamReader(context.Request.Body, encoding);
			return await streamReader.ReadToEndAsync();
		}
	}

	private static void TryBasicAuthentication(HttpContext context, MyRouter rmpRouter)
	{
		if (context.User.Identity?.IsAuthenticated != true &&
			TryParseAuthorizationHeader(context, out string userName, out string password) &&
			rmpRouter.TryAuthenticate(userName, password, out var identity))
		{
			context.User = new ClaimsPrincipal(identity);
		}
	}

	private static bool TryParseAuthorizationHeader(HttpContext context, out string userName, out string password)
	{
		try
		{
			string? authorization = context.Request.Headers.Authorization;
			if (authorization != null)
			{
				var authHeader = AuthenticationHeaderValue.Parse(authorization);
				if (authHeader.Parameter != null)
				{
					byte[] credentialBytes = Convert.FromBase64String(authHeader.Parameter);
					string[] credentials = Encoding.UTF8.GetString(credentialBytes).Split(':', 2);
					userName = credentials[0];
					password = credentials[1];
					return true;
				}
			}
		}
		catch (FormatException)
		{
			// Ignore invalid header
		}
		userName = "";
		password = "";
		return false;
	}
}
