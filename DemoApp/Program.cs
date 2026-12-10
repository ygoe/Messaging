using System.Text.Json.Nodes;
using DemoApp.Util;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Rmp;

namespace DemoApp;

public class Program
{
	public static async Task Main_ManyConnections(string[] args)
	{
		int connectionCount = 10000;
		int connectTimeMs = 15000;
		string routerUrl = "ws://ubuntu-1:8000/rmp";
		string routerTcpHost = "";
		int routerTcpPort = 0;

		foreach (string arg in args)
		{
			string[] parts = arg.Split('=', 2);
			if (parts.Length == 2)
			{
				switch (parts[0].Trim().ToLowerInvariant())
				{
					case "count": connectionCount = int.Parse(parts[1]); break;
					case "time": connectTimeMs = int.Parse(parts[1]); break;
					case "url": routerUrl = parts[1].Trim(); break;
					case "host": routerTcpHost = parts[1].Trim(); break;
					case "port": routerTcpPort = int.Parse(parts[1]); break;
					default: Console.WriteLine("Invalid argument: " + arg); return;
				}
			}
		}

		Console.WriteLine($"connectionCount: {connectionCount}");
		Console.WriteLine($"connectTimeMs: {connectTimeMs}");
		Console.WriteLine($"routerUrl: {routerUrl}");
		Console.WriteLine($"routerTcpHost: {routerTcpHost}");
		Console.WriteLine($"routerTcpPort: {routerTcpPort}");
		Console.WriteLine();

		var logger = new CompactConsoleLogger(null, minLevel: LogLevel.Information);

		logger.LogInformation("Connecting clients");
		var clients = new List<RmpClient>();
		int connectedCount = 0;
		int postedCount = 0;

		var tasks = new List<Task>();
		for (int b = 0; b < connectionCount; b++)
		{
			int a = b;
			tasks.Add(Task.Run(async () =>
			{
				await Task.Delay(Random.Shared.Next(0, connectTimeMs));

				var localLogger = new CompactConsoleLogger($"{a,6}", minLevel: LogLevel.Warning);
				RmpClient client;
				while (true)
				{
					client = new RmpClient(logger: localLogger);
					lock (clients)
					{
						clients.Add(client);
					}
					if (routerTcpHost != "" && routerTcpPort != 0)
					{
						//client.ConnectTcp(routerTcpHost, routerTcpPort);
						client.ConnectTcp(routerTcpHost, 11000 + a % 100);
					}
					else
					{
						string url = routerUrl.Replace(":8000", ":" + (11000 + a % 100));
						//logger.LogInformation(url);
						client.ConnectWebSocket(url);
					}
					var connectedTask = client.ConnectedTask;
					await Task.WhenAny(connectedTask, Task.Delay(4_000));
					if (connectedTask.IsCompleted)
						break;
					await client.DisposeAsync();
					lock (clients)
					{
						clients.Remove(client);
					}
				}
				int currentConnectedCount = Interlocked.Increment(ref connectedCount);
				logger.LogWarning("{Count} clients connected", currentConnectedCount);

				await client.Observe("a", handler: postContext =>
				{
					int currentPostedCount = Interlocked.Increment(ref postedCount);
					logger.LogWarning("{Count} clients posted", currentPostedCount);
					return Task.FromResult<JsonNode?>(null);
				});
				//await client.Post("a", 1, self: true);
			}));
		}
		await Task.WhenAll(tasks);
		await Task.Delay(5000);

		while (true)
		{
			logger.LogInformation(
				"Press 'P' to post a value, 'R' to reset counters, Esc to disconnect and quit");
			var keyInfo = Console.ReadKey(true);
			if (keyInfo.KeyChar == 'p')
			{
				logger.LogInformation("Sending data from one client");
				await clients[0].Post("a", 1, self: true);
				await Task.Delay(5000);
			}
			else if (keyInfo.KeyChar == 'r')
			{
				connectedCount = 0;
				postedCount = 0;
				logger.LogInformation("Counters reset");
			}
			else if (keyInfo.Key == ConsoleKey.Escape)
			{
				logger.LogInformation("Disconnecting");
				break;
			}
		}

		await Task.WhenAll(clients.Select(async c => await c.DisposeAsync()));
	}

	public static async Task Main_Single(string[] args)
	{
		var appLogger = new CompactConsoleLogger("app");
		var rmpLogger = new CompactConsoleLogger("rmp");
		var client = new RmpClient(logger: rmpLogger);
		client.ConnectWebSocket("ws://yves-nb:8000/rmp");
		await client.ConnectedTask;

		await client.Observe("a");
		await client.Post("a", 1, self: true);

		appLogger.LogInformation("Press any key to disconnect and quit");
		Console.ReadKey(true);

		await client.DisposeAsync();
	}

	public static async Task Main_RmpConversation(string[] args)
	{
		var appLogger = new CompactConsoleLogger("app");
		var serverLogger = new CompactConsoleLogger("server");
		var clientLogger = new CompactConsoleLogger("client");
		var client2Logger = new CompactConsoleLogger("client2");

		appLogger.LogInformation("Hello, Messaging!");

		//new DeepConvertTests().RunAll();

		appLogger.LogInformation("Starting client");
		var client2 = new RmpClient(logger: client2Logger);
		client2.ConnectTcp("127.0.0.1", 9999);
		//await Task.Delay(20000);

		appLogger.LogInformation("Starting server");
		await using (var router = new RmpRouter(logger: (ILogger<RmpRouter>)serverLogger))
		{
			router.StartServer("127.0.0.1", 9999);
			appLogger.LogInformation("Server started");
			await Task.Delay(500);

			appLogger.LogInformation("Starting client");
			var client = new RmpClient(
				authenticate: async (handshakeSerializer, clientContext) =>
				{
					await Task.CompletedTask;
					if (handshakeSerializer.ReceivedData?.AuthenticationMethods?.Contains("password") == true &&
						handshakeSerializer.SentData != null)
					{
						handshakeSerializer.SentData.UserName = "user";
						handshakeSerializer.SentData.Password = "pass";
					}
					else
					{
						throw new NotSupportedException();
					}
				},
				onHandshakeConfirmation: async (handshakeSerializer, clientContext) =>
				{
					await Task.CompletedTask;
					if (handshakeSerializer.FinalConfirmation != "OK")
						throw new Exception("Handshake failed: " + handshakeSerializer.FinalConfirmation);
				},
				logger: clientLogger);
			client.ConnectTcp("127.0.0.1", 9999);
			await client.ConnectedTask;
			appLogger.LogInformation("Connected to server");
			await Task.Delay(1000);

			appLogger.LogInformation("Observing topics");
			var observeTask = client.Observe("B");
			await Task.Delay(30);
			var result = await client.Observe("A*");
			appLogger.LogInformation("Result: {Result}", result);
			result = await observeTask;
			appLogger.LogInformation("Result: {Result}", result);
			await Task.Delay(1000);

			appLogger.LogInformation("Observing topics");
			result = await client2.Observe("A*");
			appLogger.LogInformation("Result: {Result}", result);
			await Task.Delay(1000);

			appLogger.LogInformation("Posting data");
			await client.Post("A1", 123, self: true);
			await Task.Delay(1000);

			await client.DisposeAsync();

			appLogger.LogInformation("Press any key to stop the server");
			Console.ReadKey(true);
		}

		await Task.Delay(10000);
		await client2.DisposeAsync();

		appLogger.LogInformation("Server stopped");
	}

	public static async Task Main/*_RmpEmptyConversation*/(string[] args)
	{
		var appLogger = new CompactConsoleLogger("app");
		var serverLogger = new CompactConsoleLogger("server");
		var clientLogger = new CompactConsoleLogger("client");

		appLogger.LogInformation("Hello, Messaging!");

		appLogger.LogInformation("Starting server");
		await using (var router = new RmpRouter(logger: (ILogger<RmpRouter>)serverLogger))
		{
			router.StartServer("127.0.0.1", 9999);
			appLogger.LogInformation("Server started");
			await Task.Delay(500);

			appLogger.LogInformation("Starting client");
			var client = new RmpClient(
				authenticate: async (handshakeSerializer, clientContext) =>
				{
					await Task.CompletedTask;
					if (handshakeSerializer.ReceivedData?.AuthenticationMethods?.Contains("password") == true &&
						handshakeSerializer.SentData != null)
					{
						handshakeSerializer.SentData.UserName = "user";
						handshakeSerializer.SentData.Password = "pass";
					}
					else
					{
						throw new NotSupportedException();
					}
				},
				onHandshakeConfirmation: async (handshakeSerializer, clientContext) =>
				{
					await Task.CompletedTask;
					if (handshakeSerializer.FinalConfirmation != "OK")
						throw new Exception("Handshake failed: " + handshakeSerializer.FinalConfirmation);
				},
				logger: clientLogger);
			client.ConnectTcp("127.0.0.1", 9999);
			await client.ConnectedTask;
			appLogger.LogInformation("Connected to server");
			await Task.Delay(1000);

			appLogger.LogInformation("Press any key to stop the client and server");
			Console.ReadKey(true);

			await client.DisposeAsync();
		}
		await Task.Delay(1000);
		appLogger.LogInformation("Server stopped");
	}
}
