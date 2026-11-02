using System.Net;
using Unclassified.Messaging.Rmp;

namespace DemoTcpServer;

public class Program
{
	public static async Task Main(string[] args)
	{
		int serverPort = 11000;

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

		var rmpRouter = new RmpRouter();
		rmpRouter.StartServer(IPAddress.IPv6Any.ToString(), [.. Enumerable.Range(serverPort, 100)]);
		//rmpRouter.StartServer(IPAddress.IPv6Any.ToString(), serverPort);

		Console.WriteLine("Server started. Press any key to stop...");
		Console.ReadKey(true);

		await rmpRouter.DisposeAsync();
	}
}
