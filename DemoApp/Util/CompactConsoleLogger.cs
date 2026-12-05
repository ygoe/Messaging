// Copyright (c) 2023, Yves Goergen, https://ygoe.de
//
// Copying and distribution of this file, with or without modification, are permitted provided the
// copyright notice and this notice are preserved. This file is offered as-is, without any warranty.

using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Configuration;
using Microsoft.Extensions.Options;

namespace DemoApp.Util;

/// <summary>
/// A simple <see cref="ILogger"/> implementation that logs to the console in a compact format, with
/// different colors per level and an asynchronous queue for improved performance.
/// </summary>
internal class CompactConsoleLogger : ILogger
{
	#region Static members

	private static readonly AsyncQueueSlim<LogEntry> queue = new();

	private static DateOnly? lastDate;
	private static bool? unixColor;

	static CompactConsoleLogger()
	{
		// The returned task never fails, so it needs no observer
		_ = Task.Run(() => queue.RunDequeueForever(PrintLogEntry));
	}

	#endregion Static members

	#region Private data

	private readonly string? name;
	private readonly Func<CompactConsoleLoggerConfiguration>? getCurrentConfig;
	private readonly LogLevel minLevel;

	#endregion Private data

	#region Constructors

	/// <summary>
	/// Initializes a new instance of the <see cref="CompactConsoleLogger"/> class.
	/// </summary>
	/// <param name="name">The logger name.</param>
	/// <param name="getCurrentConfig">A function that returns the current logger configuration.</param>
	/// <param name="minLevel">The minimum log level to print to the console. Log entries with a
	///   level below that will not be printed.</param>
	public CompactConsoleLogger(
		string? name,
		Func<CompactConsoleLoggerConfiguration>? getCurrentConfig = null,
		LogLevel minLevel = LogLevel.Trace)
	{
		this.name = name;
		this.getCurrentConfig = getCurrentConfig;
		this.minLevel = minLevel;
	}

	#endregion Constructors

	#region ILogger implementation

	public IDisposable? BeginScope<TState>(TState state)
		where TState : notnull
	{
		return default;
	}

	public bool IsEnabled(LogLevel logLevel)
	{
		return logLevel >= minLevel;
	}

	public void Log<TState>(
		LogLevel logLevel,
		EventId eventId,
		TState state,
		Exception? exception,
		Func<TState, Exception?, string> formatter)
	{
		if (!IsEnabled(logLevel))
			return;

		string? shortName = name;
		string[]? trimNamePrefixes = getCurrentConfig?.Invoke().TrimNamePrefixes;
		if (name != null && trimNamePrefixes != null)
		{
			foreach (string prefix in trimNamePrefixes)
			{
				if (name.StartsWith(prefix))
				{
					shortName = name[prefix.Length..];
					break;
				}
			}
		}

		queue.Enqueue(new(logLevel, shortName, state?.ToString(), exception));
	}

	#endregion ILogger implementation

	#region Log output function

	private static void PrintLogEntry(LogEntry logEntry)
	{
		if (lastDate == null)
		{
			lastDate = DateOnly.FromDateTime(logEntry.Time.Date);
		}
		else if (DateOnly.FromDateTime(logEntry.Time.Date) != lastDate)
		{
			Console.WriteLine($"--- {logEntry.Time:yyyy-MM-dd} ---");
			lastDate = DateOnly.FromDateTime(logEntry.Time.Date);
		}

		bool exceptionInColor = false;
		switch (logEntry.LogLevel)
		{
			case LogLevel.Trace:
			case LogLevel.Debug:
				SetColor(ConsoleColor.DarkGray);
				exceptionInColor = true;
				break;
			case LogLevel.Information:
				SetColor(ConsoleColor.DarkGreen);
				break;
			case LogLevel.Warning:
				SetColor(ConsoleColor.DarkYellow);
				break;
			case LogLevel.Error:
			case LogLevel.Critical:
				SetColor(ConsoleColor.DarkRed);
				break;
		}
		string nameStr = "";
		if (!string.IsNullOrEmpty(logEntry.Name))
			nameStr = "[" + logEntry.Name + "] ";
		string? message = logEntry.Text?.Replace("\r", "").Replace("\n", " ");
		Console.WriteLine($"{logEntry.Time:HH:mm:ss.fff} {GetLevelText(logEntry.LogLevel)}: {nameStr}{message}");
		if (!exceptionInColor)
			ResetColor();
		if (logEntry.Exception != null)
			Console.WriteLine("| " + logEntry.Exception.ToString().TrimEnd().Replace("\n", "\n| "));
		if (exceptionInColor)
			ResetColor();
	}

	#endregion Log output function

	#region Color and formatting

	private static void SetColor(ConsoleColor color)
	{
		if (Environment.OSVersion.Platform == PlatformID.Win32NT)
		{
			Console.ForegroundColor = color;
		}
		else if (CheckUnixColor())
		{
			string code = color switch
			{
				ConsoleColor.Black => "\x1b[30m",
				ConsoleColor.DarkRed => "\x1b[31m",
				ConsoleColor.DarkGreen => "\x1b[32m",
				ConsoleColor.DarkYellow => "\x1b[33m",
				ConsoleColor.DarkBlue => "\x1b[34m",
				ConsoleColor.DarkMagenta => "\x1b[35m",
				ConsoleColor.DarkCyan => "\x1b[36m",
				ConsoleColor.Gray => "\x1b[37m",
				ConsoleColor.DarkGray => "\x1b[90m",
				ConsoleColor.Red => "\x1b[91m",
				ConsoleColor.Green => "\x1b[92m",
				ConsoleColor.Yellow => "\x1b[93m",
				ConsoleColor.Blue => "\x1b[94m",
				ConsoleColor.Magenta => "\x1b[95m",
				ConsoleColor.Cyan => "\x1b[96m",
				ConsoleColor.White => "\x1b[97m",
				_ => ""
			};
			Console.Write(code);
		}
	}

	private static void ResetColor()
	{
		if (Environment.OSVersion.Platform == PlatformID.Win32NT)
		{
			Console.ResetColor();
		}
		else if (CheckUnixColor())
		{
			Console.Write("\x1b[0m");
		}
	}

	private static bool CheckUnixColor()
	{
		if (unixColor == null)
		{
			string? term = Environment.GetEnvironmentVariable("TERM");
			unixColor = term == "xterm-color" || term?.EndsWith("-256color") == true;
		}
		return (bool)unixColor;
	}

	private static string GetLevelText(LogLevel logLevel) => logLevel switch
	{
		LogLevel.Trace => "T",
		LogLevel.Debug => "D",
		LogLevel.Information => "I",
		LogLevel.Warning => "W",
		LogLevel.Error => "E",
		LogLevel.Critical => "C",
		LogLevel.None => "N",
		_ => logLevel.ToString()
	};

	#endregion Color and formatting

	private class LogEntry
	{
		public LogEntry(LogLevel logLevel, string? name, string? text, Exception? exception)
		{
			LogLevel = logLevel;
			Name = name;
			Text = text;
			Exception = exception;
		}

		public DateTime Time { get; } = DateTime.Now;

		public LogLevel LogLevel { get; }

		public string? Name { get; }

		public string? Text { get; }

		public Exception? Exception { get; }
	}
}

/// <summary>
/// Represents a type that can create instances of <see cref="CompactConsoleLogger"/>.
/// </summary>
[ProviderAlias("CompactConsole")]
public sealed class CompactConsoleLoggerProvider : ILoggerProvider
{
	private CompactConsoleLoggerConfiguration currentConfig;
	private readonly IDisposable? onChangeToken;

	/// <summary>
	/// Initializes a new instance of the <see cref="CompactConsoleLoggerProvider"/> class.
	/// </summary>
	/// <param name="config">Provides the logger configuration and notifies about changes.</param>
	public CompactConsoleLoggerProvider(IOptionsMonitor<CompactConsoleLoggerConfiguration> config)
	{
		currentConfig = config.CurrentValue;
		onChangeToken = config.OnChange(updatedConfig => currentConfig = updatedConfig);
	}

	/// <summary>
	/// Creates a new <see cref="CompactConsoleLogger"/> instance.
	/// </summary>
	/// <param name="categoryName">The category name for messages produced by the logger.</param>
	/// <returns>The instance of <see cref="CompactConsoleLogger"/> that was created.</returns>
	public ILogger CreateLogger(string categoryName)
	{
		return new CompactConsoleLogger(categoryName, GetCurrentConfig);
	}

	/// <summary>
	/// Does nothing.
	/// </summary>
	public void Dispose()
	{
		onChangeToken?.Dispose();
		GC.SuppressFinalize(this);
	}

	private CompactConsoleLoggerConfiguration GetCurrentConfig() => currentConfig;
}

/// <summary>
/// Provides extension methods for using the <see cref="CompactConsoleLogger"/> class.
/// </summary>
public static class CompactConsoleLoggerExtensions
{
	internal const string RequiresDynamicCodeMessage = "Binding TOptions to configuration values may require generating dynamic code at runtime.";
	internal const string TrimmingRequiresUnreferencedCodeMessage = "TOptions's dependent types may have their members trimmed. Ensure all required members are preserved.";

	/// <summary>
	/// Adds a console logger named 'CompactConsole' to the factory.
	/// </summary>
	/// <param name="builder">The <see cref="ILoggingBuilder"/> to use.</param>
	/// <returns>The <paramref name="builder"/>.</returns>
	[RequiresDynamicCode(RequiresDynamicCodeMessage)]
	[RequiresUnreferencedCode(TrimmingRequiresUnreferencedCodeMessage)]
	public static ILoggingBuilder AddCompactConsoleLogger(this ILoggingBuilder builder)
	{
		builder.AddConfiguration();
		builder.Services.TryAddEnumerable(
			ServiceDescriptor.Singleton<ILoggerProvider, CompactConsoleLoggerProvider>());
		LoggerProviderOptions.RegisterProviderOptions<CompactConsoleLoggerConfiguration, CompactConsoleLoggerProvider>(
			builder.Services);
		return builder;
	}

	/// <summary>
	/// Adds a logger named 'File' to the factory.
	/// </summary>
	/// <param name="builder">The <see cref="ILoggingBuilder"/> to use.</param>
	/// <param name="configure">A delegate to configure the <see cref="CompactConsoleLogger"/>.</param>
	/// <returns>The <paramref name="builder"/>.</returns>
	[RequiresDynamicCode(RequiresDynamicCodeMessage)]
	[RequiresUnreferencedCode(TrimmingRequiresUnreferencedCodeMessage)]
	public static ILoggingBuilder AddCompactConsoleLogger(
		this ILoggingBuilder builder, Action<CompactConsoleLoggerConfiguration> configure)
	{
		builder.AddCompactConsoleLogger();
		builder.Services.Configure(configure);
		return builder;
	}
}

/// <summary>
/// Options for a <see cref="CompactConsoleLogger"/>.
/// </summary>
public class CompactConsoleLoggerConfiguration
{
	/// <summary>
	/// Gets or sets the logger name prefixes to remove from the beginning of a logger name. These
	/// can be application namespaces that contain unambiguous class names and improves readability
	/// of the log output.
	/// </summary>
	public string[]? TrimNamePrefixes { get; set; }
}
