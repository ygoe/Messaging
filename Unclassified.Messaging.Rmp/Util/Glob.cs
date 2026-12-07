using System.Text;
using System.Text.RegularExpressions;

namespace Unclassified.Messaging.Rmp.Util;

/// <summary>
/// Provides glob pattern matching functions with brace expansion.
/// </summary>
public class Glob
{
	private Regex? regex;

	/// <summary>
	/// Initialises a new instance of the <see cref="Glob"/> class with the specified pattern.
	/// </summary>
	/// <param name="pattern">The glob pattern to match.</param>
	public Glob(string pattern)
	{
		Pattern = pattern;
		IsFixed = pattern.IndexOfAny(['*', '?', '[', '{']) == -1;
	}

	/// <summary>
	/// Gets the glob pattern of the current instance.
	/// </summary>
	public string Pattern { get; private set; }

	/// <summary>
	/// Gets a value indicating whether the glob pattern is a fixed string without wildcards or
	/// options.
	/// </summary>
	public bool IsFixed { get; private set; }

	/// <summary>
	/// Determines whether the specified string matches the glob pattern of the current instance.
	/// </summary>
	/// <param name="input">The string to match.</param>
	/// <returns>true, if the string matches; otherwise, false.</returns>
	public bool IsMatch(string input)
	{
		return GetRegex().IsMatch(input);
	}

	/// <summary>
	/// Returns the <see cref="Regex"/> object that represents the glob pattern. This object is
	/// cached in the current instance.
	/// </summary>
	/// <returns>The <see cref="Regex"/> object that represents the glob pattern.</returns>
	/// <remarks>
	/// The pattern comes from a client and is matched against every posted topic, so the regex uses
	/// <see cref="RegexOptions.NonBacktracking"/> to match in linear time. It supports every
	/// construct that <see cref="GetRegexPattern"/> emits, which uses no backreferences or
	/// lookarounds.
	/// </remarks>
	public Regex GetRegex()
	{
		regex ??= new Regex(GetRegexPattern(), RegexOptions.NonBacktracking);
		return regex;
	}

	/// <summary>
	/// Returns the regular expression pattern that represents the glob pattern.
	/// </summary>
	/// <returns>The regular expression pattern that represents the glob pattern.</returns>
	public string GetRegexPattern()
	{
		var sb = new StringBuilder();
		sb.Append('^');
		int charClassStart = -1;
		int altGroupStart = -1;
		for (int index = 0; index < Pattern.Length; index++)
		{
			char ch = Pattern[index];
			switch (ch)
			{
				case '\\':
				case '.':
				case '^':
				case '$':
				case '(':
				case ')':
				case '+':
				case '|':
					sb.Append('\\').Append(ch);
					break;

				case '*':
					if (charClassStart != -1)
					{
						sb.Append(ch);
					}
					else if (index + 1 < Pattern.Length && Pattern[index + 1] == '*')
					{
						sb.Append(".*");
						index++;
					}
					else
					{
						sb.Append("[^.]*");
					}
					break;

				case '?':
					if (charClassStart != -1)
						sb.Append(ch);
					else
						sb.Append('.');
					break;

				case '[':
					if (charClassStart != -1)
					{
						sb.Append('\\').Append(ch);
					}
					else
					{
						sb.Append('[');
						charClassStart = index;
					}
					break;

				case '!':
					if (charClassStart != -1 && index == charClassStart + 1)
						sb.Append('^');
					else
						sb.Append(ch);
					break;

				case ']':
					if (charClassStart != -1)
					{
						sb.Append(']');
						charClassStart = -1;
					}
					else
					{
						sb.Append('\\').Append(ch);
					}
					break;

				case '{':
					if (altGroupStart != -1)
					{
						sb.Append('\\').Append(ch);
					}
					else
					{
						sb.Append('(');
						altGroupStart = index;
					}
					break;

				case ',':
					if (altGroupStart != -1)
						sb.Append('|');
					else
						sb.Append(ch);
					break;

				case '}':
					if (altGroupStart != -1)
					{
						sb.Append(')');
						altGroupStart = -1;
					}
					else
					{
						sb.Append('\\').Append(ch);
					}
					break;

				default:
					sb.Append(ch);
					break;
			}
		}
		if (charClassStart != -1)
		{
			sb.Append(']');
		}
		if (altGroupStart != -1)
		{
			sb.Append(')');
		}
		sb.Append(@"\z");
		return sb.ToString();
	}
}
