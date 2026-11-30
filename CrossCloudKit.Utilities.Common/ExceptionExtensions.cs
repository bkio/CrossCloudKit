// Copyright (c) 2022- Burak Kara, AGPL-3.0 license
// See LICENSE file in the project root for full license information.

using System.Text;

namespace CrossCloudKit.Utilities.Common;

public static class ExceptionExtensions
{
    public static T NotNull<T>(this T? value) where T : struct =>
        value ?? throw new NullReferenceException("Unexpected null value.");

    public static T NotNull<T>(this T? value) where T : class =>
        value ?? throw new NullReferenceException("Unexpected null value.");

    /// <summary>
    /// One-line description of an exception for error messages: the real exception type, its message and the chain of inner
    /// exceptions (<c>IOException: disk full &lt;- UnauthorizedAccessException: ...</c>). <see cref="AggregateException"/>s are unwrapped.
    /// <c>ex.Message</c> alone loses the type (and for wrapper exceptions, the cause), which makes remote failures undiagnosable.
    /// </summary>
    public static string Describe(this Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        var builder = new StringBuilder();
        var depth = 0;
        for (var current = exception; current != null && depth < 8; depth++)
        {
            if (current is AggregateException { InnerExceptions.Count: 1 } aggregate && aggregate.InnerException != null)
            {
                current = aggregate.InnerException;
                continue;
            }

            if (builder.Length > 0)
                builder.Append(" <- ");
            builder.Append(current.GetType().Name).Append(": ").Append(current.Message);

            if (current is AggregateException { InnerExceptions.Count: > 1 } many)
            {
                builder.Append(" [").Append(string.Join("; ", many.InnerExceptions.Select(e => $"{e.GetType().Name}: {e.Message}"))).Append(']');
                break;
            }
            current = current.InnerException;
        }
        return builder.ToString();
    }
}
