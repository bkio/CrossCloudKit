// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using FluentAssertions;
using Xunit;

namespace CrossCloudKit.Utilities.Common.Tests;

public class ExceptionDescribeTests
{
    [Fact]
    public void Describe_ShouldIncludeTheRealExceptionTypeAndMessage()
    {
        new InvalidOperationException("table is gone").Describe().Should().Be("InvalidOperationException: table is gone");
    }

    [Fact]
    public void Describe_ShouldFollowTheInnerExceptionChain()
    {
        var e = new InvalidOperationException("outer", new IOException("disk full", new UnauthorizedAccessException("denied")));
        e.Describe().Should().Be("InvalidOperationException: outer <- IOException: disk full <- UnauthorizedAccessException: denied");
    }

    [Fact]
    public void Describe_ShouldUnwrapASingleExceptionAggregate()
    {
        new AggregateException(new TimeoutException("slow")).Describe().Should().Be("TimeoutException: slow");
    }

    [Fact]
    public void Describe_ShouldListEveryExceptionOfAMultiExceptionAggregate()
    {
        var text = new AggregateException(new TimeoutException("slow"), new IOException("broken")).Describe();
        text.Should().Contain("TimeoutException: slow").And.Contain("IOException: broken");
    }
}
