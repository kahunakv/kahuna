using Google.Protobuf;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Replication.Protos;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.Tests;

/// <summary>
/// The record of the rows that the first pass of a split wrote. The pass inside the quiesce leaves a row out only when
/// this record holds that exact row, so a difference in any copied field must count as a change.
/// </summary>
public sealed class TestCopiedRows
{
    private static RangeSnapshotEntry Row(string key = "s/k", string? value = "value") => new()
    {
        Key = key,
        Value = value is null ? ByteString.Empty : ByteString.CopyFromUtf8(value),
        Revision = 7,
        State = (int)KeyValueState.Set,
        ExpiresNode = 1,
        ExpiresPhysical = 2_000,
        ExpiresCounter = 3,
        LastUsedNode = 1,
        LastUsedPhysical = 1_500,
        LastUsedCounter = 4,
        LastModifiedNode = 2,
        LastModifiedPhysical = 1_000,
        LastModifiedCounter = 5
    };

    private static CopiedRows Recorded(params RangeSnapshotEntry[] page)
    {
        CopiedRows rows = new();
        rows.Add(page);
        return rows;
    }

    [Fact]
    public void TheSameRow_IsRecorded_WhateverItsLastUse()
    {
        CopiedRows copied = Recorded(Row());

        RangeSnapshotEntry read = Row();
        read.LastUsedNode = 9;
        read.LastUsedPhysical = 9_999;
        read.LastUsedCounter = 9;

        Assert.True(copied.Contains(read));
        Assert.Equal(1, copied.Count);
    }

    public static TheoryData<string> CopiedFields =>
    [
        "value", "shorter value", "empty value", "no value", "revision", "state",
        "expiry node", "expiry", "expiry counter", "commit node", "commit time", "older commit time", "commit counter"
    ];

    [Theory]
    [MemberData(nameof(CopiedFields))]
    public void ARowWithAnotherField_IsAChange(string field)
    {
        CopiedRows copied = Recorded(Row());
        RangeSnapshotEntry read = Row();

        switch (field)
        {
            case "value": read.Value = ByteString.CopyFromUtf8("Value"); break;
            case "shorter value": read.Value = ByteString.CopyFromUtf8("valu"); break;
            case "empty value": read.Value = ByteString.Empty; break;
            case "no value": read.ClearValue(); break;
            case "revision": read.Revision++; break;
            case "state": read.State = (int)KeyValueState.Deleted; break;
            case "expiry node": read.ExpiresNode++; break;
            case "expiry": read.ExpiresPhysical++; break;
            case "expiry counter": read.ExpiresCounter++; break;
            case "commit node": read.LastModifiedNode++; break;
            case "commit time": read.LastModifiedPhysical++; break;

            // A settlement can apply a delete whose commit time is before the first pass.
            case "older commit time": read.LastModifiedPhysical--; break;
            case "commit counter": read.LastModifiedCounter++; break;
        }

        Assert.False(copied.Contains(read));
    }

    [Fact]
    public void ARowWithNoValue_IsNotARowWithAnEmptyValue()
    {
        RangeSnapshotEntry none = Row();
        none.ClearValue();

        Assert.False(Recorded(none).Contains(Row(value: "")));
        Assert.False(Recorded(Row(value: "")).Contains(none));
        Assert.True(Recorded(none).Contains(none));
    }

    /// <summary>A byte that moves between the key and the value gives another row.</summary>
    [Fact]
    public void TheKeyAndTheValue_DoNotRunIntoEachOther()
    {
        CopiedRows copied = Recorded(Row("s/ka", "b\0"));

        Assert.False(copied.Contains(Row("s/k", "a\0b\0")));
        Assert.False(copied.Contains(Row("s/kab", "")));
    }

    [Fact]
    public void ARow_IsFoundInItsPage_AtEachPosition()
    {
        CopiedRows copied = new();

        for (int page = 0; page < 5; page++)
            copied.Add([.. Enumerable.Range(page * 10, 10).Select(static i => Row($"s/{i * 2:D3}"))]);

        Assert.Equal(50, copied.Count);

        for (int i = 0; i < 50; i++)
        {
            Assert.True(copied.Contains(Row($"s/{i * 2:D3}")), $"row {i * 2}");
            Assert.False(copied.Contains(Row($"s/{(i * 2) + 1:D3}")), $"row {(i * 2) + 1}");
        }

        // Before the first page and after the last one.
        Assert.False(copied.Contains(Row("s/")));
        Assert.False(copied.Contains(Row("s/999")));
    }

    /// <summary>A page of the history walk has more than one row of a key: its head, and its revision at a hold.</summary>
    [Fact]
    public void EachRowOfOneKey_IsFound()
    {
        RangeSnapshotEntry head = Row("s/b");
        RangeSnapshotEntry revision = Row("s/b", "older");
        revision.Revision = 3;

        CopiedRows copied = Recorded(Row("s/a"), head, revision);

        Assert.True(copied.Contains(head));
        Assert.True(copied.Contains(revision));

        revision.Revision = 4;
        Assert.False(copied.Contains(revision));
    }

    [Fact]
    public void AnEmptyRecord_HoldsNoRow()
    {
        CopiedRows copied = new();
        copied.Add([]);

        Assert.Equal(0, copied.Count);
        Assert.False(copied.Contains(Row()));
    }
}
