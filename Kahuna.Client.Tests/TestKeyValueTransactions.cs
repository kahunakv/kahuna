
using Kahuna.Client;
using Kahuna.Client.Communication;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Client.Tests;

public class TestKeyValueTransactions
{
    private const string url = "https://localhost:8082";

    private readonly string[] urls = ["https://localhost:8082", "https://localhost:8084", "https://localhost:8086"];

    [Theory, CombinatorialData]
    public async Task TestBasicSet(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        KahunaKeyValueTransactionResult response = await client.ExecuteKeyValueTransactionScript(
            "SET `" + GetRandomKeyName() + "` 'some value'",
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        Assert.Equal(KeyValueResponseType.Set, response.Type);
        Assert.Equal(0, response.FirstRevision);
    }
    
    [Theory, CombinatorialData]
    public async Task TestSetPlaceholder(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        KahunaKeyValueTransactionResult response = await client.ExecuteKeyValueTransactionScript(
            "SET `" + GetRandomKeyName() + "` @value", 
            parameters: [new() { Key = "@value", Value = "some value" }],
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        Assert.Equal(KeyValueResponseType.Set, response.Type);
        Assert.Equal(0, response.FirstRevision);
    }
    
    [Theory, CombinatorialData]
    public async Task TestBasicGet(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        string keyName = GetRandomKeyName();
        
        KahunaKeyValueTransactionResult response = await client.ExecuteKeyValueTransactionScript("SET `" + keyName + "` 'some value'", cancellationToken: TestContext.Current.CancellationToken);
        
        Assert.Equal(KeyValueResponseType.Set, response.Type);
        Assert.Equal(0, response.FirstRevision);

        response = await client.ExecuteKeyValueTransactionScript("GET `" + keyName + "`", cancellationToken: TestContext.Current.CancellationToken);
        
        Assert.Equal(KeyValueResponseType.Get, response.Type);
        Assert.Equal(0, response.FirstRevision);
    }
    
    [Theory, CombinatorialData]
    public async Task TestBasicExtend(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        string keyName = GetRandomKeyName();
        
        KahunaKeyValueTransactionResult response = await client.ExecuteKeyValueTransactionScript("SET `" + keyName + "` 'some value'", cancellationToken: TestContext.Current.CancellationToken);
        
        Assert.Equal(KeyValueResponseType.Set, response.Type);
        Assert.Equal(0, response.FirstRevision);

        response = await client.ExecuteKeyValueTransactionScript("EXTEND `" + keyName + "` 1000", cancellationToken: TestContext.Current.CancellationToken);
        
        Assert.Equal(KeyValueResponseType.Extended, response.Type);
        Assert.Equal(0, response.FirstRevision);
    }
    
    [Theory, CombinatorialData]
    public async Task TestBasicExists(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        string keyName = GetRandomKeyName();
        
        KahunaKeyValueTransactionResult response = await client.ExecuteKeyValueTransactionScript(
            "SET `" + keyName + "` 'some value'",
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        Assert.Equal(KeyValueResponseType.Set, response.Type);
        Assert.Equal(0, response.FirstRevision);

        response = await client.ExecuteKeyValueTransactionScript(
            "EXISTS `" + keyName + "`",
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        Assert.Equal(KeyValueResponseType.Exists, response.Type);
        Assert.Equal(0, response.FirstRevision);
    }
    
    [Theory, CombinatorialData]
    public async Task TestBasicDelete(
        [CombinatorialValues(KahunaCommunicationType.Grpc, KahunaCommunicationType.Rest)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        string keyName = GetRandomKeyName();
        
        KahunaKeyValueTransactionResult response = await client.ExecuteKeyValueTransactionScript(
            "SET `" + keyName + "` 'some value'",
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        Assert.Equal(KeyValueResponseType.Set, response.Type);
        Assert.Equal(0, response.FirstRevision);

        response = await client.ExecuteKeyValueTransactionScript(
            "DELETE `" + keyName + "`",
            cancellationToken: TestContext.Current.CancellationToken
        );

        Assert.Equal(KeyValueResponseType.Deleted, response.Type);

        // The delete's tombstone is a first-class revision (live revision + 1); both the gRPC
        // and REST script wires carry the per-value revision.
        Assert.Equal(1, response.FirstRevision);
    }
    
    [Theory, CombinatorialData]
    public async Task TestSnapshotIsolationConflict(
        [CombinatorialValues(KahunaCommunicationType.Grpc)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);
        
        string keyNameA = GetRandomKeyName();
        string keyNameB = GetRandomKeyName();
        
        KahunaKeyValue result = await client.SetKeyValue(keyNameA, "10", cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
        
        result = await client.SetKeyValue(keyNameB, "10", cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);

        const string script1 = """
        BEGIN (locking="optimistic")
         LET av = GET @keyA
         LET bv = GET @keyB
         SLEEP 500
         IF to_int(av) + to_int(bv) = 20 THEN
          SET @keyA 0
         END
         COMMIT
        END
        """;

        const string script2 = """
        BEGIN (locking="optimistic")
         LET av = GET @keyA
         LET bv = GET @keyB
         SLEEP 100
         IF to_int(av) + to_int(bv) = 20 THEN
          SET @keyB 0
         END
         COMMIT
        END
        """;

        try
        {
            await Task.WhenAll(
                client.ExecuteKeyValueTransactionScript(
                    script1,
                    null, 
                    [new() { Key = "@keyA", Value = keyNameA }, new() { Key = "@keyB", Value = keyNameB }],
                    cancellationToken: TestContext.Current.CancellationToken
                ),
                client.ExecuteKeyValueTransactionScript(
                    script2,
                    null, 
                    [new() { Key = "@keyA", Value = keyNameA }, new() { Key = "@keyB", Value = keyNameB }],
                    cancellationToken: TestContext.Current.CancellationToken
                )
            );
            
            Assert.False(true);
        }
        catch (KahunaException e)
        {
            Assert.Equal(KeyValueResponseType.Aborted, e.KeyValueErrorCode);
        }
        
        KahunaKeyValue resultA = await client.GetKeyValue(keyNameA, cancellationToken: TestContext.Current.CancellationToken);
        KahunaKeyValue resultB = await client.GetKeyValue(keyNameB, cancellationToken: TestContext.Current.CancellationToken);
        
        Assert.True(
            ("10" == resultA.ValueAsString() && "0" == resultB.ValueAsString()) || 
            ("0" == resultA.ValueAsString() && "10" == resultB.ValueAsString())
        );
    }
    
    [Theory, CombinatorialData]
    public async Task TestSerializableConflict(
        [CombinatorialValues(KahunaCommunicationType.Grpc)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        string keyNameA = GetRandomKeyName();

        const string script1 = """
        BEGIN (locking="pessimistic")
         LET av = GET @keyA
         SLEEP 500
         SET @keyA 30
         COMMIT
        END 
        """;
        
        const string script2 = """
        BEGIN (locking="pessimistic")
         SET @keyA 20
         COMMIT
        END 
        """;

        // One script takes the lock and the other is refused. The client runs the refused script again, so
        // both commit, one after the other.
        KahunaKeyValueTransactionResult[] results = await Task.WhenAll(
            client.ExecuteKeyValueTransactionScript(
                script1,
                null, 
                [new() { Key = "@keyA", Value = keyNameA }], 
                cancellationToken: TestContext.Current.CancellationToken
            ),
            client.ExecuteKeyValueTransactionScript(
                script2,
                null, 
                [new() { Key = "@keyA", Value = keyNameA }], 
                cancellationToken: TestContext.Current.CancellationToken
            )
        );

        Assert.All(results, static result => Assert.Equal(KeyValueResponseType.Set, result.Type));
        Assert.Equal([0L, 1L], results.Select(static result => result.FirstRevision).Order());

        KahunaKeyValue final = await client.GetKeyValue(keyNameA, cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(1, final.Revision);
        Assert.Equal(results[0].FirstRevision == 1 ? "30" : "20", final.ValueAsString());
    }
    
    [Theory, CombinatorialData]
    public async Task TestWriteSkewAnomaly(
        [CombinatorialValues(KahunaCommunicationType.Grpc)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        int oneFailed = 0;

        List<KahunaKeyValue> doctors = await client.GetByBucket(
            "doctors", 
            KeyValueDurability.Persistent, 
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        foreach (KahunaKeyValue doctor in doctors)
            await doctor.Delete(cancellationToken: TestContext.Current.CancellationToken);
        
        await client.SetKeyValue("doctors/bob", "true", durability: KeyValueDurability.Persistent, cancellationToken: TestContext.Current.CancellationToken);
        await client.SetKeyValue("doctors/alice", "true", durability: KeyValueDurability.Persistent, cancellationToken: TestContext.Current.CancellationToken);

        const string script1 = """
           let oncall = get by bucket 'doctors'
           if to_bool(oncall[0]) && to_bool(oncall[1]) then
              set 'doctors/alice' false ex 10000
           else
              throw 'no both doctors on call'
           end 
           """;
        
        const string script2 = """
           let oncall = get by bucket 'doctors'
           if to_bool(oncall[0]) && to_bool(oncall[1]) then
              set @doctor false ex 10000
           else
              throw 'no both doctors on call'
           end
           """;

        try
        {
            await Task.WhenAll(
                client.ExecuteKeyValueTransactionScript(
                    script1,
                    null, 
                    [new() { Key = "@doctor", Value = "doctors/alice" }], 
                    cancellationToken: TestContext.Current.CancellationToken
                ),
                client.ExecuteKeyValueTransactionScript(
                    script2,
                    null, 
                    [new() { Key = "@doctor", Value = "doctors/bob" }],
                    cancellationToken: TestContext.Current.CancellationToken
                )
            );
            
            Assert.False(true);
        }
        catch (KahunaException e)
        {
            oneFailed++;

            // The script that lost the lock ran again, saw the committed change, and ended with its own error.
            Assert.Equal(KeyValueResponseType.Errored, e.KeyValueErrorCode);
            Assert.Contains("no both doctors on call", e.Message);
        }
        
        Assert.Equal(1, oneFailed);
        
        doctors = await client.GetByBucket(
            "doctors", 
            KeyValueDurability.Persistent, 
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        Assert.Equal(2, doctors.Count);
        Assert.Single(doctors, x => x.ValueAsString() == "true");
        Assert.Single(doctors, x => x.ValueAsString() == "false");
    }
    
    [Theory, CombinatorialData]
    public async Task TestStartTransactionAndRollback(
        [CombinatorialValues(KahunaCommunicationType.Grpc)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        string keyName = GetRandomKeyName();
        
        KahunaClient client = GetClientByType(communicationType, clientType);

        {
            await using KahunaTransactionSession session = await client.StartTransactionSession(
                new() { Locking = KeyValueTransactionLocking.Pessimistic },
                cancellationToken: TestContext.Current.CancellationToken
            );

            Assert.True(session.TransactionId.L > 0);

            KahunaKeyValue result = await session.SetKeyValue(keyName, "some value", cancellationToken: TestContext.Current.CancellationToken);
            Assert.True(result.Success);

            result = await session.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
            Assert.True(result.Success);
            Assert.Equal("some value", result.ValueAsString());
        }

        /// Value shouldn't exist outside the scope of the transaction
        KahunaKeyValue result2 = await client.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        Assert.False(result2.Success); 
    }
    
    [Theory, CombinatorialData]
    public async Task TestStartTransactionAndExplicitRollback(
        [CombinatorialValues(KahunaCommunicationType.Grpc)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        await using KahunaTransactionSession session = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic },
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        string keyName = GetRandomKeyName();
        
        Assert.True(session.TransactionId.L > 0);

        KahunaKeyValue result = await session.SetKeyValue(keyName, "some value", cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
        
        result = await session.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);        
        Assert.Equal("some value", result.ValueAsString());
        
        await session.Rollback(cancellationToken: TestContext.Current.CancellationToken);
        
        /// Value shouldn't exist outside the scope of the transaction
        result = await client.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        Assert.False(result.Success); 
    }
    
    [Theory, CombinatorialData]
    public async Task TestStartTransactionAndCommit(
        [CombinatorialValues(KahunaCommunicationType.Grpc)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        await using KahunaTransactionSession session = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic },
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        string keyName = GetRandomKeyName();
        
        Assert.True(session.TransactionId.L > 0);

        KahunaKeyValue result = await session.SetKeyValue(keyName, "some value", cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
        
        result = await session.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);        
        Assert.Equal("some value", result.ValueAsString());
        
        /// Value shouldn't exist outside the scope of the transaction
        //result = await client.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        //Assert.False(result.Success); 
        
        await session.Commit(cancellationToken: TestContext.Current.CancellationToken);
        
        // Value should exist after commit
        result = await client.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);        
        Assert.Equal("some value", result.ValueAsString());
    }
    
    [Theory, CombinatorialData]
    public async Task TestStartTransactionAndCommitNoChanges(
        [CombinatorialValues(KahunaCommunicationType.Grpc)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        await using KahunaTransactionSession session = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic },
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        Assert.True(session.TransactionId.L > 0);
        
        await session.Commit(cancellationToken: TestContext.Current.CancellationToken);
    }
    
    [Theory, CombinatorialData]
    public async Task TestStartTransactionAndCommitMultiKey(
        [CombinatorialValues(KahunaCommunicationType.Grpc)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        await using KahunaTransactionSession session = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic },
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        string keyName1 = GetRandomKeyName();
        string keyName2 = GetRandomKeyName();
        
        Assert.True(session.TransactionId.L > 0);

        KahunaKeyValue result = await session.SetKeyValue(keyName1, "some value1", cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
        
        result = await session.SetKeyValue(keyName2, "some value2", cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
        
        await session.Commit(cancellationToken: TestContext.Current.CancellationToken);
        
        // Value should exist after commit
        result = await client.GetKeyValue(keyName1, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);        
        Assert.Equal("some value1", result.ValueAsString());
        
        // Value should exist after commit
        result = await client.GetKeyValue(keyName2, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);        
        Assert.Equal("some value2", result.ValueAsString());
    }
    
    [Theory, CombinatorialData]
    public async Task TestSnapshotIsolationConflictInteractive(
        [CombinatorialValues(KahunaCommunicationType.Grpc)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);
        
        string keyNameA = GetRandomKeyName();
        string keyNameB = GetRandomKeyName();
        
        KahunaKeyValue result = await client.SetKeyValue(keyNameA, "10", cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
        
        result = await client.SetKeyValue(keyNameB, "10", cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
        
        try
        {
            await Task.WhenAll(
                SnapshotIsolationConflictOne(client, keyNameA, keyNameB),
                SnapshotIsolationConflictTwo(client, keyNameA, keyNameB)
            );
            
            Assert.False(true);
        }
        catch (KahunaException e)
        {
            Assert.True(e.KeyValueErrorCode is KeyValueResponseType.Aborted or KeyValueResponseType.MustRetry);
        }
        
        KahunaKeyValue resultA = await client.GetKeyValue(keyNameA, cancellationToken: TestContext.Current.CancellationToken);
        KahunaKeyValue resultB = await client.GetKeyValue(keyNameB, cancellationToken: TestContext.Current.CancellationToken);
        
        Assert.True(
            ("10" == resultA.ValueAsString() && "0" == resultB.ValueAsString()) || 
            ("0" == resultA.ValueAsString() && "10" == resultB.ValueAsString())
        );
    }

    private static async Task SnapshotIsolationConflictOne(KahunaClient client, string keyNameA, string keyNameB)
    {
        await using KahunaTransactionSession session1 = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Optimistic }, 
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        KahunaKeyValue av1 = await session1.GetKeyValue(keyNameA, cancellationToken: TestContext.Current.CancellationToken);
        KahunaKeyValue bv1 = await session1.GetKeyValue(keyNameB, cancellationToken: TestContext.Current.CancellationToken);
        
        if (av1.ValueAsLong() + bv1.ValueAsLong() == 20)
            await session1.SetKeyValue(keyNameA, "0", cancellationToken: TestContext.Current.CancellationToken);

        await session1.Commit(cancellationToken: TestContext.Current.CancellationToken);
    }
    
    private static async Task SnapshotIsolationConflictTwo(KahunaClient client, string keyNameA, string keyNameB)
    {
        await using KahunaTransactionSession session2 = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Optimistic }, 
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        KahunaKeyValue av2 = await session2.GetKeyValue(keyNameA, cancellationToken: TestContext.Current.CancellationToken);
        KahunaKeyValue bv2 = await session2.GetKeyValue(keyNameB, cancellationToken: TestContext.Current.CancellationToken);
        
        if (av2.ValueAsLong() + bv2.ValueAsLong() == 20)
            await session2.SetKeyValue(keyNameA, "0", cancellationToken: TestContext.Current.CancellationToken);

        await session2.Commit(cancellationToken: TestContext.Current.CancellationToken);
    }
    
    [Theory, CombinatorialData]
    public async Task TestSerializableConflictInteractive(
        [CombinatorialValues(KahunaCommunicationType.Grpc)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        int oneFailed = 0;

        string keyNameA = GetRandomKeyName();

        // Signaled once session 1 holds the exclusive lock, so session 2 always plays the waiter
        TaskCompletionSource lockHeld = new(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            await Task.WhenAll(
                SerializableConflictInteractiveOne(client, keyNameA, lockHeld),
                SerializableConflictInteractiveTwo(client, keyNameA, lockHeld)
            );

            Assert.False(true);
        }
        catch (KahunaException e)
        {
            oneFailed++;

            Assert.True(e.KeyValueErrorCode is KeyValueResponseType.Aborted or KeyValueResponseType.MustRetry);
        }

        Assert.Equal(1, oneFailed);
    }

    private static async Task SerializableConflictInteractiveOne(KahunaClient client, string keyName, TaskCompletionSource lockHeld)
    {
        // The 10 s timeout keeps the transaction and its lock alive across the deliberate hold below
        KahunaTransactionSession session1 = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 10000 },
            cancellationToken: TestContext.Current.CancellationToken
        );

        KahunaKeyValue result;

        try
        {
            result = await session1.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        }
        finally
        {
            // Release session 2 even on failure, so Task.WhenAll surfaces the real error instead of deadlocking
            lockHeld.TrySetResult();
        }

        Assert.False(result.Success);

        // Hold the exclusive lock past the client's 3 s lock-wait budget, so session 2
        // exhausts its acquire retries and fails with MustRetry instead of serializing cleanly
        await Task.Delay(4000, TestContext.Current.CancellationToken);

        await session1.SetKeyValue(keyName, "30", cancellationToken: TestContext.Current.CancellationToken);

        await session1.Commit(TestContext.Current.CancellationToken);
    }

     private static async Task SerializableConflictInteractiveTwo(KahunaClient client, string keyName, TaskCompletionSource lockHeld)
    {
        await lockHeld.Task.WaitAsync(TestContext.Current.CancellationToken);

        KahunaTransactionSession session2 = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic },
            cancellationToken: TestContext.Current.CancellationToken
        );

        await session2.SetKeyValue(keyName, "30", cancellationToken: TestContext.Current.CancellationToken);

        await session2.Commit(TestContext.Current.CancellationToken);
    }
     
    [Theory, CombinatorialData]
    public async Task TestStartTransactionSetExtendKeyAndRollback(
        [CombinatorialValues(KahunaCommunicationType.Grpc)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        await using KahunaTransactionSession session = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic },
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        string keyName = GetRandomKeyName();
        
        Assert.True(session.TransactionId.L > 0);

        KahunaKeyValue result = await session.SetKeyValue(keyName, "some value", cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
        
        result = await session.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);        
        Assert.Equal("some value", result.ValueAsString());
        
        result = await session.ExtendKeyValue(keyName, 500, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
        
        await Task.Delay(1000, TestContext.Current.CancellationToken);
        
        await session.Rollback(cancellationToken: TestContext.Current.CancellationToken);
        
        // Value should exist after commit
        result = await client.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        Assert.False(result.Success);
    }
    
    [Theory, CombinatorialData]
    public async Task TestStartTransactionSetExtendKeyAndCommit(
        [CombinatorialValues(KahunaCommunicationType.Grpc)] KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)] KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        await using KahunaTransactionSession session = await client.StartTransactionSession(
            new() { Locking = KeyValueTransactionLocking.Pessimistic },
            cancellationToken: TestContext.Current.CancellationToken
        );
        
        string keyName = GetRandomKeyName();
        
        Assert.True(session.TransactionId.L > 0);

        KahunaKeyValue result = await session.SetKeyValue(keyName, "some value", cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
        
        result = await session.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);        
        Assert.Equal("some value", result.ValueAsString());
        
        result = await session.ExtendKeyValue(keyName, 500, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
        
        await Task.Delay(1000, TestContext.Current.CancellationToken);
        
        await session.Rollback(cancellationToken: TestContext.Current.CancellationToken);
        
        // Value should exist after commit
        result = await client.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        Assert.False(result.Success);
    }

    [Theory, CombinatorialData]
    public async Task TestRetryableTransactionRollback(
        [CombinatorialValues(KahunaCommunicationType.Grpc)]
        KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)]
        KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        KahunaTransactionOptions txOptions = new() { Locking = KeyValueTransactionLocking.Pessimistic };
        
        string keyName = GetRandomKeyName();

        await client.RetryableTransaction(txOptions, async (session, cancellationToken) =>
        {
            await session.SetKeyValue(keyName, "value1", cancellationToken: cancellationToken);

            await session.Rollback(cancellationToken);
            
        }, TestContext.Current.CancellationToken);
        
        KahunaKeyValue result = await client.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        Assert.False(result.Success);
    }
    
    [Theory, CombinatorialData]
    public async Task TestRetryableTransactionCommit(
        [CombinatorialValues(KahunaCommunicationType.Grpc)]
        KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)]
        KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);

        KahunaTransactionOptions txOptions = new() { Locking = KeyValueTransactionLocking.Pessimistic };
        
        string keyName = GetRandomKeyName();

        await client.RetryableTransaction(txOptions, async (session, cancellationToken) =>
        {
            await session.SetKeyValue(keyName, "value1", cancellationToken: cancellationToken);

            await session.Commit(cancellationToken);
            
        }, TestContext.Current.CancellationToken);
        
        KahunaKeyValue result = await client.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
    }
    
    [Theory, CombinatorialData]
    public async Task TestRetryableTransactionRace(
        [CombinatorialValues(KahunaCommunicationType.Grpc)]
        KahunaCommunicationType communicationType,
        [CombinatorialValues(KahunaClientType.SingleEndpoint, KahunaClientType.PoolOfEndpoints)]
        KahunaClientType clientType
    )
    {
        KahunaClient client = GetClientByType(communicationType, clientType);
        
        string keyName = GetRandomKeyName();
        
        await client.SetKeyValue(keyName, "0", cancellationToken: TestContext.Current.CancellationToken);

        List<Task> tasks = [];
        
        for (int i = 0; i < 10; i++)
            tasks.Add(ExecuteRetryableConcurrently(client, i, keyName));
        
        await Task.WhenAll(tasks);
        
        KahunaKeyValue result = await client.GetKeyValue(keyName, cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(result.Success);
        //Assert.
    }

    private static async Task ExecuteRetryableConcurrently(KahunaClient client, int i, string keyName)
    {
        KahunaTransactionOptions txOptions = new() { Locking = KeyValueTransactionLocking.Pessimistic };
        
        await client.RetryableTransaction(txOptions, async (session, cancellationToken) =>
        {
            KahunaKeyValue currentKeyValue = await session.GetKeyValue(keyName, cancellationToken: cancellationToken);
                
            if (currentKeyValue.ValueAsLong() < i)
                await session.SetKeyValue(keyName, i.ToString(), cancellationToken: cancellationToken);

            await session.Commit(cancellationToken);
            
        }, TestContext.Current.CancellationToken);
    }

    private KahunaClient GetClientByType(KahunaCommunicationType communicationType, KahunaClientType clientType)
    {
        return clientType switch
        {
            KahunaClientType.SingleEndpoint => new(url, null, GetCommunicationByType(communicationType)),
            KahunaClientType.PoolOfEndpoints => new(urls, null, GetCommunicationByType(communicationType)),
            _ => throw new ArgumentOutOfRangeException(nameof(clientType), clientType, null)
        };
    }

    private static IKahunaCommunication GetCommunicationByType(KahunaCommunicationType communicationType)
    {
        return communicationType switch
        {
            KahunaCommunicationType.Grpc => new GrpcCommunication(new() { AllowInsecureCertificateValidation = true }, null),
            KahunaCommunicationType.Rest => new RestCommunication(null, new() { AllowInsecureCertificateValidation = true }),
            _ => throw new ArgumentOutOfRangeException(nameof(communicationType), communicationType, null)
        };
    }
    
    private static string GetRandomKeyName()
    {
        return Guid.NewGuid().ToString("N")[..16];
    }
}