using System.Reflection;
using FluentAssertions;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using SyncFlow.Core.SchemaManagement.Classes;
using SyncFlow.Core.SchemaManagement.Interfaces;
using SyncFlow.Core.Sync;
using Xunit;

namespace SyncFlow.Core.Tests;

public sealed class SyncEngineDynamicSchemaE2ETests
{
    [Fact]
    public async Task PullAndApplyAsync_Should_Pull_TaskItem_Batch_Apply_It_And_Update_Cursor()
    {
        var peer = new Uri("http://agent-1");

        var schema = new SchemaRegistry();
        var taskItemSchema = new SchemaDefinition
        {
            TypeName = "TaskItem",
            Version = 1,
            Fields = new()
            {
                ["Title"] = new() { Type = SchemaFieldType.String, IsRequired = true },
                ["DueDate"] = new() { Type = SchemaFieldType.String, IsRequired = false },
                ["IsDone"] = new() { Type = SchemaFieldType.String, IsRequired = false }
            }
        };
        schema.Register(taskItemSchema);

        var batchId = Guid.NewGuid();
        var entityId = Guid.NewGuid();

        var batch = new ChangeBatch
        {
            Id = batchId,
            Timestamp = DateTime.UtcNow,
            Changes = new List<SyncEntity>
            {
                new SyncEntity
                {
                    Id = entityId,
                    TypeName = "TaskItem",
                    SchemaVersion = 1,
                    Payload = """{"Title":"Test task","DueDate":"2026-04-03T10:00:00Z","IsDone":false}""",
                    UpdatedAt = DateTime.UtcNow
                }
            }
        };

        var calls = new CallState(batchId);

        var transport = CreateProxy<ISyncTransport>((method, args) =>
        {
            if (Is(method, "Pull"))
            {
                calls.PullCalls++;
                return ReturnFor(method, batch);
            }

            if (Is(method, "Push"))
                return ReturnFor(method, null);

            if (Is(method, "GetSchema"))
                return ReturnFor(method, taskItemSchema);

            return ReturnFor(method, null);
        });

        var changeLogStore = CreateProxy<IChangeLogStore>((method, args) =>
        {
            if (Is(method, "GetCursor"))
            {
                var peerKey = args?.FirstOrDefault()?.ToString() ?? peer.ToString();
                calls.Cursors.TryGetValue(peerKey, out var cursor);
                return ReturnFor(method, cursor);
            }

            if (Is(method, "SetCursor"))
            {
                var peerKey = args?.FirstOrDefault()?.ToString() ?? peer.ToString();
                var cursor = args?.OfType<SyncCursor>().FirstOrDefault();
                calls.Cursors[peerKey] = cursor;
                return ReturnFor(method, null);
            }

            if (Is(method, "HasApplied"))
                return ReturnFor(method, calls.AppliedBatches.Contains(calls.BatchId));

            if (Is(method, "Mark") || Is(method, "Save"))
            {
                calls.AppliedBatches.Add(calls.BatchId);
                return ReturnFor(method, null);
            }

            if (Is(method, "GetChangesSince"))
                return ReturnFor(method, Array.Empty<ChangeBatch>());

            return ReturnFor(method, null);
        });

        var adapter = CreateProxy<IEntityAdapter<SyncEntity>>((method, args) =>
        {
            if (Is(method, "GetById"))
                return ReturnFor(method, null);

            if (Is(method, "Add"))
            {
                calls.AddCalls++;
                return ReturnFor(method, null);
            }

            if (Is(method, "Update"))
            {
                calls.UpdateCalls++;
                return ReturnFor(method, null);
            }

            if (Is(method, "Delete"))
            {
                calls.DeleteCalls++;
                return ReturnFor(method, null);
            }

            return ReturnFor(method, null);
        });

        var resolver = CreateProxy<IConflictResolver<SyncEntity>>((method, args) =>
        {
            if (Is(method, "Resolve"))
            {
                var incoming = args?.OfType<SyncEntity>().LastOrDefault();
                return ReturnFor(method, incoming);
            }

            return ReturnFor(method, null);
        });

        var schemaManager = CreateProxy<ISchemaManager>((method, args) =>
        {
            if (method.ReturnType == typeof(SchemaDefinition) && Is(method, "Get"))
                return ReturnFor(method, taskItemSchema);

            if (method.ReturnType == typeof(bool) && Is(method, "Try"))
                return ReturnFor(method, true);

            if (Is(method, "Register"))
                return ReturnFor(method, null);

            return ReturnFor(method, null);
        });

        var dynamicMapper = CreateProxy<IDynamicEntityMapper>((method, args) =>
        {
            // Current SyncEngine implementation does not call the mapper yet.
            calls.MapperCalls++;
            return ReturnFor(method, null);
        });

        var engine = CreateSyncEngine(
            changeLogStore,
            adapter,
            resolver,
            transport,
            "agent-2",
            schemaManager,
            dynamicMapper);

        var applied = await InvokePullAndApplyAsync(engine, peer);

        applied.Should().BeGreaterThanOrEqualTo(1);
        calls.PullCalls.Should().Be(1);
        (calls.AddCalls + calls.UpdateCalls + calls.DeleteCalls).Should().BeGreaterThan(0);
        calls.AppliedBatches.Should().Contain(batchId);
        calls.Cursors.Should().ContainKey(peer.ToString());

        // The current SyncEngine does not yet route the batch through IDynamicEntityMapper.
        calls.MapperCalls.Should().Be(0);
    }

    private static object CreateSyncEngine(
        IChangeLogStore changeLogStore,
        IEntityAdapter<SyncEntity> adapter,
        IConflictResolver<SyncEntity> resolver,
        ISyncTransport transport,
        string agentId,
        ISchemaManager schemaManager,
        IDynamicEntityMapper dynamicMapper)
    {
        var engineType = typeof(SyncEngine<>).MakeGenericType(typeof(SyncEntity));

        foreach (var ctor in engineType.GetConstructors(BindingFlags.Public | BindingFlags.Instance)
                                       .OrderByDescending(c => c.GetParameters().Length))
        {
            var parameters = ctor.GetParameters();
            var args = new object?[parameters.Length];

            for (var i = 0; i < parameters.Length; i++)
            {
                var p = parameters[i].ParameterType;

                if (p == typeof(IChangeLogStore))
                    args[i] = changeLogStore;
                else if (p == typeof(ISyncTransport))
                    args[i] = transport;
                else if (p == typeof(ISchemaManager))
                    args[i] = schemaManager;
                else if (p == typeof(IDynamicEntityMapper))
                    args[i] = dynamicMapper;
                else if (p == typeof(string))
                    args[i] = agentId;
                else if (p == typeof(CancellationToken))
                    args[i] = CancellationToken.None;
                else if (p.IsGenericType && p.GetGenericTypeDefinition() == typeof(IEntityAdapter<>))
                    args[i] = adapter;
                else if (p.IsGenericType && p.GetGenericTypeDefinition() == typeof(IConflictResolver<>))
                    args[i] = resolver;
                else if (p.IsValueType)
                    args[i] = Activator.CreateInstance(p);
                else
                    args[i] = null;
            }

            try
            {
                return ctor.Invoke(args!);
            }
            catch
            {
                // try next constructor
            }
        }

        throw new MissingMethodException($"No usable constructor found for {engineType.Name}.");
    }

    private static async Task<int> InvokePullAndApplyAsync(object engine, Uri peer)
    {
        var method = engine.GetType()
            .GetMethods(BindingFlags.Instance | BindingFlags.Public)
            .FirstOrDefault(m => m.Name == "PullAndApplyAsync");

        method.Should().NotBeNull("SyncEngine must expose PullAndApplyAsync");

        var parameters = method!.GetParameters();
        object?[] args =
            parameters.Length switch
            {
                1 => new object?[] { peer },
                2 when parameters[1].ParameterType == typeof(CancellationToken) => new object?[] { peer, CancellationToken.None },
                _ => throw new MissingMethodException($"Unsupported PullAndApplyAsync signature on {engine.GetType().Name}.")
            };

        var result = method.Invoke(engine, args);

        if (result is Task<int> intTask)
            return await intTask;

        if (result is Task task)
        {
            await task;
            var resultProp = task.GetType().GetProperty("Result", BindingFlags.Instance | BindingFlags.Public);
            if (resultProp?.GetValue(task) is int value)
                return value;
        }

        if (result is int direct)
            return direct;

        throw new InvalidOperationException("PullAndApplyAsync returned an unsupported result type.");
    }

    private static T CreateProxy<T>(Func<MethodInfo, object?[]?, object?> handler) where T : class
    {
        var proxy = DispatchProxy.Create<T, DispatchProxyShim>();
        ((DispatchProxyShim)(object)proxy).Handler = handler;
        return proxy;
    }

    private static bool Is(MethodInfo method, string token) =>
        method.Name.Contains(token, StringComparison.OrdinalIgnoreCase);

    private static object? ReturnFor(MethodInfo method, object? value)
    {
        var returnType = method.ReturnType;

        if (returnType == typeof(void))
            return null;

        if (returnType == typeof(Task))
            return Task.CompletedTask;

        if (returnType.IsGenericType && returnType.GetGenericTypeDefinition() == typeof(Task<>))
        {
            var genericArg = returnType.GetGenericArguments()[0];
            var fromResult = typeof(Task)
                .GetMethods(BindingFlags.Public | BindingFlags.Static)
                .Single(m => m.Name == "FromResult")
                .MakeGenericMethod(genericArg);

            if (value is null && genericArg.IsValueType)
                value = Activator.CreateInstance(genericArg);

            return fromResult.Invoke(null, new[] { value });
        }

        if (returnType.IsValueType)
            return value ?? Activator.CreateInstance(returnType);

        return value;
    }

    private class DispatchProxyShim : DispatchProxy
    {
        public Func<MethodInfo, object?[]?, object?>? Handler { get; set; }

        protected override object? Invoke(MethodInfo targetMethod, object?[]? args)
            => Handler?.Invoke(targetMethod, args);
    }

    private sealed class CallState
    {
        public CallState(Guid batchId) => BatchId = batchId;

        public Guid BatchId { get; }
        public int PullCalls { get; set; }
        public int MapperCalls { get; set; }
        public int AddCalls { get; set; }
        public int UpdateCalls { get; set; }
        public int DeleteCalls { get; set; }
        public HashSet<Guid> AppliedBatches { get; } = new();
        public Dictionary<string, SyncCursor?> Cursors { get; } = new();
    }
}