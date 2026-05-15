using System.Net;
using System.Net.Http.Json;
using SyncFlow.Core.Models;
using SyncFlow.Core.Sync;
using Xunit;

namespace SyncFlow.Core.Tests;

public class HttpTransportTests
{
    [Fact]
    public async Task PullAsync_ShouldCall_ChangesEndpoint_AndDeserializeBatch()
    {
        var handler = new StubHandler((req, _) =>
        {
            Assert.Equal(HttpMethod.Get, req.Method);
            Assert.Equal("/api/sync/changes", req.RequestUri!.AbsolutePath);

            var entityId = Guid.NewGuid();
            var responseBatch = new ChangeBatchWire
            {
                Id = Guid.NewGuid(),
                Timestamp = DateTime.UtcNow,
                Changes = new List<SyncEntityWire>
                {
                    new()
                    {
                        Id = entityId,
                        TypeName = "Note",
                        SchemaVersion = 1,
                        Payload = "{}",
                        UpdatedAt = DateTime.UtcNow,
                        IsDeleted = false
                    }
                }
            };

            // ✅ Явная сериализация для отладки
            var json = System.Text.Json.JsonSerializer.Serialize(responseBatch, new System.Text.Json.JsonSerializerOptions 
            { 
                WriteIndented = true 
            });
            System.Diagnostics.Debug.WriteLine($"Response JSON: {json}");

            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent(json, System.Text.Encoding.UTF8, "application/json")
            });
        });

        var http = new HttpClient(handler);
        var transport = new HttpTransport(http);

        var result = await transport.PullAsync(new Uri("http://peer1:8080"), DateTime.UtcNow.AddMinutes(-1));

        Assert.NotNull(result);
        Assert.NotNull(result!.Changes);
        
        if (result.Changes.Count == 0)
        {
            throw new Xunit.Sdk.XunitException(
                $"Expected 1 change, but got {result.Changes.Count}. " +
                $"Batch ID: {result.Id}, Timestamp: {result.Timestamp}");
        }

        Assert.Single(result.Changes);
        Assert.Equal("Note", result.Changes[0].TypeName);
    }

    [Fact]
    public async Task PushAsync_ShouldPost_ToApplyEndpoint()
    {
        var called = false;

        var handler = new StubHandler((req, _) =>
        {
            called = true;
            Assert.Equal(HttpMethod.Post, req.Method);
            Assert.Equal("/api/sync/apply", req.RequestUri!.AbsolutePath);

            // ✅ Вернуть корректный JSON с applied > 0
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = JsonContent.Create(new
                {
                    applied = 1,
                    total = 1,
                    alreadyApplied = false
                })
            });
        });

        var transport = new HttpTransport(new HttpClient(handler));

        var ok = await transport.PushAsync(new Uri("http://peer1:8080"), new ChangeBatch
        {
            Id = Guid.NewGuid(),
            Timestamp = DateTime.UtcNow,
            Changes = new List<SyncEntity>
            {
                new SyncEntity
                {
                    Id = Guid.NewGuid(),
                    TypeName = "Note",
                    SchemaVersion = 1,
                    PayloadUtf8 = TestPayloads.Utf8("{}"),
                    UpdatedAt = DateTime.UtcNow,
                    IsDeleted = false
                }
            }
        });

        Assert.True(called);
        Assert.True(ok);
    }

    [Fact]
    public async Task GetSchemaAsync_ShouldReturnNull_On404()
    {
        var handler = new StubHandler((_, _) =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound)));

        var transport = new HttpTransport(new HttpClient(handler));

        var schema = await transport.GetSchemaAsync(new Uri("http://peer1:8080"), "Note", 1);

        Assert.Null(schema);
    }

    private sealed class StubHandler : HttpMessageHandler
    {
        private readonly Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> _send;
        public StubHandler(Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> send) => _send = send;

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            _send(request, cancellationToken);
    }
}