using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Sync;

public class HttpTransport : ISyncTransport
{
    private readonly HttpClient _http;

    public HttpTransport(HttpClient httpClient) => _http = httpClient;

    public async Task<ChangeBatch?> PullAsync(Uri peerBaseUri, DateTime? since, int? limit = null, CancellationToken ct = default)
    {
        var safeLimit = limit is > 0 ? limit.Value : 1000;
        var query = new List<string> { $"limit={safeLimit}" };
        if (since.HasValue)
            query.Add($"since={Uri.EscapeDataString(since.Value.ToUniversalTime().ToString("O"))}");

        var url = new UriBuilder(new Uri(peerBaseUri, "/api/sync/changes")) { Query = string.Join("&", query) }.Uri;

        using var resp = await _http.GetAsync(url, ct);
        if (!resp.IsSuccessStatusCode)
            return null;

        var wire = await resp.Content.ReadFromJsonAsync<ChangeBatchWire>(cancellationToken: ct);
        return wire is null ? null : ToInternal(wire);
    }

    public async Task<bool> PushAsync(Uri peerBaseUri, ChangeBatch batch, CancellationToken ct = default)
    {
        var url = new Uri(peerBaseUri, "/api/sync/apply");
        var wire = ToWire(batch);

        using var resp = await _http.PostAsJsonAsync(url, wire, ct);
        if (!resp.IsSuccessStatusCode)
            return false;

        var body = await resp.Content.ReadFromJsonAsync<SyncApplyResponse>(cancellationToken: ct);
        return body?.AlreadyApplied == true || (body?.Applied ?? 0) > 0;
    }

    public async Task<SchemaDefinition?> GetSchemaAsync(Uri peer, string typeName, int version, CancellationToken ct = default)
    {
        var url = new Uri(peer, $"/api/sync/schema?typeName={Uri.EscapeDataString(typeName)}&version={version}");

        using var resp = await _http.GetAsync(url, ct);
        if (resp.StatusCode == HttpStatusCode.NotFound)
            return null;

        resp.EnsureSuccessStatusCode();
        return await resp.Content.ReadFromJsonAsync<SchemaDefinition>(cancellationToken: ct);
    }

    private static ChangeBatchWire ToWire(ChangeBatch batch) => new()
    {
        Id = batch.Id,
        Timestamp = batch.Timestamp,
        Changes = batch.Changes.Select(e => new SyncEntityWire
        {
            Id = e.Id,
            TypeName = e.TypeName,
            SchemaVersion = e.SchemaVersion,
            Payload = System.Text.Encoding.UTF8.GetString(e.PayloadUtf8),
            UpdatedAt = e.UpdatedAt,
            IsDeleted = e.IsDeleted
        }).ToList()
    };

    private static ChangeBatch ToInternal(ChangeBatchWire batch) => new()
    {
        Id = batch.Id,
        Timestamp = batch.Timestamp,
        Changes = batch.Changes.Select(e => new SyncEntity
        {
            Id = e.Id,
            TypeName = e.TypeName,
            SchemaVersion = e.SchemaVersion,
            PayloadUtf8 = System.Text.Encoding.UTF8.GetBytes(e.Payload ?? "{}"),
            UpdatedAt = e.UpdatedAt,
            IsDeleted = e.IsDeleted
        }).ToList()
    };

    private sealed class SyncApplyResponse
    {
        public int Applied { get; set; }
        public int Total { get; set; }
        public bool AlreadyApplied { get; set; }
    }
}