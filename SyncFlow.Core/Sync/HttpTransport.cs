using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using System;
using System.Net.Http;
using System.Net.Http.Json;
using System.Threading;
using System.Threading.Tasks;

namespace SyncFlow.Core.Sync
{
    public class HttpTransport : ISyncTransport
    {
        private readonly HttpClient _http;

        public HttpTransport(HttpClient httpClient)
        {
            _http = httpClient;
        }

        public async Task<ChangeBatch?> PullAsync(Uri peerBaseUri, DateTime? since, CancellationToken ct = default)
        {
            var url = new Uri(peerBaseUri, $"/api/sync/changes?since={(since?.ToString("O") ?? "")}");
            return await _http.GetFromJsonAsync<ChangeBatch>(url, ct);
        }

        public async Task<bool> PushAsync(Uri peerBaseUri, ChangeBatch batch, CancellationToken ct = default)
        {
            var url = new Uri(peerBaseUri, "/api/sync/apply");
            var resp = await _http.PostAsJsonAsync(url, batch, ct);
            return resp.IsSuccessStatusCode;
        }
    }
}