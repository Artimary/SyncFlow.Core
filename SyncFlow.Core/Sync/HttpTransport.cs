using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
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

        public async Task<ChangeBatch?> PullAsync(
            Uri peerBaseUri,
            DateTime? since,
            int? limit = null,
            CancellationToken ct = default)
        {
            var safeLimit = limit is > 0 ? limit.Value : 1000;
            var query = new List<string> { $"limit={safeLimit.ToString(System.Globalization.CultureInfo.InvariantCulture)}" };
            if (since.HasValue)
                query.Add($"since={Uri.EscapeDataString(since.Value.ToUniversalTime().ToString("O"))}");
            var url = new UriBuilder(new Uri(peerBaseUri, "/api/sync/changes"))
            {
                Query = string.Join("&", query)
            }.Uri;

            try
            {
                Console.WriteLine($"HttpTransport.PullAsync: GET {url}");
                using var resp = await _http.GetAsync(url, ct);
                var body = await resp.Content.ReadAsStringAsync(ct);
                Console.WriteLine($"HttpTransport.PullAsync: GET {url} Status={(int)resp.StatusCode} BodyLen={body?.Length ?? 0}");
                if (!resp.IsSuccessStatusCode) return null;
                
                var batch = JsonSerializer.Deserialize<ChangeBatch>(body, new JsonSerializerOptions 
                { 
                    PropertyNameCaseInsensitive = true 
                });
                
                if (batch != null && batch.Changes != null)
                    Console.WriteLine($"HttpTransport.PullAsync: Received BatchId={batch.Id} Changes={batch.Changes.Count}");
                    
                return batch;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"HttpTransport.PullAsync: error contacting {peerBaseUri}: {ex}");
                return null;
            }
        }

        public async Task<ChangeBatch?> PullAsyncWithOperationId(
            Uri peerBaseUri,
            DateTime? since,
            Guid? operationId = null,
            int? limit = null,
            CancellationToken ct = default)
        {
            var safeLimit = limit is > 0 ? limit.Value : 1000;
            var query = new List<string> { $"limit={safeLimit.ToString(System.Globalization.CultureInfo.InvariantCulture)}" };

            if (since.HasValue)
                query.Add($"since={Uri.EscapeDataString(since.Value.ToUniversalTime().ToString("O"))}");

            if (operationId.HasValue && operationId.Value != Guid.Empty)
                query.Add($"operationId={Uri.EscapeDataString(operationId.Value.ToString())}");

            var url = new UriBuilder(new Uri(peerBaseUri, "/api/sync/changes"))
            {
                Query = string.Join("&", query)
            }.Uri;

            return await _http.GetFromJsonAsync<ChangeBatch>(url, ct);
        }

        public async Task<bool> PushAsync(Uri peerBaseUri, ChangeBatch batch, CancellationToken ct = default)
        {
            var url = new Uri(peerBaseUri, "/api/sync/apply");
            try
            {
                Console.WriteLine($"HttpTransport.PushAsync: POST {url} BatchId={batch.Id} Changes={batch.Changes.Count}");

                using var resp = await _http.PostAsJsonAsync(url, batch, ct);

                var respBody = await resp.Content.ReadAsStringAsync(ct);
                Console.WriteLine($"HttpTransport.PushAsync: Response Status={(int)resp.StatusCode}");
                Console.WriteLine($"HttpTransport.PushAsync: Response Body={respBody}");

                if (!resp.IsSuccessStatusCode)
                {
                    var logDir = Path.Combine(Path.GetTempPath(), "syncflow-failed-payloads");
                    Directory.CreateDirectory(logDir);
                    var errFile = Path.Combine(logDir, $"{DateTime.UtcNow:yyyyMMddHHmmss}_{batch.Id}_response_error.txt");
                    File.WriteAllText(errFile, $"Status={(int)resp.StatusCode}\nHeaders={string.Join("; ", resp.Headers)}\nBody={respBody}");
                    Console.WriteLine($"HttpTransport.PushAsync: Error saved to {errFile}");
                    return false;
                }

                if (string.IsNullOrWhiteSpace(respBody))
                {
                    Console.WriteLine($"HttpTransport.PushAsync: ERROR - Empty response body from {url}");
                    return false;
                }

                // ✅ Parse with case-insensitive option
                SyncApplyResponse? body = null;
                try
                {
                    body = JsonSerializer.Deserialize<SyncApplyResponse>(respBody, new JsonSerializerOptions 
                    { 
                        PropertyNameCaseInsensitive = true 
                    });
                }
                catch (JsonException jex)
                {
                    Console.WriteLine($"HttpTransport.PushAsync: JSON parse error: {jex.Message}");
                    Console.WriteLine($"HttpTransport.PushAsync: Raw body was: {respBody}");
                    return false;
                }

                if (body is null)
                {
                    Console.WriteLine($"HttpTransport.PushAsync: ERROR - Deserialized to null (check JSON structure)");
                    return false;
                }

                // ✅ Log parsed values
                Console.WriteLine($"HttpTransport.PushAsync: Parsed response: Applied={body.Applied}, Total={body.Total}, AlreadyApplied={body.AlreadyApplied}");
                Console.WriteLine($"HttpTransport.PushAsync: peer={peerBaseUri} BatchId={batch.Id} → Applied={body.Applied}/{body.Total}, AlreadyApplied={body.AlreadyApplied}");

                var success = body.Applied > 0 || body.AlreadyApplied;
                if (!success)
                {
                    Console.WriteLine($"HttpTransport.PushAsync: WARNING - Applied=0 AND AlreadyApplied=false. This indicates a failed apply on peer.");
                }

                return success;
            }
            catch (HttpRequestException hex)
            {
                Console.WriteLine($"HttpTransport.PushAsync: HTTP error: {hex.Message}");
                try
                {
                    var logDir = Path.Combine(Path.GetTempPath(), "syncflow-failed-payloads");
                    Directory.CreateDirectory(logDir);
                    File.WriteAllText(Path.Combine(logDir, $"{DateTime.UtcNow:yyyyMMddHHmmss}_{batch.Id}_http_error.txt"), hex.ToString());
                }
                catch { }
                return false;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"HttpTransport.PushAsync: Unexpected error: {ex.GetType().Name}: {ex.Message}");
                try
                {
                    var logDir = Path.Combine(Path.GetTempPath(), "syncflow-failed-payloads");
                    Directory.CreateDirectory(logDir);
                    File.WriteAllText(Path.Combine(logDir, $"{DateTime.UtcNow:yyyyMMddHHmmss}_{batch.Id}_exception.txt"), ex.ToString());
                }
                catch { }
                return false;
            }
        }

        public async Task<SchemaDefinition?> GetSchemaAsync(
            Uri peer,
            string typeName,
            int version,
            CancellationToken ct = default)
        {
            var url = new Uri(
                peer,
                $"/api/sync/schema?typeName={Uri.EscapeDataString(typeName)}&version={version}");

            using var resp = await _http.GetAsync(url, ct);

            if (resp.StatusCode == HttpStatusCode.NotFound)
                return null;

            resp.EnsureSuccessStatusCode();
            return await resp.Content.ReadFromJsonAsync<SchemaDefinition>(cancellationToken: ct);
        }
        
        private sealed class SyncApplyResponse
        {
            [JsonPropertyName("applied")]
            public int Applied { get; set; }
            
            [JsonPropertyName("total")]
            public int Total { get; set; }
            
            [JsonPropertyName("alreadyApplied")]
            public bool AlreadyApplied { get; set; }
        }
    }
}