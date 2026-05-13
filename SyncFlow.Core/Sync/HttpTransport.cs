using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Json;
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
                Console.WriteLine($"HttpTransport.PullAsync: Response Body={body}");

                if (!resp.IsSuccessStatusCode || string.IsNullOrWhiteSpace(body))
                    return null;

                var batch = JsonSerializer.Deserialize<ChangeBatch>(
                    body,
                    new JsonSerializerOptions { PropertyNameCaseInsensitive = true });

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

            using var resp = await _http.GetAsync(url, ct);
            var body = await resp.Content.ReadAsStringAsync(ct);

            Console.WriteLine($"HttpTransport.PullAsyncWithOperationId: GET {url} Status={(int)resp.StatusCode} BodyLen={body?.Length ?? 0}");
            Console.WriteLine($"HttpTransport.PullAsyncWithOperationId: Response Body={body}");

            if (!resp.IsSuccessStatusCode || string.IsNullOrWhiteSpace(body))
                return null;

            return JsonSerializer.Deserialize<ChangeBatch>(
                body,
                new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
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
                    SaveFailureArtifacts(batch, respBody, $"Status={(int)resp.StatusCode}\nHeaders={string.Join("; ", resp.Headers)}");
                    return false;
                }

                if (string.IsNullOrWhiteSpace(respBody))
                {
                    Console.WriteLine($"HttpTransport.PushAsync: ERROR - Empty response body from {url}");
                    SaveFailureArtifacts(batch, respBody, "Empty response body");
                    return false;
                }

                SyncApplyResponse? body;
                try
                {
                    body = JsonSerializer.Deserialize<SyncApplyResponse>(
                        respBody,
                        new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
                }
                catch (JsonException jex)
                {
                    Console.WriteLine($"HttpTransport.PushAsync: JSON parse error: {jex.Message}");
                    SaveFailureArtifacts(batch, respBody, $"JSON parse error: {jex.Message}");
                    return false;
                }

                if (body is null)
                {
                    Console.WriteLine("HttpTransport.PushAsync: ERROR - Deserialized to null.");
                    SaveFailureArtifacts(batch, respBody, "Deserialized to null");
                    return false;
                }

                Console.WriteLine(
                    $"HttpTransport.PushAsync: Parsed response: Applied={body.Applied}, Total={body.Total}, AlreadyApplied={body.AlreadyApplied}");

                var success = body.AlreadyApplied || body.Applied > 0;
                if (!success)
                {
                    Console.WriteLine("HttpTransport.PushAsync: WARNING - Applied=0 and AlreadyApplied=false.");
                    SaveFailureArtifacts(batch, respBody, $"Applied={body.Applied}; Total={body.Total}; AlreadyApplied={body.AlreadyApplied}");
                }

                return success;
            }
            catch (HttpRequestException hex)
            {
                Console.WriteLine($"HttpTransport.PushAsync: HTTP error: {hex.Message}");
                SaveFailureArtifacts(batch, hex.ToString(), "HTTP error");
                return false;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"HttpTransport.PushAsync: Unexpected error: {ex.GetType().Name}: {ex.Message}");
                SaveFailureArtifacts(batch, ex.ToString(), "Unexpected error");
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

        private static void SaveFailureArtifacts(ChangeBatch batch, string content, string reason)
        {
            try
            {
                var logDir = Path.Combine(Path.GetTempPath(), "syncflow-failed-payloads");
                Directory.CreateDirectory(logDir);

                var timestamp = DateTime.UtcNow.ToString("yyyyMMddHHmmss");
                var reqFile = Path.Combine(logDir, $"{timestamp}_{batch.Id}_payload.json");
                var respFile = Path.Combine(logDir, $"{timestamp}_{batch.Id}_response.txt");

                var reqJson = JsonSerializer.Serialize(batch, new JsonSerializerOptions { WriteIndented = true });
                File.WriteAllText(reqFile, reqJson);
                File.WriteAllText(respFile, $"{reason}{Environment.NewLine}{content}");

                Console.WriteLine($"HttpTransport: Saved failure artifacts to {reqFile} and {respFile}");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"HttpTransport: Failed to save artifacts: {ex.Message}");
            }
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