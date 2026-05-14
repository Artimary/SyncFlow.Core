using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Tests;

internal static class TestPayloads
{
    public static byte[] Utf8(string json) => Encoding.UTF8.GetBytes(json);

    public static byte[] Utf8<T>(T value) => JsonSerializer.SerializeToUtf8Bytes(value);

    public static string Text(SyncEntity entity) => Encoding.UTF8.GetString(entity.PayloadUtf8);

    public static JsonObject Object(SyncEntity entity)
        => JsonNode.Parse(entity.PayloadUtf8)!.AsObject();
}