using System;
using System.Text.Json;
using SyncFlow.Core.Models;
using Xunit;

namespace SyncFlow.Core.Tests
{
    public class SyncCursorTests
    {
        [Fact]
        public void NewCursor_HasExpectedDefaultValues()
        {
            var cursor = new SyncCursor();

            Assert.Equal(default, cursor.LastSyncTime);
            Assert.Equal(0L, cursor.LastVersion);
            Assert.Null(cursor.LastOperationId);
        }

        [Fact]
        public void Properties_CanBeSet_AndReadBack()
        {
            var expectedTime = new DateTime(2026, 4, 3, 10, 30, 0, DateTimeKind.Utc);
            var expectedVersion = 42L;
            var expectedOperationId = Guid.NewGuid();

            var cursor = new SyncCursor
            {
                LastSyncTime = expectedTime,
                LastVersion = expectedVersion,
                LastOperationId = expectedOperationId
            };

            Assert.Equal(expectedTime, cursor.LastSyncTime);
            Assert.Equal(expectedVersion, cursor.LastVersion);
            Assert.Equal(expectedOperationId, cursor.LastOperationId);
        }

        [Fact]
        public void LastOperationId_CanBeSetToNull()
        {
            var cursor = new SyncCursor
            {
                LastOperationId = Guid.NewGuid()
            };

            cursor.LastOperationId = null;

            Assert.Null(cursor.LastOperationId);
        }

        [Fact]
        public void JsonRoundTrip_PreservesValues()
        {
            var source = new SyncCursor
            {
                LastSyncTime = new DateTime(2026, 4, 3, 12, 0, 0, DateTimeKind.Utc),
                LastVersion = 100,
                LastOperationId = Guid.NewGuid()
            };

            var json = JsonSerializer.Serialize(source);
            var restored = JsonSerializer.Deserialize<SyncCursor>(json);

            Assert.NotNull(restored);
            Assert.Equal(source.LastSyncTime, restored!.LastSyncTime);
            Assert.Equal(source.LastVersion, restored.LastVersion);
            Assert.Equal(source.LastOperationId, restored.LastOperationId);
        }
    }
}