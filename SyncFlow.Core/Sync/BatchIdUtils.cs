using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Sync
{
    public static class BatchIdUtils
    {
        /// <summary>
        /// Computes a deterministic Guid batch ID using incremental SHA256 hashing.
        /// Memory-efficient: does not build huge intermediate strings.
        /// </summary>
        public static Guid ComputeDeterministicBatchId(IReadOnlyCollection<SyncEntity> changes, DateTime timestamp)
        {
            if (changes == null || changes.Count == 0)
                return Guid.Empty;

            using var incrementalHash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);

            // Добавляем timestamp первым
            AddLong(incrementalHash, timestamp.ToUniversalTime().Ticks);

            // Сортируем изменения для детерминированности
            foreach (var change in changes.OrderBy(c => c.UpdatedAt).ThenBy(c => c.Id))
            {
                AddGuid(incrementalHash, change.Id);
                AddString(incrementalHash, change.TypeName);
                AddInt(incrementalHash, change.SchemaVersion);
                AddLong(incrementalHash, change.UpdatedAt.ToUniversalTime().Ticks);
                AddBool(incrementalHash, change.IsDeleted);
                AddBytes(incrementalHash, change.PayloadUtf8);
                AddSeparator(incrementalHash); // разделитель между изменениями
            }

            var hash = incrementalHash.GetHashAndReset();
            var guidBytes = new byte[16];
            Array.Copy(hash, guidBytes, 16);
            return new Guid(guidBytes);
        }

        private static void AddLong(IncrementalHash hash, long value)
        {
            var bytes = BitConverter.GetBytes(value);
            hash.AppendData(bytes);
        }

        private static void AddInt(IncrementalHash hash, int value)
        {
            var bytes = BitConverter.GetBytes(value);
            hash.AppendData(bytes);
        }

        private static void AddGuid(IncrementalHash hash, Guid value)
        {
            var bytes = value.ToByteArray();
            hash.AppendData(bytes);
        }

        private static void AddBool(IncrementalHash hash, bool value)
        {
            var bytes = BitConverter.GetBytes(value);
            hash.AppendData(bytes);
        }

        private static void AddString(IncrementalHash hash, string? str)
        {
            if (string.IsNullOrEmpty(str))
            {
                hash.AppendData(Array.Empty<byte>());
                return;
            }
            var bytes = Encoding.UTF8.GetBytes(str);
            hash.AppendData(bytes);
        }

        private static void AddBytes(IncrementalHash hash, byte[] bytes)
        {
            hash.AppendData(bytes);
        }

        private static void AddSeparator(IncrementalHash hash)
        {
            // Добавляем уникальный разделитель, чтобы избежать коллизий
            hash.AppendData(new byte[] { 0xFF, 0xFE, 0xFD });
        }
    }
}