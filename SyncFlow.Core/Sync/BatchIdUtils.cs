using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using SyncFlow.Core.Models;

namespace SyncFlow.Core.Sync
{
    public static class BatchIdUtils
    {
        /// <summary>
        /// Computes a deterministic Guid batch ID using fast FNV-1a + SplitMix64 hashing.
        /// </summary>
        public static Guid ComputeDeterministicBatchId(IReadOnlyCollection<SyncEntity> changes, DateTime timestamp)
        {
            if (changes == null || changes.Count == 0) return Guid.Empty;

            var canonical = string.Join(
                "\n",
                changes
                    .OrderBy(c => c.UpdatedAt)
                    .ThenBy(c => c.Id)
                    .Select(c =>
                        $"{c.Id}|{c.TypeName}|{c.SchemaVersion}|{c.UpdatedAt.ToUniversalTime().Ticks}|{c.IsDeleted}|{Convert.ToHexString(c.PayloadUtf8)}"));

            var aggregate = $"{timestamp.ToUniversalTime().Ticks}\n{canonical}";
            var data = Encoding.UTF8.GetBytes(aggregate);

            ulong h1 = FnV1a64(data);
            ulong h2 = SplitMix64(h1);

            var bytes = new byte[16];
            Array.Copy(BitConverter.GetBytes(h1), 0, bytes, 0, 8);
            Array.Copy(BitConverter.GetBytes(h2), 0, bytes, 8, 8);

            return new Guid(bytes);
        }

        private static ulong FnV1a64(byte[] data)
        {
            const ulong offset = 14695981039346656037UL;
            const ulong prime = 1099511628211UL;
            ulong hash = offset;
            foreach (var b in data)
            {
                hash ^= b;
                hash *= prime;
            }
            return hash;
        }

        private static ulong SplitMix64(ulong x)
        {
            x += 0x9E3779B97F4A7C15UL;
            x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9UL;
            x = (x ^ (x >> 27)) * 0x94D049BB133111EBUL;
            x = x ^ (x >> 31);
            return x;
        }
    }
}