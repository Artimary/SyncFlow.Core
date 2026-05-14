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
            var hash = SHA256.HashData(Encoding.UTF8.GetBytes(aggregate));
            var bytes = new byte[16];
            Array.Copy(hash, bytes, 16);
            return new Guid(bytes);
        }
    }
}