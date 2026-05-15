// using System.Threading;
// using System.Threading.Tasks;
// using System.Collections.Generic;
// using SyncFlow.Core.Models;

// namespace SyncFlow.Core.Abstractions;


/// <summary>
/// Legacy interface. Use ISyncCommandRepository<T> and ISyncReadRepository<T>.
/// </summary>
// public interface ISyncRepository<T>
// {
//     Task AddAsync(T entity, CancellationToken ct = default);
//     Task UpdateAsync(T entity, CancellationToken ct = default);
//     Task DeleteAsync(Guid id, CancellationToken ct = default);
//     Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default);

//     // Added: enumerating all domain entities
//     Task<IEnumerable<T>> GetAllAsync(CancellationToken ct = default);

//     // Added: apply incoming transport-level SyncEntity to the domain repository
//     Task ApplyIncomingAsync(SyncEntity incoming, CancellationToken ct = default);
// }