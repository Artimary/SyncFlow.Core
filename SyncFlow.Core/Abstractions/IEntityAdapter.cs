using SyncFlow.Core.Models;
using System.Collections.Generic;
using System.Threading.Tasks;
using System;

namespace SyncFlow.Core.Abstractions
{
    // Интерфейс компонента "B. Провайдер доступа к данным" из отчета
    public interface IEntityAdapter<T> where T : SyncEntity
    {
        Task<T?> GetByIdAsync(Guid id);
        Task<IEnumerable<T>> GetAllAsync();

        // Методы для применения входящих изменений
        Task AddAsync(T entity);
        Task UpdateAsync(T entity);
        Task DeleteAsync(Guid id);

        // Метод для получения "внутренней" версии (для разрешения конфликтов)
        Task<long> GetLastVersionAsync(Guid id);
    }
}