using Microsoft.EntityFrameworkCore;
using NotesApi.Data;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace NotesApi.Services
{
    public class EfGenericAdapter<T> : IEntityAdapter<T> where T : SyncEntity
    {
        private readonly AppDbContext _context;
        private readonly DbSet<T> _dbSet;

        public EfGenericAdapter(AppDbContext context)
        {
            _context = context;
            _dbSet = context.Set<T>();
        }

        public async Task<T?> GetByIdAsync(Guid id)
        {
            return await _dbSet.AsNoTracking().FirstOrDefaultAsync(e => e.Id == id);
        }

        public async Task<IEnumerable<T>> GetAllAsync()
        {
            return await _dbSet.AsNoTracking().Where(e => !e.IsDeleted).ToListAsync();
        }

        public async Task AddAsync(T entity)
        {
            await _dbSet.AddAsync(entity);
            await _context.SaveChangesAsync();
        }

        public async Task UpdateAsync(T entity)
    {
        // В EF Core обновление record с init свойствами нужно делать через трекинг или копирование
        _context.Set<T>().Update(entity);
        await _context.SaveChangesAsync();
    }

        public async Task DeleteAsync(Guid id)
    {
        var entity = await GetByIdAsync(id);
        if (entity != null)
        {
            // Поскольку IsDeleted теперь init-only, используем hard-delete 
            // или пересоздание: var deleted = entity with { IsDeleted = true };
            _context.Set<T>().Remove(entity);
            await _context.SaveChangesAsync();
        }
    }

        public async Task<long> GetLastVersionAsync(Guid id)
    {
        var entity = await GetByIdAsync(id);
        // Version заменен на SchemaVersion
        return entity?.SchemaVersion ?? 0;
    }
    }
}