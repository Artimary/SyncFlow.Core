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
            var tracked = _context.ChangeTracker.Entries<T>()
                .FirstOrDefault(e => e.Entity.Id == entity.Id);

            if (tracked != null)
            {
                _context.Entry(tracked.Entity).State = EntityState.Detached;
            }

            _context.Attach(entity);
            _context.Entry(entity).State = EntityState.Modified;

            await _context.SaveChangesAsync();
        }

        public async Task DeleteAsync(Guid id)
        {
            var entity = await _dbSet.AsNoTracking().FirstOrDefaultAsync(e => e.Id == id);
            if (entity != null)
            {
                entity.IsDeleted = true;
                entity.Version++;
                entity.LastModified = DateTime.UtcNow;
                await UpdateAsync(entity);
            }
        }

        public async Task<long> GetLastVersionAsync(Guid id)
        {
            var entity = await _dbSet.AsNoTracking().FirstOrDefaultAsync(e => e.Id == id);
            return entity?.Version ?? 0;
        }
    }
}