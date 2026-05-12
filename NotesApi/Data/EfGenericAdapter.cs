using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.EntityFrameworkCore;
using NotesApi.Models;
using SyncFlow.Core.Abstractions;

namespace NotesApi.Data;

public sealed class EfGenericAdapter<T> : IEntityAdapter<T> where T : class
{
    private readonly AppDbContext _db;

    public EfGenericAdapter(AppDbContext db)
    {
        _db = db;
    }

    public Task<T?> GetByIdAsync(Guid id) => GetByIdAsync(id, default);

    public async Task<T?> GetByIdAsync(Guid id, CancellationToken ct = default)
    {
        return await _db.Set<T>()
            .AsNoTracking()
            .FirstOrDefaultAsync(e => EF.Property<Guid>(e, "Id") == id, ct);
    }

    public Task<IEnumerable<T>> GetAllAsync() => GetAllAsync(default);

    public async Task<IEnumerable<T>> GetAllAsync(CancellationToken ct = default)
    {
        return await _db.Set<T>()
            .AsNoTracking()
            .ToListAsync(ct);
    }

    public Task<long> GetLastVersionAsync(Guid id) => GetLastVersionAsync(id, default);

    public async Task<long> GetLastVersionAsync(Guid id, CancellationToken ct = default)
    {
        if (typeof(T) == typeof(Note))
        {
            var lastVersion = await _db.Set<NoteVersion>()
                .Where(v => v.NoteId == id)
                .Select(v => (long?)v.CreatedAt.Ticks)
                .MaxAsync(ct);

            return lastVersion ?? 0L;
        }

        var entity = await _db.Set<T>().FindAsync(new object?[] { id }, ct);
        if (entity is null)
            return 0L;

        var updatedAtProp = typeof(T).GetProperty("UpdatedAt");
        if (updatedAtProp?.PropertyType == typeof(DateTime))
        {
            var updatedAt = (DateTime)(updatedAtProp.GetValue(entity) ?? default(DateTime));
            return updatedAt == default ? 0L : updatedAt.Ticks;
        }

        return 0L;
    }

    public Task AddAsync(T entity) => AddAsync(entity, default);

    public async Task AddAsync(T entity, CancellationToken ct = default)
    {
        _db.Set<T>().Add(entity);
        await _db.SaveChangesAsync(ct);
    }

    public Task UpdateAsync(T entity) => UpdateAsync(entity, default);

    public async Task UpdateAsync(T entity, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entity);

        var idProp = typeof(T).GetProperty("Id")
            ?? throw new InvalidOperationException($"{typeof(T).Name} must have an Id property.");

        if (idProp.PropertyType != typeof(Guid))
            throw new InvalidOperationException($"{typeof(T).Name}.Id must be Guid.");

        var id = (Guid)(idProp.GetValue(entity) ?? Guid.Empty);
        if (id == Guid.Empty)
            throw new InvalidOperationException($"{typeof(T).Name}.Id cannot be empty.");

        var set = _db.Set<T>();
        var tracked = await set.FindAsync(new object?[] { id }, ct);

        if (tracked is null)
        {
            // Upsert fallback: if missing, insert instead of throwing.
            // Reduces races where Update is called concurrently before the row exists.
            set.Add(entity);
            await _db.SaveChangesAsync(ct);
            return;
        }

        if (!ReferenceEquals(tracked, entity))
            _db.Entry(tracked).CurrentValues.SetValues(entity);

        await _db.SaveChangesAsync(ct);
    }
    
    public Task DeleteAsync(Guid id) => DeleteAsync(id, default);

    public async Task DeleteAsync(Guid id, CancellationToken ct = default)
    {
        var set = _db.Set<T>();
        var entity = await set.FindAsync(new object?[] { id }, ct);

        if (entity is null)
            return;

        set.Remove(entity);
        await _db.SaveChangesAsync(ct);
    }
}