using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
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

    // ============ Read operations ============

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

    // ============ Write operations (single entity) ============

    /// <summary>
    /// Добавить новую сущность (без проверки существования).
    /// Вызывает SaveChanges сразу.
    /// </summary>
    public Task AddAsync(T entity) => AddAsync(entity, default);

    public async Task AddAsync(T entity, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entity);

        _db.Set<T>().Add(entity);
        await _db.SaveChangesAsync(ct);
    }

    /// <summary>
    /// Обновить существующую сущность (без проверки существования).
    /// Вызывает SaveChanges сразу.
    /// </summary>
    public Task UpdateAsync(T entity) => UpdateAsync(entity, default);

    public async Task UpdateAsync(T entity, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entity);

        _db.Set<T>().Update(entity);
        await _db.SaveChangesAsync(ct);
    }

    /// <summary>
    /// Upsert: insert если не существует, update если существует.
    /// Знаем состояние заранее — не требует FindAsync.
    /// Вызывает SaveChanges сразу.
    /// </summary>
    public async Task UpsertAsync(T entity, bool exists, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entity);

        var set = _db.Set<T>();

        if (exists)
        {
            set.Update(entity);
        }
        else
        {
            set.Add(entity);
        }

        await _db.SaveChangesAsync(ct);
    }

    /// <summary>
    /// Удалить сущность без проверки существования.
    /// Вызывает SaveChanges сразу.
    /// </summary>
    public async Task DeleteAsync(Guid id, CancellationToken ct = default)
    {
        var set = _db.Set<T>();

        // Создаём stub-сущность с ID для удаления (без доп. запроса)
        var entity = Activator.CreateInstance<T>()
            ?? throw new InvalidOperationException($"Cannot create instance of {typeof(T).Name}.");

        var idProp = typeof(T).GetProperty("Id")
            ?? throw new InvalidOperationException($"{typeof(T).Name} must have an Id property.");

        if (idProp.PropertyType != typeof(Guid))
            throw new InvalidOperationException($"{typeof(T).Name}.Id must be Guid.");

        idProp.SetValue(entity, id);

        set.Attach(entity);
        set.Remove(entity);

        try
        {
            await _db.SaveChangesAsync(ct);
        }
        catch (DbUpdateConcurrencyException)
        {
            // Сущность уже была удалена — это OK
        }
    }

    /// <summary>
    /// Удалить сущность по ID (перегрузка без CancellationToken).
    /// Вызывает SaveChanges сразу.
    /// </summary>
    public Task DeleteAsync(Guid id)
    {
        return DeleteAsync(id, CancellationToken.None);
    }

    /// <summary>
    /// Удалить сущность, зная её существование заранее.
    /// Вызывает SaveChanges сразу.
    /// </summary>
    public async Task DeleteAsync(Guid id, bool exists, CancellationToken ct = default)
    {
        if (!exists)
            return;

        var set = _db.Set<T>();

        var entity = Activator.CreateInstance<T>()
            ?? throw new InvalidOperationException($"Cannot create instance of {typeof(T).Name}.");

        var idProp = typeof(T).GetProperty("Id")
            ?? throw new InvalidOperationException($"{typeof(T).Name} must have an Id property.");

        if (idProp.PropertyType != typeof(Guid))
            throw new InvalidOperationException($"{typeof(T).Name}.Id must be Guid.");

        idProp.SetValue(entity, id);

        set.Attach(entity);
        set.Remove(entity);

        await _db.SaveChangesAsync(ct);
    }
}