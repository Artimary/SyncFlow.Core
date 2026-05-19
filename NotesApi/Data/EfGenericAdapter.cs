using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using NotesApi.Models;
using SyncFlow.Core.Abstractions;

namespace NotesApi.Data;

public sealed class EfGenericAdapter<T> : IEntityAdapter<T>, IBatchEntityAdapter<T> where T : class
{
    private readonly AppDbContext _db;

    public EfGenericAdapter(AppDbContext db)
    {
        _db = db;
    }

    // Explicit IBatchEntityAdapter<T> implementation reusing existing cores
    async Task IBatchEntityAdapter<T>.AddRangeAsync(IEnumerable<T> entities, CancellationToken ct)
        => await AddRangeAsyncCore(entities, ct);

    async Task IBatchEntityAdapter<T>.UpdateRangeAsync(IEnumerable<T> entities, CancellationToken ct)
        => await UpdateRangeAsyncCore(entities, ct);

    async Task IBatchEntityAdapter<T>.DeleteRangeAsync(IEnumerable<Guid> ids, CancellationToken ct)
        => await DeleteRangeAsyncCore(ids, ct);

    async Task IBatchEntityAdapter<T>.SaveChangesAsync(CancellationToken ct)
        => await _db.SaveChangesAsync(ct);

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

    public Task AddAsync(T entity) => AddAsync(entity, default);

    public async Task AddAsync(T entity, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entity);

        _db.Set<T>().Add(entity);
        await _db.SaveChangesAsync(ct);
    }

    public Task AddRangeAsync(IEnumerable<T> entities, CancellationToken ct = default)
        => AddRangeAsyncCore(entities, ct);

    private async Task AddRangeAsyncCore(IEnumerable<T> entities, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entities);

        var list = entities as IList<T> ?? entities.ToList();
        if (list.Count == 0)
            return;

        await _db.Set<T>().AddRangeAsync(list, ct);
        await _db.SaveChangesAsync(ct);
    }

    public Task UpdateAsync(T entity) => UpdateAsync(entity, default);

    public async Task UpdateAsync(T entity, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entity);

        _db.Set<T>().Update(entity);
        await _db.SaveChangesAsync(ct);
    }

    public Task UpdateRangeAsync(IEnumerable<T> entities, CancellationToken ct = default)
        => UpdateRangeAsyncCore(entities, ct);

    private async Task UpdateRangeAsyncCore(IEnumerable<T> entities, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entities);

        var list = entities as IList<T> ?? entities.ToList();
        if (list.Count == 0)
            return;

        _db.Set<T>().UpdateRange(list);
        await _db.SaveChangesAsync(ct);
    }

    public async Task UpsertAsync(T entity, bool exists, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entity);

        var set = _db.Set<T>();

        if (exists)
            set.Update(entity);
        else
            set.Add(entity);

        await _db.SaveChangesAsync(ct);
    }

    public async Task RestoreAsync(Guid id, byte[] payload, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(payload);

        var entity = JsonSerializer.Deserialize<T>(payload)
            ?? throw new InvalidOperationException($"Failed to deserialize payload for {typeof(T).Name}.");

        var idProp = typeof(T).GetProperty("Id");
        if (idProp is null || idProp.PropertyType != typeof(Guid) || !idProp.CanWrite)
            throw new InvalidOperationException($"{typeof(T).Name} must have a writable Guid Id property.");

        idProp.SetValue(entity, id);

        var existing = await _db.Set<T>()
            .FirstOrDefaultAsync(e => EF.Property<Guid>(e, "Id") == id, ct);

        if (existing is null)
            _db.Set<T>().Add(entity);
        else
            _db.Entry(existing).CurrentValues.SetValues(entity);

        await _db.SaveChangesAsync(ct);
    }

    public async Task DeleteAsync(Guid id, CancellationToken ct = default)
    {
        var set = _db.Set<T>();

        var entity = CreateStubEntity(id);

        set.Attach(entity);
        set.Remove(entity);

        try
        {
            await _db.SaveChangesAsync(ct);
        }
        catch (DbUpdateConcurrencyException)
        {
            // already deleted
        }
    }

    public Task DeleteAsync(Guid id)
    {
        return DeleteAsync(id, CancellationToken.None);
    }

    public async Task DeleteAsync(Guid id, bool exists, CancellationToken ct = default)
    {
        if (!exists)
            return;

        var set = _db.Set<T>();
        var entity = CreateStubEntity(id);

        set.Attach(entity);
        set.Remove(entity);

        await _db.SaveChangesAsync(ct);
    }

    public Task DeleteRangeAsync(IEnumerable<Guid> ids, CancellationToken ct = default)
        => DeleteRangeAsyncCore(ids, ct);

    private async Task DeleteRangeAsyncCore(IEnumerable<Guid> ids, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(ids);

        var list = ids.Distinct().ToList();
        if (list.Count == 0)
            return;

        var stubs = list.Select(CreateStubEntity).ToList();

        _db.Set<T>().RemoveRange(stubs);
        await _db.SaveChangesAsync(ct);
    }

    public Task<long> GetVersionAsync(Guid id, CancellationToken ct = default)
        => GetLastVersionAsync(id, ct);

    private static T CreateStubEntity(Guid id)
    {
        var entity = Activator.CreateInstance<T>()
            ?? throw new InvalidOperationException($"Cannot create instance of {typeof(T).Name}.");

        var idProp = typeof(T).GetProperty("Id")
            ?? throw new InvalidOperationException($"{typeof(T).Name} must have an Id property.");

        if (idProp.PropertyType != typeof(Guid))
            throw new InvalidOperationException($"{typeof(T).Name}.Id must be Guid.");

        idProp.SetValue(entity, id);
        return entity;
    }

    public async Task<IEnumerable<T>> GetByIdsAsync(IEnumerable<Guid> ids, CancellationToken ct = default)
    {
        var idList = ids.Distinct().ToList();
        if (idList.Count == 0)
            return Enumerable.Empty<T>();

        return await _db.Set<T>()
            .Where(e => idList.Contains(EF.Property<Guid>(e, "Id")))
            .ToListAsync(ct);
    }
}