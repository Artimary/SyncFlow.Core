using Microsoft.EntityFrameworkCore;
using NotesApi.Data;
using NotesApi.Models;

namespace NotesApi.Services;

public interface IResidentService
{
    Task<Resident> CreateResidentAsync(string fullName, string address, CancellationToken ct = default);
    Task<Resident?> GetResidentAsync(Guid id, CancellationToken ct = default);
    Task<IEnumerable<Resident>> GetAllResidentsAsync(CancellationToken ct = default);
    Task<Resident> UpsertResidentAsync(Resident resident, CancellationToken ct = default);
    Task<int> BulkInsertAsync(IReadOnlyCollection<Resident> residents, CancellationToken ct = default);
    Task<bool> DeleteResidentAsync(Guid id, CancellationToken ct = default);
    Task<long> CountAsync(CancellationToken ct = default);
}

public sealed class EfResidentService : IResidentService
{
    private readonly AppDbContext _db;

    public EfResidentService(AppDbContext db)
    {
        _db = db;
    }

    public async Task<Resident> CreateResidentAsync(string fullName, string address, CancellationToken ct = default)
        => await UpsertResidentAsync(new Resident
        {
            Id = Guid.NewGuid(),
            FullName = fullName,
            Address = address
        }, ct);

    public async Task<Resident?> GetResidentAsync(Guid id, CancellationToken ct = default)
        => await _db.Residents.FindAsync(new object?[] { id }, ct);

    public async Task<IEnumerable<Resident>> GetAllResidentsAsync(CancellationToken ct = default)
        => await _db.Residents.AsNoTracking().ToListAsync(ct);

    public async Task<Resident> UpsertResidentAsync(Resident resident, CancellationToken ct = default)
    {
        if (resident.Id == Guid.Empty)
            resident.Id = Guid.NewGuid();

        var existing = await _db.Residents.FindAsync(new object?[] { resident.Id }, ct);

        if (existing is null)
        {
            _db.Residents.Add(resident);
            await _db.SaveChangesAsync(ct);
            return resident;
        }

        existing.FullName = resident.FullName;
        existing.Address = resident.Address;

        await _db.SaveChangesAsync(ct);
        return existing;
    }

    public async Task<int> BulkInsertAsync(IReadOnlyCollection<Resident> residents, CancellationToken ct = default)
    {
        if (residents.Count == 0)
            return 0;

        foreach (var resident in residents)
        {
            if (resident.Id == Guid.Empty)
                resident.Id = Guid.NewGuid();
        }

        await _db.Residents.AddRangeAsync(residents, ct);
        await _db.SaveChangesAsync(ct);
        return residents.Count;
    }

    public async Task<bool> DeleteResidentAsync(Guid id, CancellationToken ct = default)
    {
        var resident = await _db.Residents.FindAsync(new object?[] { id }, ct);
        if (resident is null)
            return false;

        _db.Residents.Remove(resident);
        await _db.SaveChangesAsync(ct);
        return true;
    }

    public async Task<long> CountAsync(CancellationToken ct = default)
        => await _db.Residents.LongCountAsync(ct);
}
