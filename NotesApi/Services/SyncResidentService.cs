using NotesApi.Models;
using SyncFlow.Core.Abstractions;

namespace NotesApi.Services;

public sealed class SyncResidentService : IResidentService
{
    private readonly ISyncCommandRepository<Resident> _commandRepository;
    private readonly ISyncReadRepository<Resident> _readRepository;

    public SyncResidentService(
        ISyncCommandRepository<Resident> commandRepository,
        ISyncReadRepository<Resident> readRepository)
    {
        _commandRepository = commandRepository;
        _readRepository = readRepository;
    }

    public async Task<Resident> CreateResidentAsync(string fullName, string address, CancellationToken ct = default)
        => await UpsertResidentAsync(new Resident
        {
            Id = Guid.NewGuid(),
            FullName = fullName,
            Address = address
        }, ct);

    public Task<Resident?> GetResidentAsync(Guid id, CancellationToken ct = default)
        => _readRepository.GetByIdAsync(id, ct);

    public Task<IEnumerable<Resident>> GetAllResidentsAsync(CancellationToken ct = default)
        => _readRepository.GetAllAsync(ct);

    public async Task<Resident> UpsertResidentAsync(Resident resident, CancellationToken ct = default)
    {
        if (resident.Id == Guid.Empty)
            resident.Id = Guid.NewGuid();

        var existing = await _readRepository.GetByIdAsync(resident.Id, ct);
        if (existing is null)
            await _commandRepository.AddAsync(resident, ct);
        else
            await _commandRepository.UpdateAsync(resident, ct);

        return resident;
    }

    public async Task<int> BulkInsertAsync(IReadOnlyCollection<Resident> residents, CancellationToken ct = default)
    {
        var inserted = 0;

        foreach (var resident in residents)
        {
            if (resident.Id == Guid.Empty)
                resident.Id = Guid.NewGuid();

            var existing = await _readRepository.GetByIdAsync(resident.Id, ct);
            if (existing is null)
                await _commandRepository.AddAsync(resident, ct);
            else
                await _commandRepository.UpdateAsync(resident, ct);

            inserted++;
        }

        return inserted;
    }

    public async Task<bool> DeleteResidentAsync(Guid id, CancellationToken ct = default)
    {
        var existing = await _readRepository.GetByIdAsync(id, ct);
        if (existing is null)
            return false;

        await _commandRepository.DeleteAsync(id, ct);
        return true;
    }

    public async Task<long> CountAsync(CancellationToken ct = default)
        => (await _readRepository.GetAllAsync(ct)).LongCount();
}