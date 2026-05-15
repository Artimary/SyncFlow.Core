using NotesApi.Models;
using SyncFlow.Core.Abstractions;

namespace NotesApi.Services;

public interface INoteService
{
    Task<Note> CreateNoteAsync(string title, string content);
    Task<Note?> GetNoteAsync(Guid id);
    Task<IEnumerable<Note>> GetAllNotesAsync();
    Task<Note?> UpdateNoteAsync(Guid id, string title, string content);
    Task<bool> DeleteNoteAsync(Guid id);
}

public sealed class NoteService : INoteService
{
    private readonly ISyncCommandRepository<Note> _commandRepository;
    private readonly ISyncReadRepository<Note> _readRepository;

    public NoteService(
        ISyncCommandRepository<Note> commandRepository,
        ISyncReadRepository<Note> readRepository)
    {
        _commandRepository = commandRepository;
        _readRepository = readRepository;
    }

    public async Task<Note> CreateNoteAsync(string title, string content)
    {
        var now = DateTime.UtcNow;

        var note = new Note
        {
            Id = Guid.NewGuid(),
            Title = title,
            Content = content,
            CreatedAt = now,
            UpdatedAt = now
        };

        await _commandRepository.AddAsync(note);
        return note;
    }

    public Task<Note?> GetNoteAsync(Guid id)
        => _readRepository.GetByIdAsync(id);

    public Task<IEnumerable<Note>> GetAllNotesAsync()
        => _readRepository.GetAllAsync();

    public async Task<Note?> UpdateNoteAsync(Guid id, string title, string content)
    {
        var note = await _readRepository.GetByIdAsync(id);
        if (note is null)
            return null;

        note.Title = title;
        note.Content = content;
        note.UpdatedAt = DateTime.UtcNow;

        await _commandRepository.UpdateAsync(note);
        return note;
    }

    public async Task<bool> DeleteNoteAsync(Guid id)
    {
        var note = await _readRepository.GetByIdAsync(id);
        if (note is null)
            return false;

        await _commandRepository.DeleteAsync(id);
        return true;
    }
}