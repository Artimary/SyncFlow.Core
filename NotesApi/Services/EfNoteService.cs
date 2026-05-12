using Microsoft.EntityFrameworkCore;
using NotesApi.Data;
using NotesApi.Models;

namespace NotesApi.Services;

public sealed class EfNoteService : INoteService
{
    private readonly AppDbContext _db;

    public EfNoteService(AppDbContext db)
    {
        _db = db;
    }

    public async Task<Note> CreateNoteAsync(string title, string content)
    {
        var now = DateTime.UtcNow;

        var note = new Note
        {
            Id = Guid.NewGuid(),
            Title = title ?? string.Empty,
            Content = content ?? string.Empty,
            CreatedAt = now,
            UpdatedAt = now
        };

        _db.Notes.Add(note);
        await _db.SaveChangesAsync();
        return note;
    }

    public Task<Note?> GetNoteAsync(Guid id)
        => _db.Notes.AsNoTracking().FirstOrDefaultAsync(n => n.Id == id);

    public async Task<IEnumerable<Note>> GetAllNotesAsync()
        => await _db.Notes
            .AsNoTracking()
            .OrderBy(n => n.CreatedAt)
            .ThenBy(n => n.Id)
            .ToListAsync();

    public async Task<Note?> UpdateNoteAsync(Guid id, string title, string content)
    {
        var note = await _db.Notes.FirstOrDefaultAsync(n => n.Id == id);
        if (note is null)
            return null;

        note.Title = title ?? string.Empty;
        note.Content = content ?? string.Empty;
        note.UpdatedAt = DateTime.UtcNow;

        await _db.SaveChangesAsync();
        return note;
    }

    public async Task<bool> DeleteNoteAsync(Guid id)
    {
        var note = await _db.Notes.FirstOrDefaultAsync(n => n.Id == id);
        if (note is null)
            return false;

        _db.Notes.Remove(note);
        await _db.SaveChangesAsync();
        return true;
    }
}