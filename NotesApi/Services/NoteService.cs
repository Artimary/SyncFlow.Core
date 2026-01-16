using Microsoft.EntityFrameworkCore;
using NotesApi.Data;
using NotesApi.Models;
using System.Text.Json;
using SyncFlow.Core.ChangeTracking;
using SyncFlow.Core.Models;

namespace NotesApi.Services
{
    public interface INoteService
    {
        Task<Note> CreateNoteAsync(Note note);
        Task<Note> UpdateNoteAsync(Guid id, Note updatedNote);
        Task<IEnumerable<Note>> GetAllNotesAsync();
        Task<Note> GetNoteByIdAsync(Guid id);
        Task<bool> DeleteNoteAsync(Guid id);
        Task<IEnumerable<NoteVersion>> GetNoteHistoryAsync(Guid id);
        Task<IEnumerable<Note>> GetChangesSinceAsync(DateTime lastSync);
    }


    public class NoteService : INoteService
    {
        private readonly AppDbContext _context;
        private readonly ILogger<NoteService> _logger;

        private readonly ChangeTracker<Note> _changeTracker;

        public NoteService(AppDbContext context, ILogger<NoteService> logger)
        {
            _context = context;
            _logger = logger;
        }

        public async Task<Note> CreateNoteAsync(Note note)
        {
            note.CreatedAt = DateTime.UtcNow;
            note.UpdatedAt = DateTime.UtcNow;

            _context.Notes.Add(note);
            await _context.SaveChangesAsync();

            await _changeTracker.TrackOperationAsync(note, OperationType.Create);

            return note;
        }

        public async Task<Note> UpdateNoteAsync(Guid id, Note updatedNote)
        {
            var existingNote = await _context.Notes.FindAsync(id);
            if (existingNote == null) return null;

            // Сохраняем текущую версию
            await SaveVersionAsync(existingNote);

            // Обновляем запись
            existingNote.Title = updatedNote.Title;
            existingNote.Content = updatedNote.Content;
            existingNote.UpdatedAt = DateTime.UtcNow;
            existingNote.Version++;

            await _changeTracker.TrackOperationAsync(existingNote, OperationType.Update);

            await _context.SaveChangesAsync();
            return existingNote;
        }

        public async Task<IEnumerable<Note>> GetAllNotesAsync()
        {
            return await _context.Notes
                .Where(n => !n.IsDeleted)
                .OrderByDescending(n => n.UpdatedAt)
                .ToListAsync();
        }

        public async Task<Note> GetNoteByIdAsync(Guid id)
        {
            return await _context.Notes
                .FirstOrDefaultAsync(n => n.Id == id && !n.IsDeleted);
        }

        public async Task<bool> DeleteNoteAsync(Guid id)
        {
            var note = await _context.Notes.FindAsync(id);
            if (note == null) return false;

            // Мягкое удаление
            note.IsDeleted = true;
            note.UpdatedAt = DateTime.UtcNow;
            await SaveVersionAsync(note); // Сохраняем версию с пометкой удаления

            await _context.SaveChangesAsync();
            return true;
        }

        public async Task<IEnumerable<Note>> GetChangesSinceAsync(DateTime lastSync)
        {
            return await _context.Notes
                .Where(n => n.UpdatedAt > lastSync && !n.IsDeleted)
                .ToListAsync();
        }

        public async Task<IEnumerable<NoteVersion>> GetNoteHistoryAsync(Guid id)
        {
            return await _context.NoteVersions
                .Where(v => v.NoteId == id)
                .OrderByDescending(v => v.CreatedAt)
                .ToListAsync();
        }

        private async Task SaveVersionAsync(Note note)
        {
            try
            {
                var version = new NoteVersion
                {
                    NoteId = note.Id,
                    Data = JsonSerializer.Serialize(note),
                    CreatedAt = DateTime.UtcNow
                };

                _context.NoteVersions.Add(version);
                await _context.SaveChangesAsync();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error saving note version for NoteId: {NoteId}", note.Id);
            }
        }
    }
}