using Microsoft.EntityFrameworkCore;
using NotesApi.Data;
using NotesApi.Models;
using SyncFlow.Core.ChangeTracking;
using SyncFlow.Core.Models;
using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace NotesApi.Services
{
    public interface INoteService
    {
        Task<Note> CreateNoteAsync(string title, string content);
        Task<Note?> GetNoteAsync(Guid id);
        Task<IEnumerable<Note>> GetAllNotesAsync();
        Task<Note?> UpdateNoteAsync(Guid id, string title, string content);
        Task<bool> DeleteNoteAsync(Guid id);
    }

    public class NoteService : INoteService
    {
        private readonly AppDbContext _context;
        private readonly ChangeTracker<Note> _changeTracker;

        public NoteService(AppDbContext context, ChangeTracker<Note> changeTracker)
        {
            _context = context;
            _changeTracker = changeTracker;
        }

        public async Task<Note> CreateNoteAsync(string title, string content)
        {
            var note = new Note
            {
                Id = Guid.NewGuid(),
                Title = title,
                Content = content,
                CreatedAt = DateTime.UtcNow,
                UpdatedAt = DateTime.UtcNow,
                Version = 1,
                LastModified = DateTime.UtcNow,
                IsDeleted = false
            };

            _context.Notes.Add(note);
            await _context.SaveChangesAsync();

            await _changeTracker.TrackOperationAsync(note, OperationType.Create);

            return note;
        }

        public async Task<Note?> GetNoteAsync(Guid id)
        {
            return await _context.Notes
                .FirstOrDefaultAsync(n => n.Id == id && !n.IsDeleted);
        }

        public async Task<IEnumerable<Note>> GetAllNotesAsync()
        {
            return await _context.Notes
                .Where(n => !n.IsDeleted)
                .ToListAsync();
        }

        public async Task<Note?> UpdateNoteAsync(Guid id, string title, string content)
        {
            var note = await _context.Notes.FirstOrDefaultAsync(n => n.Id == id);
            if (note == null || note.IsDeleted) return null;

            note.Title = title;
            note.Content = content;
            note.UpdatedAt = DateTime.UtcNow;
            note.Version++;
            note.LastModified = DateTime.UtcNow;

            await _context.SaveChangesAsync();

            await _changeTracker.TrackOperationAsync(note, OperationType.Update);

            return note;
        }

        public async Task<bool> DeleteNoteAsync(Guid id)
        {
            var note = await _context.Notes.FirstOrDefaultAsync(n => n.Id == id);
            if (note == null) return false;

            note.IsDeleted = true;
            note.Version++;
            note.LastModified = DateTime.UtcNow;

            await _context.SaveChangesAsync();

            await _changeTracker.TrackOperationAsync(note, OperationType.Delete);

            return true;
        }
    }
}