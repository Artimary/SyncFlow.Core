using System.ComponentModel.DataAnnotations.Schema;

namespace NotesApi.Models
{
    public class NoteVersion
    {
        public Guid Id { get; set; }
        public Guid NoteId { get; set; }
        public string Data { get; set; } = string.Empty; // Инициализируем пустой строкой
        public DateTime CreatedAt { get; set; }

        // Навигационное свойство
        public Note? Note { get; set; }
    }
}