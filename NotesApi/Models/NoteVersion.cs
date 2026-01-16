using System.ComponentModel.DataAnnotations.Schema;

namespace NotesApi.Models
{
    public class NoteVersion
    {
        public Guid Id { get; set; }
        public Guid NoteId { get; set; }

        [Column(TypeName = "jsonb")]
        public string Data { get; set; }  // JSON-снимок

        public DateTime CreatedAt { get; set; } = DateTime.UtcNow;

        // Навигационное свойство
        public Note? Note { get; set; }
    }
}