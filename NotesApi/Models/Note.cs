using SyncFlow.Core.Models;

namespace NotesApi.Models
{
    /// <summary>
    /// Модель заметки, наследующая синхронизируемые поля
    /// </summary>
    public class Note : SyncEntity
    {
        /// <summary>
        /// Заголовок заметки
        /// </summary>
        public string Title { get; set; } = string.Empty;

        /// <summary>
        /// Содержимое заметки
        /// </summary>
        public string Content { get; set; } = string.Empty;

        /// <summary>
        /// Дата создания
        /// </summary>
        public DateTime CreatedAt { get; set; }

        /// <summary>
        /// Дата последнего обновления
        /// </summary>
        public DateTime UpdatedAt { get; set; }
    }
}