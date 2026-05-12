namespace NotesApi.Models
{
    /// <summary>
    /// Модель заметки.
    /// </summary>
    public sealed record Note
    {
        /// <summary>
        /// Идентификатор заметки
        /// </summary>
        public Guid Id { get; set; }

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