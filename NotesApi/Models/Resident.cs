namespace NotesApi.Models
{
    /// <summary>
    /// Модель жителя.
    /// </summary>
    public sealed record Resident
    {
        public Guid Id { get; set; }
        public string FullName { get; set; } = string.Empty;
        public string Address { get; set; } = string.Empty;
    }
}