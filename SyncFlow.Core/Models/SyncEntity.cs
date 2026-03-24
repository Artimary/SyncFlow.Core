namespace SyncFlow.Core.Models;

/// <summary>
/// Универсальный контейнер для данных.
/// Используем record для поддержки иммутабельности и синтаксиса 'with' при копировании.
/// </summary>
public record SyncEntity
{
    public Guid Id { get; init; }
    
    // Тип сущности (например, "Note", "Task") - дискриминатор для SchemaManager
    public string TypeName { get; init; } = string.Empty;
    
    // Версия схемы данных (позволяет обрабатывать эволюцию структуры)
    public int SchemaVersion { get; init; } = 1; 

    // Данные в формате JSON строки
    public string Payload { get; init; } = "{}"; 
    
    // Metatada для разрешения конфликтов (LWW - Last Write Wins)
    public DateTime UpdatedAt { get; init; }
    public bool IsDeleted { get; init; }
}