namespace SyncFlow.Core.Models;

public class ChangeBatch
{
    public Guid Id { get; set; } = Guid.NewGuid();
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;
    
    // Пакет содержит коллекцию измененных сущностей
    public List<SyncEntity> Changes { get; set; } = new();
}