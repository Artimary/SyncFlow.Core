using NotesApi.Models;
using SyncFlow.Core.Abstractions;
using SyncFlow.Core.Models;

namespace NotesApi.Services;

public sealed class NoteConflictResolverAdapter : IConflictResolver<Note>
{
    private readonly IConflictResolver<SyncEntity> _inner;

    public NoteConflictResolverAdapter(IConflictResolver<SyncEntity> inner)
    {
        _inner = inner;
    }

    public Note Resolve(Note? local, Note incoming)
    {
        var winner = _inner.Resolve(local, incoming);

        if (winner is Note note)
            return note;

        // fallback на случай, если пришел базовый SyncEntity
        return incoming;
    }
}