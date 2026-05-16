namespace SyncFlow.Core.Abstractions;

public interface IStorageExceptionClassifier
{
    bool IsDuplicateKey(Exception? ex);
}