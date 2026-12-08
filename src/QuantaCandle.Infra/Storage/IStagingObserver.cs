namespace QuantaCandle.Infra.Storage;

/// <summary>
/// Observes staged file checkpoints without altering production write semantics.
/// </summary>
internal interface IStagingObserver
{
    /// <summary>
    /// Observes flushed writer buffers; the commit checkpoint also follows a disk flush request.
    /// </summary>
    ValueTask OnCheckpoint(string tempPath, StagingCheckpointKind checkpointKind, CancellationToken cancellationToken);
}

