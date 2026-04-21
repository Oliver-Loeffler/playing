package net.raumzeitfalle.imagesrv.shared.repository;

import net.raumzeitfalle.imagesrv.shared.entity.Original;
import net.raumzeitfalle.imagesrv.shared.entity.OriginalStatus;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.transaction.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Data-access layer for {@link Original} records.
 *
 * <p><strong>Connection-lifetime strategy:</strong> every mutating method is annotated
 * with {@code TxType.REQUIRES_NEW}. This ensures:
 * <ol>
 *   <li>A JDBC connection is acquired only for the duration of the method.</li>
 *   <li>Callers running inside a larger transaction (e.g., a JTA-managed request scope)
 *       do not accidentally hold a connection open while performing slow S3 operations.</li>
 *   <li>Concurrent virtual threads each get their own short transaction, minimising
 *       the time any single connection is checked out from Agroal's pool.</li>
 * </ol>
 *
 * <p>Read methods use {@code TxType.SUPPORTS} so they join an existing transaction
 * if one is present, but do not start one (and therefore do not acquire a pooled
 * connection) when called outside any transactional context.
 */
@ApplicationScoped
public class OriginalRepository {

    /**
     * Persists a new {@link Original} record after a successful S3 upload.
     * Runs in its own short transaction; the JDBC connection is released immediately
     * after the INSERT is committed.
     */
    @Transactional(Transactional.TxType.REQUIRES_NEW)
    public Original persist(UUID id, String fileName, String contextAttribute, String s3Key) {
        Original original = new Original();
        original.id             = id;
        original.fileName       = fileName;
        original.contextAttribute = contextAttribute;
        original.s3Key          = s3Key;
        original.status         = OriginalStatus.INGESTED;
        original.ingestedAt     = Instant.now();
        original.persist();
        return original;
    }

    /**
     * Looks up an original by its file name.
     * No transaction is started when called outside an active one.
     */
    @Transactional(Transactional.TxType.SUPPORTS)
    public Optional<Original> findByFileName(String fileName) {
        return Original.findByFileName(fileName);
    }

    @Transactional(Transactional.TxType.SUPPORTS)
    public Optional<Original> findById(UUID id) {
        return Optional.ofNullable(Original.findById(id));
    }
}
