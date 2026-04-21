package net.raumzeitfalle.imagesrv.shared.entity;

import io.quarkus.hibernate.orm.panache.PanacheEntityBase;
import jakarta.persistence.*;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Represents an original image that has been ingested from the local filesystem
 * into the {@code originals} S3 bucket.
 *
 * <p>The primary key is a <em>deterministic</em> (version-3 / name-based) UUID
 * derived from the combination of {@code fileName} and {@code contextAttribute},
 * ensuring idempotent ingestion: re-ingesting the same file+context pair always
 * resolves to the same record.
 */
@Entity
@Table(
        name = "originals",
        uniqueConstraints = @UniqueConstraint(
                name = "uq_originals_file_context",
                columnNames = {"file_name", "context_attribute"}
        )
)
public class Original extends PanacheEntityBase {

    /** Deterministic UUID — see {@code IngestService.deriveOriginalUUID()}. */
    @Id
    @Column(columnDefinition = "BINARY(16)", nullable = false)
    public UUID id;

    @Column(name = "file_name", nullable = false, length = 512)
    public String fileName;

    @Column(name = "context_attribute", nullable = false, length = 255)
    public String contextAttribute;

    /** S3 object key inside the {@code originals} bucket. */
    @Column(name = "s3_key", nullable = false, length = 1024)
    public String s3Key;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    public OriginalStatus status;

    @Column(name = "ingested_at", nullable = false)
    public Instant ingestedAt;

    // ── Finders ──────────────────────────────────────────────────────────────

    public static Optional<Original> findByFileName(String fileName) {
        return find("fileName", fileName).firstResultOptional();
    }

    public static Optional<Original> findByFileNameAndContext(String fileName, String context) {
        return find("fileName = ?1 and contextAttribute = ?2", fileName, context)
                .firstResultOptional();
    }
}