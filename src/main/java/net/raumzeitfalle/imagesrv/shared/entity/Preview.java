package net.raumzeitfalle.imagesrv.shared.entity;

import io.quarkus.hibernate.orm.panache.PanacheEntityBase;
import jakarta.persistence.*;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Represents a resized and JPEG-compressed derivative of an {@link Original} image.
 *
 * <p>Multiple previews with different dimensions can exist for the same original.
 * The primary key is a deterministic UUID derived from {@code (originalId, width, height)}.
 */
@Entity
@Table(
        name = "previews",
        uniqueConstraints = @UniqueConstraint(
                name = "uq_previews_original_size",
                columnNames = {"original_id", "width", "height"}
        )
)
public class Preview extends PanacheEntityBase {

    /** Deterministic UUID — see {@code PreviewRequest.derivePreviewUUID()}. */
    @Id
    @Column(columnDefinition = "BINARY(16)", nullable = false)
    public UUID id;

    /**
     * Lazy reference to the parent original.
     * Use {@code FetchType.LAZY} to avoid loading the original row when only the
     * preview metadata is needed; the FK column ({@code original_id}) is always available.
     */
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "original_id", nullable = false,
            foreignKey = @ForeignKey(name = "fk_previews_original"))
    public Original original;

    @Column(nullable = false)
    public int width;

    @Column(nullable = false)
    public int height;

    /** S3 object key inside the {@code previews} bucket. */
    @Column(name = "s3_key", nullable = false, length = 1024)
    public String s3Key;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    public PreviewStatus status;

    @Column(name = "created_at", nullable = false)
    public Instant createdAt;

    // ── Finders ──────────────────────────────────────────────────────────────

    /** Returns a DONE preview for the given original UUID + exact dimensions. */
    public static Optional<Preview> findDoneByOriginalAndSize(UUID originalId, int width, int height) {
        return find("original.id = ?1 and width = ?2 and height = ?3 and status = ?4",
                originalId, width, height, PreviewStatus.DONE)
                .firstResultOptional();
    }

    /** Returns a DONE preview by original file name + exact dimensions. */
    public static Optional<Preview> findDoneByFileNameAndSize(String fileName, int width, int height) {
        return find("original.fileName = ?1 and width = ?2 and height = ?3 and status = ?4",
                fileName, width, height, PreviewStatus.DONE)
                .firstResultOptional();
    }

    /** All previews (any status) for a given original. */
    public static List<Preview> listByOriginalId(UUID originalId) {
        return find("original.id", originalId).list();
    }
}