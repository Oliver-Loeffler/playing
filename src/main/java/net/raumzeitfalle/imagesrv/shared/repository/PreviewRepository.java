package net.raumzeitfalle.imagesrv.shared.repository;

import net.raumzeitfalle.imagesrv.shared.entity.Original;
import net.raumzeitfalle.imagesrv.shared.entity.Preview;
import net.raumzeitfalle.imagesrv.shared.entity.PreviewStatus;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.persistence.EntityManager;
import jakarta.transaction.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Data-access layer for {@link Preview} records.
 *
 * <p>Follows the same connection-lifetime strategy as {@link OriginalRepository}:
 * every write uses {@code REQUIRES_NEW} to keep transactions — and therefore
 * pooled JDBC connections — as short-lived as possible.
 */
@ApplicationScoped
public class PreviewRepository {

    /**
     * Injected to obtain a Hibernate reference (proxy) for the parent {@link Original}
     * without issuing a secondary SELECT. This avoids an unnecessary DB round-trip
     * when we only need to set the FK column.
     */
    @Inject
    EntityManager em;

    /**
     * Creates a {@code PENDING} placeholder so that concurrent requests for the same
     * preview can detect in-flight work and avoid duplicate processing.
     *
     * <p>Uses an INSERT-or-ignore strategy: if the record already exists (e.g., a prior
     * background submission created it), the existing record is left untouched.
     */
    @Transactional(Transactional.TxType.REQUIRES_NEW)
    public void createPendingIfAbsent(UUID previewId, UUID originalId, int width, int height,
                                      String s3Key) {
        if (Preview.findById(previewId) != null) {
            return; // already tracked – do not overwrite a DONE record
        }
        Preview preview = new Preview();
        preview.id        = previewId;
        // getReference() returns a Hibernate proxy; no SELECT is issued.
        // The proxy is only used to populate the FK column (original_id).
        preview.original  = em.getReference(Original.class, originalId);
        preview.width     = width;
        preview.height    = height;
        preview.s3Key     = s3Key;
        preview.status    = PreviewStatus.PENDING;
        preview.createdAt = Instant.now();
        preview.persist();
    }

    /**
     * Marks the preview as {@code DONE} and records the final S3 key.
     *
     * <p>Performs an upsert pattern: inserts if not present (on-demand path that skips
     * the PENDING stage) or updates the existing record (background path).
     */
    @Transactional(Transactional.TxType.REQUIRES_NEW)
    public void markDone(UUID previewId, UUID originalId, String s3Key, int width, int height) {
        Preview preview = Preview.findById(previewId);
        if (preview == null) {
            preview           = new Preview();
            preview.id        = previewId;
            preview.original  = em.getReference(Original.class, originalId);
            preview.width     = width;
            preview.height    = height;
            preview.createdAt = Instant.now();
        }
        preview.s3Key  = s3Key;
        preview.status = PreviewStatus.DONE;
        if (!preview.isPersistent()) {
            preview.persist();
        }
        // Managed entities flush automatically at transaction commit – no explicit save needed.
    }

    /**
     * Marks a preview as {@code ERROR}.
     * Uses a separate short transaction so a failure does not roll back any S3 uploads.
     */
    @Transactional(Transactional.TxType.REQUIRES_NEW)
    public void markError(UUID previewId) {
        Preview preview = Preview.findById(previewId);
        if (preview != null) {
            preview.status = PreviewStatus.ERROR;
        }
    }

    // ── Queries ───────────────────────────────────────────────────────────────

    @Transactional(Transactional.TxType.SUPPORTS)
    public Optional<Preview> findDoneByFileNameAndSize(String fileName, int width, int height) {
        return Preview.findDoneByFileNameAndSize(fileName, width, height);
    }

    @Transactional(Transactional.TxType.SUPPORTS)
    public Optional<Preview> findById(UUID id) {
        return Optional.ofNullable(Preview.findById(id));
    }
}
