package net.raumzeitfalle.imagesrv.preview;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Immutable value object describing a single preview-generation request.
 *
 * <p>Implements {@link Comparable} so instances can be ordered inside a
 * {@link java.util.concurrent.PriorityBlockingQueue}: a lower {@code priority}
 * value means higher scheduling priority. Two priority levels are defined:
 * <ul>
 *   <li>{@link #PRIORITY_HIGH} – on-demand requests from the preview REST endpoint;
 *       these block a user-facing HTTP thread and should be processed first.</li>
 *   <li>{@link #PRIORITY_LOW} – background requests triggered automatically after
 *       ingestion; these can wait.</li>
 * </ul>
 *
 * <h2>Kafka readiness</h2>
 * This record is the "message" type. When replacing the in-memory queue with Kafka:
 * <ol>
 *   <li>Serialize/deserialize this record as JSON (Jackson) or Avro.</li>
 *   <li>Map {@code priority} to separate Kafka topics (e.g. {@code preview-high} and
 *       {@code preview-low}) so that consumer priority is enforced at the broker level.</li>
 *   <li>The {@code previewId()} becomes the Kafka message key, enabling partition
 *       co-location of all messages for the same preview.</li>
 * </ol>
 *
 * @param previewId      deterministic UUID for this preview (originalId + dimensions)
 * @param originalId     FK to the {@code originals} table
 * @param originalS3Key  S3 object key in the {@code originals} bucket
 * @param fileName       human-readable original file name (for logging)
 * @param width          target width in pixels
 * @param height         target height in pixels
 * @param priority       scheduling priority: 0 = HIGH, 10 = LOW
 */
public record PreviewRequest(
        UUID   previewId,
        UUID   originalId,
        String originalS3Key,
        String fileName,
        int    width,
        int    height,
        int    priority
) implements Comparable<PreviewRequest> {

    // ── Priority constants ────────────────────────────────────────────────────

    /** On-demand requests from the preview REST endpoint. */
    public static final int PRIORITY_HIGH = 0;
    /** Background requests triggered after ingestion. */
    public static final int PRIORITY_LOW  = 10;

    // ── Derived properties ────────────────────────────────────────────────────

    /**
     * S3 object key for the generated preview in the {@code previews} bucket.
     * Format: {@code <previewId>.jpg}
     */
    public String previewS3Key() {
        return previewId + ".jpg";
    }

    // ── Factory methods ───────────────────────────────────────────────────────

    /** Creates a high-priority, on-demand preview request. */
    public static PreviewRequest forOnDemand(UUID originalId, String s3Key,
                                             String fileName, int width, int height) {
        return new PreviewRequest(
                derivePreviewUUID(originalId, width, height),
                originalId, s3Key, fileName, width, height, PRIORITY_HIGH
        );
    }

    /** Creates a low-priority, background preview request (post-ingest). */
    public static PreviewRequest forBackground(UUID originalId, String s3Key,
                                               String fileName, int width, int height) {
        return new PreviewRequest(
                derivePreviewUUID(originalId, width, height),
                originalId, s3Key, fileName, width, height, PRIORITY_LOW
        );
    }

    // ── UUID derivation ───────────────────────────────────────────────────────

    /**
     * Derives a deterministic UUID for a preview from the parent original's UUID
     * and the target dimensions. Identical inputs always produce the same UUID,
     * making preview creation idempotent.
     */
    public static UUID derivePreviewUUID(UUID originalId, int width, int height) {
        String seed = originalId + "\u0000" + width + "\u0000" + height;
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
    }

    // ── Ordering ──────────────────────────────────────────────────────────────

    /** Lower priority number → higher scheduling priority in the queue. */
    @Override
    public int compareTo(PreviewRequest other) {
        return Integer.compare(this.priority, other.priority);
    }
}
