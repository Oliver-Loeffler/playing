package net.raumzeitfalle.imagesrv.ingest;

import net.raumzeitfalle.imagesrv.preview.PreviewChannel;
import net.raumzeitfalle.imagesrv.preview.PreviewRequest;
import net.raumzeitfalle.imagesrv.shared.repository.OriginalRepository;
import net.raumzeitfalle.imagesrv.shared.s3.S3Service;
import io.quarkus.runtime.Startup;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Semaphore;

/**
 * Ingest component – orchestrates the upload of a local image to the
 * {@code originals} S3 bucket and the creation of the corresponding DB record.
 *
 * <h2>Concurrency model</h2>
 * <pre>
 *  submit()
 *    └─► Thread.ofVirtual().start(...)        (1 VT per submission, cheap)
 *            └─► semaphore.acquire()          (blocks VT; max N active at once)
 *                └─► Files.readAllBytes()     (local I/O on VT)
 *                └─► s3Service.upload()       (network I/O on VT)
 *                └─► originalRepository.persist()  (short DB transaction)
 *                └─► previewChannel.submitBackground(...)  (enqueue, returns instantly)
 *            └─► semaphore.release()
 * </pre>
 *
 * <p>The {@link Semaphore} bounds the number of concurrently active ingestions to
 * {@code app.ingest.max-concurrent} (default 4) regardless of how many virtual
 * threads have been spawned. Because virtual threads are suspended (not OS-blocked)
 * while waiting for the semaphore, there is no thread starvation.
 *
 * <h2>Error handling</h2>
 * Errors are <em>logged</em> and swallowed so that one failing ingestion does not
 * affect others. The DB record is written <em>only after</em> a successful S3 upload.
 *
 * <h2>Kafka readiness</h2>
 * This class currently spawns virtual threads directly. To switch to Kafka,
 * replace {@link #submit} with a Kafka producer call and move the body of
 * {@link #performIngestion} into a {@code @Incoming} consumer method.
 */
@ApplicationScoped
@Startup  // Eagerly initialise so ensureBucket() runs at startup, not on the first request
public class IngestService {

    private static final Logger log = Logger.getLogger(IngestService.class);

    /** S3 bucket name for raw originals – shared constant used by the preview component. */
    public static final String BUCKET_ORIGINALS = "originals";

    @Inject S3Service s3Service;
    @Inject OriginalRepository originalRepository;
    @Inject PreviewChannel previewChannel;

    @ConfigProperty(name = "app.ingest.max-concurrent", defaultValue = "4")
    int maxConcurrent;

    /**
     * Comma-separated {@code WxH} pairs that define which preview sizes are
     * automatically generated after each ingestion.
     * Example: {@code 800x600,400x300}
     */
    @ConfigProperty(name = "app.ingest.default-preview-sizes", defaultValue = "800x600,400x300")
    List<String> defaultPreviewSizes;

    private Semaphore semaphore;

    @PostConstruct
    void init() {
        semaphore = new Semaphore(maxConcurrent, /*fair=*/ true);
        s3Service.ensureBucket(BUCKET_ORIGINALS);
        log.infof("IngestService ready (max-concurrent=%d, default-previews=%s)",
                maxConcurrent, defaultPreviewSizes);
    }

    // ── Public API ────────────────────────────────────────────────────────────

    /**
     * Submits an ingestion task. Returns immediately; all work is done on a
     * dedicated virtual thread bounded by the concurrency semaphore.
     *
     * <p>This method is intentionally fire-and-forget. Callers receive an HTTP 202
     * and can poll (or observe events) for completion. This mirrors the contract
     * a future Kafka producer would provide.
     */
    public void submit(IngestionTask task) {
        String fileName = Path.of(task.filePath()).getFileName().toString();
        Thread.ofVirtual()
                .name("ingest-" + fileName)
                .start(() -> runWithSemaphore(task));
    }

    // ── Pipeline ──────────────────────────────────────────────────────────────

    private void runWithSemaphore(IngestionTask task) {
        try {
            semaphore.acquire();
            try {
                performIngestion(task);
            } finally {
                semaphore.release();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warnf("Ingestion interrupted for: %s", task.filePath());
        }
    }

    private void performIngestion(IngestionTask task) {
        String fileName = Path.of(task.filePath()).getFileName().toString();
        UUID   id       = deriveOriginalUUID(fileName, task.contextAttribute());
        String s3Key    = id + "/" + fileName;

        log.infof("Ingesting [id=%s]  %s → s3://%s/%s", id, fileName, BUCKET_ORIGINALS, s3Key);

        try {
            // ── Step 1: Read file from disk (local I/O on virtual thread) ──────
            byte[] imageData    = Files.readAllBytes(Path.of(task.filePath()));
            String contentType  = detectContentType(fileName);

            // ── Step 2: Upload to S3 (network I/O on virtual thread) ─────────
            s3Service.upload(BUCKET_ORIGINALS, s3Key, imageData, contentType);

            // ── Step 3: Persist DB record ONLY after successful S3 upload ──────
            originalRepository.persist(id, fileName, task.contextAttribute(), s3Key);

            log.infof("Ingestion complete: %s (id=%s)", fileName, id);

            // ── Step 4: Kick off default background previews (non-blocking) ───
            scheduleDefaultPreviews(id, s3Key, fileName);

        } catch (IOException e) {
            log.errorf(e, "I/O error while ingesting %s", task.filePath());
        } catch (Exception e) {
            log.errorf(e, "Ingestion failed for %s", task.filePath());
        }
    }

    private void scheduleDefaultPreviews(UUID originalId, String s3Key, String fileName) {
        for (String sizeSpec : defaultPreviewSizes) {
            try {
                int[] wh = parseSize(sizeSpec);
                previewChannel.submitBackground(
                        PreviewRequest.forBackground(originalId, s3Key, fileName, wh[0], wh[1])
                );
            } catch (IllegalArgumentException e) {
                log.warnf("Ignoring invalid preview size spec '%s': %s", sizeSpec, e.getMessage());
            }
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    /**
     * Derives a deterministic, version-3 (MD5-based) UUID from the file name and
     * context attribute. Identical inputs always produce the same UUID, making
     * ingestion idempotent: re-submitting the same file+context resolves to the
     * same primary key and will fail with a unique-constraint violation on the DB
     * rather than creating a duplicate row.
     */
    static UUID deriveOriginalUUID(String fileName, String contextAttribute) {
        String seed = fileName + '\u0000' + contextAttribute;
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
    }

    private static String detectContentType(String fileName) {
        String lower = fileName.toLowerCase();
        if (lower.endsWith(".jpg") || lower.endsWith(".jpeg")) return "image/jpeg";
        if (lower.endsWith(".png"))  return "image/png";
        if (lower.endsWith(".gif"))  return "image/gif";
        if (lower.endsWith(".webp")) return "image/webp";
        if (lower.endsWith(".tiff") || lower.endsWith(".tif")) return "image/tiff";
        return "application/octet-stream";
    }

    private static int[] parseSize(String spec) {
        // Expected format: "WxH"  e.g. "800x600"
        String[] parts = spec.trim().split("[xX]");
        if (parts.length != 2) {
            throw new IllegalArgumentException("Expected WxH, got: " + spec);
        }
        return new int[]{Integer.parseInt(parts[0].trim()), Integer.parseInt(parts[1].trim())};
    }
}

