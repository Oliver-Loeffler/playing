package net.raumzeitfalle.imagesrv.preview;

import net.raumzeitfalle.imagesrv.shared.entity.Preview;
import net.raumzeitfalle.imagesrv.shared.entity.PreviewStatus;
import net.raumzeitfalle.imagesrv.shared.repository.OriginalRepository;
import net.raumzeitfalle.imagesrv.shared.repository.PreviewRepository;
import net.raumzeitfalle.imagesrv.shared.s3.S3Service;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.NotFoundException;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Preview component – application-layer service consumed by {@link PreviewResource}.
 *
 * <p>Responsible for:
 * <ol>
 *   <li>Checking whether a DONE preview already exists in DB + S3.</li>
 *   <li>Locating the parent {@code Original} record.</li>
 *   <li>Submitting an on-demand (high-priority) request to {@link PreviewChannel}
 *       and waiting for it to complete within the configured timeout.</li>
 * </ol>
 *
 * <p>This class is the single point of coordination between the HTTP layer and the
 * async processing pipeline. It is intentionally decoupled from the concurrency
 * details of {@link PreviewChannel}.
 */
@ApplicationScoped
public class PreviewService {

    private static final Logger log = Logger.getLogger(PreviewService.class);

    @Inject OriginalRepository originalRepository;
    @Inject PreviewRepository  previewRepository;
    @Inject PreviewChannel     previewChannel;
    @Inject S3Service          s3Service;

    @ConfigProperty(name = "app.preview.on-demand-timeout-seconds", defaultValue = "30")
    long onDemandTimeoutSeconds;

    /**
     * Returns the JPEG bytes for the requested preview, generating it on-demand
     * (high priority) if it does not yet exist.
     *
     * <p><strong>Flow:</strong>
     * <ol>
     *   <li>If a {@code DONE} preview record exists → download from S3 and return.</li>
     *   <li>If a future is already registered in {@link PreviewChannel#pendingFutures}
     *       for this preview (a background job is processing it) → upgrade its priority
     *       by adding a new HIGH-priority entry to the queue and wait on the future.</li>
     *   <li>Otherwise → submit a fresh on-demand request and wait.</li>
     * </ol>
     *
     * @param fileName the file name of the original image
     * @param width    desired preview width in pixels
     * @param height   desired preview height in pixels
     * @return JPEG-encoded bytes of the requested preview
     * @throws NotFoundException    if no ingested original matches {@code fileName}
     * @throws TimeoutException     if generation does not complete within the timeout
     * @throws ExecutionException   if the generation pipeline threw an exception
     * @throws InterruptedException if the waiting thread is interrupted
     */
    public byte[] getOrCreatePreview(String fileName, int width, int height)
            throws TimeoutException, ExecutionException, InterruptedException {

        // ── Fast path: preview already exists ────────────────────────────────
        Optional<Preview> existing = previewRepository.findDoneByFileNameAndSize(
                fileName, width, height
        );
        if (existing.isPresent()) {
            log.debugf("Serving existing preview: %s (%dx%d)", fileName, width, height);
            return s3Service.download(PreviewChannel.BUCKET_PREVIEWS, existing.get().s3Key);
        }

        // ── Slow path: generate on-demand ─────────────────────────────────────
        net.raumzeitfalle.imagesrv.shared.entity.Original original =
                originalRepository.findByFileName(fileName)
                        .orElseThrow(() ->
                                new NotFoundException("No ingested original found for file name: " + fileName));

        UUID previewId = PreviewRequest.derivePreviewUUID(original.id, width, height);

        // Check if this preview is already in-flight (e.g. a background job started it).
        // If so, submitOnDemand returns the existing future — no duplicate processing.
        PreviewRequest onDemandReq = PreviewRequest.forOnDemand(
                original.id, original.s3Key, original.fileName, width, height
        );
        CompletableFuture<byte[]> future = previewChannel.submitOnDemand(onDemandReq);

        log.infof("On-demand preview requested: %s (%dx%d) id=%s (timeout=%ds)",
                fileName, width, height, previewId, onDemandTimeoutSeconds);

        try {
            return future.get(onDemandTimeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            log.warnf("On-demand preview timed out: %s (%dx%d) id=%s", fileName, width, height, previewId);
            throw e;
        }
    }
}
