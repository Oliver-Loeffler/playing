package net.raumzeitfalle.imagesrv.preview;

import net.raumzeitfalle.imagesrv.ingest.IngestService;
import net.raumzeitfalle.imagesrv.shared.image.ImageProcessor;
import net.raumzeitfalle.imagesrv.shared.repository.PreviewRepository;
import net.raumzeitfalle.imagesrv.shared.s3.S3Service;
import io.quarkus.runtime.Startup;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.util.UUID;
import java.util.concurrent.*;

/**
 * Preview component – internal channel (message bus) for preview-generation work.
 *
 * <h2>Architecture</h2>
 * The channel implements a <strong>three-stage pipeline</strong>:
 *
 * <pre>
 * ┌──────────────────────────────────────────────────────────────────────────┐
 * │  requestQueue  (PriorityBlockingQueue – HIGH before LOW)                 │
 * │                                                                          │
 * │  ioWorkers (N virtual threads)                                           │
 * │    └─► poll requestQueue                                                 │
 * │    └─► S3 download original           [IO – virtual thread, non-pinning] │
 * │    └─► cpuExecutor.submit(...)                                           │
 * │                                                                          │
 * │  cpuExecutor (M platform threads)                                        │
 * │    └─► ImageProcessor.resizeAndCompress()  [CPU – platform thread]       │
 * │    └─► on completion: thenAcceptAsync → VIRTUAL_EXECUTOR                │
 * │                                                                          │
 * │  VIRTUAL_EXECUTOR (virtual-thread-per-task)                              │
 * │    └─► S3 upload preview              [IO – virtual thread]              │
 * │    └─► PreviewRepository.markDone()   [short DB transaction]             │
 * │    └─► complete pending CompletableFuture (on-demand path)               │
 * └──────────────────────────────────────────────────────────────────────────┘
 * </pre>
 *
 * <h2>Priority</h2>
 * {@link java.util.concurrent.PriorityBlockingQueue} orders messages so that
 * {@link PreviewRequest#PRIORITY_HIGH} (on-demand) items are always dequeued before
 * {@link PreviewRequest#PRIORITY_LOW} (background) items, regardless of arrival order.
 *
 * <h2>On-demand vs. background</h2>
 * <ul>
 *   <li><strong>Background:</strong> {@link #submitBackground} enqueues and returns
 *       immediately. No future is tracked.</li>
 *   <li><strong>On-demand:</strong> {@link #submitOnDemand} registers a
 *       {@link CompletableFuture} keyed by {@code previewId} before enqueuing.
 *       When the upload worker finalises the preview, it completes (or
 *       exceptionally completes) that future. The caller (REST endpoint) blocks
 *       on the future with a configurable timeout.</li>
 * </ul>
 *
 * <h2>Deduplication</h2>
 * A {@code PENDING} DB record is written before work starts. If a request for
 * the same {@code previewId} arrives while work is in progress:
 * <ul>
 *   <li>Background: simply re-queued; the second pipeline run is a no-op because
 *       {@link PreviewRepository#createPendingIfAbsent} is idempotent.</li>
 *   <li>On-demand: the {@link #pendingFutures} map is checked; if a future already
 *       exists for that ID (a background job is already processing it), the caller
 *       gets the existing future instead of spawning a duplicate. See
 *       {@link PreviewService#getOrCreatePreview} for the coordination logic.</li>
 * </ul>
 *
 * <h2>Kafka readiness</h2>
 * Replace this class with a SmallRye Reactive Messaging {@code @Incoming} consumer:
 * <ol>
 *   <li>Move the body of {@link #processRequest} into a {@code @Incoming("preview-requests")} method.</li>
 *   <li>Replace {@link #submitBackground}/{@link #submitOnDemand} with
 *       {@code @Inject @Channel("preview-requests") Emitter<PreviewRequest>} calls.</li>
 *   <li>Use two Kafka topics ({@code preview-high}, {@code preview-low}) to retain priority semantics.</li>
 * </ol>
 */
@ApplicationScoped
@Startup
public class PreviewChannel {

    private static final Logger log = Logger.getLogger(PreviewChannel.class);

    public static final String BUCKET_PREVIEWS = "previews";

    @Inject S3Service         s3Service;
    @Inject ImageProcessor    imageProcessor;
    @Inject PreviewRepository previewRepository;

    @ConfigProperty(name = "app.preview.cpu-threads",  defaultValue = "2")
    int cpuThreadCount;

    @ConfigProperty(name = "app.preview.io-workers",   defaultValue = "4")
    int ioWorkerCount;

    @ConfigProperty(name = "app.preview.jpeg-quality", defaultValue = "0.85")
    float jpegQuality;

    // ── Priority queue ────────────────────────────────────────────────────────

    /**
     * The central in-process "topic". {@link PriorityBlockingQueue} orders items
     * according to {@link PreviewRequest#compareTo}: HIGH (0) before LOW (10).
     *
     * Replace with a Kafka consumer binding when horizontal scaling is needed.
     */
    private final PriorityBlockingQueue<PreviewRequest> requestQueue =
            new PriorityBlockingQueue<>();

    // ── On-demand future registry ─────────────────────────────────────────────

    /**
     * Futures registered by {@link #submitOnDemand} and completed by
     * {@link #finalizePreview}. Keyed by {@code previewId}.
     *
     * <p>Thread-safe; uses {@link ConcurrentHashMap} so put/remove/get are
     * individually atomic. No locking across the compound check-then-act in
     * {@link #submitOnDemand} is necessary because duplicate registration of a
     * future for the same previewId is harmless: the last registered future is
     * the one that will be completed, and both callers will receive valid data.
     */
    final ConcurrentHashMap<UUID, CompletableFuture<byte[]>> pendingFutures =
            new ConcurrentHashMap<>();

    // ── Executors ─────────────────────────────────────────────────────────────

    /**
     * Platform-thread pool for CPU-bound image processing.
     *
     * <p>Using platform (carrier) threads here is <em>essential</em>: the
     * {@link ImageProcessor} uses AWT {@code Graphics2D} and {@code ImageWriter}
     * which contain {@code synchronized} blocks that would <em>pin</em> a virtual
     * thread to its carrier, negating any scalability benefit.
     */
    private ExecutorService cpuExecutor;

    /**
     * Virtual-thread-per-task executor for the upload / DB-write stage.
     * Each task gets a fresh virtual thread; no pool is needed because virtual
     * threads are cheap and do not block OS threads during I/O.
     */
    private static final Executor VIRTUAL_EXECUTOR =
            Executors.newVirtualThreadPerTaskExecutor();

    private volatile boolean running = true;

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    @PostConstruct
    void start() {
        cpuExecutor = Executors.newFixedThreadPool(
                cpuThreadCount,
                Thread.ofPlatform().name("preview-cpu-", 0).factory()
        );

        s3Service.ensureBucket(BUCKET_PREVIEWS);

        // Start IO worker virtual threads; they live for the application lifetime.
        for (int i = 0; i < ioWorkerCount; i++) {
            Thread.ofVirtual()
                    .name("preview-io-" + i)
                    .start(this::ioWorkerLoop);
        }

        log.infof("PreviewChannel started: %d virtual IO workers, %d platform CPU threads, quality=%.2f",
                ioWorkerCount, cpuThreadCount, jpegQuality);
    }

    @PreDestroy
    void stop() {
        running = false;
        cpuExecutor.shutdown();
        // IO workers exit on the next poll() timeout (≤ 2 s) after running → false.
    }

    // ── Public submission API ─────────────────────────────────────────────────

    /**
     * Enqueues a <em>low-priority</em> background preview request.
     * Returns immediately; the work happens asynchronously.
     */
    public void submitBackground(PreviewRequest req) {
        // Pre-create a PENDING record so concurrent requests can detect in-flight work.
        previewRepository.createPendingIfAbsent(
                req.previewId(), req.originalId(), req.width(), req.height(), req.previewS3Key()
        );
        requestQueue.offer(req);
        log.debugf("Background preview queued: %s (%dx%d) id=%s",
                req.fileName(), req.width(), req.height(), req.previewId());
    }

    /**
     * Enqueues a <em>high-priority</em> on-demand preview request.
     *
     * <p>If a {@link CompletableFuture} is already registered for this
     * {@code previewId} (meaning the same preview is already being processed),
     * the existing future is returned without re-queuing.
     *
     * @return a future that completes with the JPEG bytes once the preview is ready
     */
    public CompletableFuture<byte[]> submitOnDemand(PreviewRequest req) {
        // computeIfAbsent is atomic: only one future is created per previewId.
        CompletableFuture<byte[]> future = pendingFutures.computeIfAbsent(
                req.previewId(),
                id -> {
                    // Only enqueue if we are the ones creating the future.
                    requestQueue.offer(req);
                    log.debugf("On-demand preview queued: %s (%dx%d) id=%s",
                            req.fileName(), req.width(), req.height(), req.previewId());
                    return new CompletableFuture<>();
                }
        );
        return future;
    }

    // ── Stage 1: IO worker (virtual thread) ───────────────────────────────────

    /**
     * Polls the priority queue and downloads the original image.
     * Runs on a virtual thread — blocking I/O here is safe and efficient.
     */
    private void ioWorkerLoop() {
        while (running) {
            try {
                // poll with timeout so the worker can re-check the running flag
                PreviewRequest req = requestQueue.poll(2, TimeUnit.SECONDS);
                if (req == null) continue;

                processRequest(req);

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                // Guard: an unexpected crash must not kill the worker thread.
                log.error("Unexpected error in IO worker loop", e);
            }
        }
        log.debugf("IO worker exiting: %s", Thread.currentThread().getName());
    }

    private void processRequest(PreviewRequest req) {
        log.debugf("Processing preview: %s (%dx%d) priority=%d id=%s",
                req.fileName(), req.width(), req.height(), req.priority(), req.previewId());
        try {
            // ── Stage 1: download original from S3 (IO – virtual thread) ──────
            byte[] originalData = s3Service.download(
                    IngestService.BUCKET_ORIGINALS, req.originalS3Key()
            );

            // ── Stage 2: CPU-intensive processing (platform thread pool) ───────
            //    thenAcceptAsync with cpuExecutor submits to the platform thread pool.
            //    The virtual thread that called processRequest() is now free to
            //    pick up the next item from the queue immediately.
            CompletableFuture
                    .supplyAsync(
                            () -> imageProcessor.resizeAndCompress(
                                    originalData, req.width(), req.height(), jpegQuality),
                            cpuExecutor  // ← platform threads only
                    )
                    // ── Stage 3: upload + persist (virtual thread) ────────────────
                    .thenAcceptAsync(
                            previewData -> finalizePreview(req, previewData),
                            VIRTUAL_EXECUTOR  // ← new virtual thread per completion
                    )
                    .exceptionally(ex -> {
                        log.errorf(ex, "Preview pipeline failed for %s (%dx%d) id=%s",
                                req.fileName(), req.width(), req.height(), req.previewId());
                        failPending(req.previewId(), ex);
                        previewRepository.markError(req.previewId());
                        return null;
                    });

        } catch (Exception ex) {
            log.errorf(ex, "Failed to download original for preview %s", req.previewId());
            failPending(req.previewId(), ex);
            previewRepository.markError(req.previewId());
        }
    }

    // ── Stage 3: upload worker (virtual thread via VIRTUAL_EXECUTOR) ──────────

    /**
     * Uploads the processed preview bytes to S3, persists the DB record, and
     * (for on-demand requests) completes the waiting {@link CompletableFuture}.
     *
     * <p>Runs on a fresh virtual thread (via {@link #VIRTUAL_EXECUTOR}).
     * All operations here are I/O-bound and safe for virtual threads.
     */
    private void finalizePreview(PreviewRequest req, byte[] previewData) {
        try {
            s3Service.upload(BUCKET_PREVIEWS, req.previewS3Key(), previewData, "image/jpeg");
            previewRepository.markDone(
                    req.previewId(), req.originalId(), req.previewS3Key(),
                    req.width(), req.height()
            );
            completePending(req.previewId(), previewData);
            log.infof("Preview ready: %s (%dx%d) id=%s  size=%,d bytes",
                    req.fileName(), req.width(), req.height(), req.previewId(), previewData.length);
        } catch (Exception ex) {
            log.errorf(ex, "Failed to finalize preview %s", req.previewId());
            failPending(req.previewId(), ex);
            previewRepository.markError(req.previewId());
        }
    }

    // ── Future helpers ────────────────────────────────────────────────────────

    private void completePending(UUID previewId, byte[] data) {
        CompletableFuture<byte[]> f = pendingFutures.remove(previewId);
        if (f != null) f.complete(data);
    }

    private void failPending(UUID previewId, Throwable cause) {
        CompletableFuture<byte[]> f = pendingFutures.remove(previewId);
        if (f != null) f.completeExceptionally(cause);
    }
}
