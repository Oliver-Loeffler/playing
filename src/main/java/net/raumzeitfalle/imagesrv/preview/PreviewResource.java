package net.raumzeitfalle.imagesrv.preview;

import io.smallrye.common.annotation.RunOnVirtualThread;
import jakarta.inject.Inject;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.Response;
import org.jboss.logging.Logger;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/**
 * Preview component – REST API.
 *
 * <pre>
 * GET /preview?fileName=photo.jpg&amp;width=800&amp;height=600
 *   → 200 OK          (Content-Type: image/jpeg)  if preview exists or was generated
 *   → 404 Not Found   if no original with the given file name has been ingested
 *   → 503 Unavailable if preview generation did not finish within the timeout
 *   → 500 Server Error on unexpected pipeline failure
 * </pre>
 *
 * <h2>Thread model</h2>
 * The endpoint runs on a <strong>virtual thread</strong> ({@link RunOnVirtualThread}).
 * This allows it to block on {@link PreviewService#getOrCreatePreview} (which in turn
 * blocks on a {@link java.util.concurrent.CompletableFuture}) without tying up any
 * event-loop or platform thread. From Quarkus's perspective this handler is simply
 * a synchronous, non-reactive method.
 *
 * <h2>No caching</h2>
 * As specified, no HTTP caching headers ({@code Cache-Control}, {@code ETag}, etc.)
 * are set. Each request performs a fresh DB lookup and S3 download (or generation).
 */
@Path("/preview")
public class PreviewResource {

    private static final Logger log = Logger.getLogger(PreviewResource.class);

    @Inject
    PreviewService previewService;

    /**
     * Returns the preview JPEG for the given original file name and dimensions.
     *
     * <p>If the preview does not exist it is generated on-demand with
     * <strong>high priority</strong> over background jobs, and the connection is
     * held open until generation completes or times out.
     *
     * @param fileName original image file name (as submitted to the ingest endpoint)
     * @param width    desired preview width in pixels (≥ 1)
     * @param height   desired preview height in pixels (≥ 1)
     */
    @GET
    @RunOnVirtualThread
    @Produces("image/jpeg")
    public Response getPreview(
            @QueryParam("fileName") @NotBlank(message = "fileName must not be blank") String fileName,
            @QueryParam("width")    @Min(value = 1, message = "width must be ≥ 1")    int    width,
            @QueryParam("height")   @Min(value = 1, message = "height must be ≥ 1")   int    height
    ) {
        log.debugf("Preview request: fileName=%s  %dx%d", fileName, width, height);

        try {
            byte[] previewBytes = previewService.getOrCreatePreview(fileName, width, height);

            return Response.ok(previewBytes)
                    .type("image/jpeg")
                    .header("Content-Length", previewBytes.length)
                    // Deliberately omitting Cache-Control per spec.
                    .build();

        } catch (NotFoundException e) {
            return Response.status(Response.Status.NOT_FOUND)
                    .entity(e.getMessage())
                    .type("text/plain")
                    .build();

        } catch (TimeoutException e) {
            log.warnf("Preview generation timed out: %s (%dx%d)", fileName, width, height);
            return Response.status(503)
                    .entity("Preview generation timed out; please retry.")
                    .type("text/plain")
                    .build();

        } catch (ExecutionException e) {
            log.errorf(e.getCause(), "Preview generation failed: %s (%dx%d)", fileName, width, height);
            return Response.serverError()
                    .entity("Preview generation failed.")
                    .type("text/plain")
                    .build();

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Response.serverError()
                    .entity("Request interrupted.")
                    .type("text/plain")
                    .build();
        }
    }
}

