package net.raumzeitfalle.imagesrv.ingest;

import io.smallrye.common.annotation.RunOnVirtualThread;
import jakarta.inject.Inject;
import jakarta.validation.constraints.NotBlank;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.nio.file.Path;

/**
 * Ingest component – REST API.
 *
 * <pre>
 * GET /ingest?fileName=photo.jpg&amp;context=batch-42
 *   → 202 Accepted   (ingestion submitted; runs in the background)
 *   → 400 Bad Request (missing/blank parameters)
 * </pre>
 *
 * <p>The endpoint itself runs on a <strong>virtual thread</strong>
 * ({@link RunOnVirtualThread}) so that any minimal blocking work (parameter
 * validation, path construction) does not tie up a Vert.x event-loop thread.
 * The actual ingestion work is handed off to {@link IngestService#submit} and
 * runs on a separate virtual thread bounded by the concurrency semaphore.
 *
 * <p>Using GET for a side-effecting operation is intentional per the spec.
 * In a real API this would typically be a POST with a JSON body.
 */
@jakarta.ws.rs.Path("/ingest")
public class IngestResource {

    private static final Logger log = Logger.getLogger(IngestResource.class);

    @Inject
    IngestService ingestService;

    @ConfigProperty(name = "app.ingest.source-dir")
    String sourceDir;

    /**
     * Submits an ingestion task for {@code fileName} found in the configured
     * source directory. Returns immediately with {@code 202 Accepted}.
     *
     * @param fileName        name of the file to ingest (must exist under {@code app.ingest.source-dir})
     * @param contextAttribute an opaque string that together with {@code fileName} uniquely
     *                        identifies this ingestion (used for deterministic UUID derivation)
     */
    @GET
    @RunOnVirtualThread
    @Produces(MediaType.TEXT_PLAIN)
    public Response ingest(
            @QueryParam("fileName") @NotBlank(message = "fileName must not be blank") String fileName,
            @QueryParam("context")  @NotBlank(message = "context must not be blank")  String contextAttribute
    ) {
        // Reject any path traversal attempts
        if (fileName.contains("..") || fileName.contains("/") || fileName.contains("\\")) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity("fileName must be a plain file name, not a path")
                    .build();
        }

        String filePath = Path.of(sourceDir, fileName).toAbsolutePath().toString();
        log.infof("Ingest requested: fileName=%s  context=%s  → %s", fileName, contextAttribute, filePath);

        ingestService.submit(new IngestionTask(filePath, contextAttribute));

        return Response.accepted("Ingestion started for: " + fileName).build();
    }
}
