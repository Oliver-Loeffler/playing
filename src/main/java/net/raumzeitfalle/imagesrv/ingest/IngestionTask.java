package net.raumzeitfalle.imagesrv.ingest;

/**
 * Immutable value object describing a single file-ingestion request.
 *
 * <p>Kept intentionally minimal so it can later be serialised as a Kafka message
 * payload without change. The {@code contextAttribute} is an opaque string that
 * participates in the deterministic UUID derivation, allowing callers to
 * namespace ingestions (e.g. by tenant, batch ID, or dataset name).
 *
 * @param filePath         absolute or relative path to the source image file
 * @param contextAttribute additional context that scopes the ingestion; combined
 *                         with {@code filePath}'s file name to derive the UUID
 */
public record IngestionTask(String filePath, String contextAttribute) {
}