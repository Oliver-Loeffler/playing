package net.raumzeitfalle.imagesrv.shared.entity;

public enum OriginalStatus {
    /** Upload to S3 is in progress. */
    INGESTING,
    /** Successfully uploaded to S3 and persisted. */
    INGESTED,
    /** Upload or persistence failed. */
    ERROR
}