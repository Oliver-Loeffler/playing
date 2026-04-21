package net.raumzeitfalle.imagesrv.shared.entity;

public enum PreviewStatus {
    /** Request has been queued; no work started yet. */
    PENDING,
    /** Image is currently being downloaded, processed, or uploaded. */
    PROCESSING,
    /** Preview image is available in the "previews" S3 bucket. */
    DONE,
    /** Processing failed. */
    ERROR
}