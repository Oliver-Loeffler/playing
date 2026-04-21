package net.raumzeitfalle.imagesrv.shared.s3;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * Thin wrapper around the AWS SDK v2 synchronous {@link S3Client}.
 *
 * <p><strong>Thread model:</strong> all methods are intentionally <em>synchronous</em>
 * and <em>blocking</em>. This is correct and efficient when called from Java 21
 * <em>virtual threads</em>: a blocked virtual thread does not consume an OS thread.
 * Do <strong>not</strong> call these methods from carrier/platform threads unless
 * the work is genuinely acceptable to block there.
 *
 * <p>The {@link S3Client} instance is injected and managed by the Quarkus Amazon S3
 * extension ({@code quarkus-amazon-s3}). Its lifecycle, connection pooling, and retry
 * configuration are controlled via {@code application.properties}.
 */
@ApplicationScoped
public class S3Service {

    private static final Logger log = Logger.getLogger(S3Service.class);

    @Inject
    S3Client s3Client;

    // ── Write ─────────────────────────────────────────────────────────────────

    /**
     * Uploads {@code data} to {@code s3://bucket/key}.
     *
     * @param bucket      target bucket name
     * @param key         object key (path within the bucket)
     * @param data        raw bytes to upload
     * @param contentType MIME type (e.g. {@code "image/jpeg"})
     * @throws S3Exception on any AWS-level error (will propagate to caller for logging)
     */
    public void upload(String bucket, String key, byte[] data, String contentType) {
        s3Client.putObject(
                PutObjectRequest.builder()
                        .bucket(bucket)
                        .key(key)
                        .contentType(contentType)
                        .contentLength((long) data.length)
                        .build(),
                RequestBody.fromBytes(data)
        );
        log.debugf("Uploaded  s3://%s/%s  (%,d bytes, %s)", bucket, key, data.length, contentType);
    }

    // ── Read ──────────────────────────────────────────────────────────────────

    /**
     * Downloads and returns the full object body as a byte array.
     *
     * @param bucket source bucket name
     * @param key    object key
     * @return raw bytes of the object body
     */
    public byte[] download(String bucket, String key) {
        try {
            byte[] data = s3Client.getObject(
                    GetObjectRequest.builder().bucket(bucket).key(key).build()
            ).readAllBytes();
            log.debugf("Downloaded s3://%s/%s  (%,d bytes)", bucket, key, data.length);
            return data;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read S3 object s3://" + bucket + "/" + key, e);
        }
    }

    // ── Existence check ───────────────────────────────────────────────────────

    /**
     * Returns {@code true} if the object exists, {@code false} if it does not.
     * Does not throw on a 404; all other errors propagate.
     */
    public boolean exists(String bucket, String key) {
        try {
            s3Client.headObject(HeadObjectRequest.builder().bucket(bucket).key(key).build());
            return true;
        } catch (NoSuchKeyException e) {
            return false;
        }
    }

    // ── Bucket lifecycle ──────────────────────────────────────────────────────

    /**
     * Ensures the named bucket exists, creating it if necessary.
     * Safe to call concurrently; an already-existing bucket is a no-op.
     */
    public void ensureBucket(String bucket) {
        try {
            s3Client.headBucket(HeadBucketRequest.builder().bucket(bucket).build());
            log.debugf("Bucket already exists: %s", bucket);
        } catch (NoSuchBucketException e) {
            s3Client.createBucket(CreateBucketRequest.builder().bucket(bucket).build());
            log.infof("Created S3 bucket: %s", bucket);
        }
    }
}

