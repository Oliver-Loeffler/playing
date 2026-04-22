# Key requirements:
## Ingest endpoint (GET) - triggers background process:
 * Upload image to S3 "originals" bucket
 * Create DB entry in "originals" table with deterministic UUID (from filename + context)
 * DB entry only on successful S3 upload
 * Max 4 concurrent ingestions

## Preview generation (follow-up after ingest):
 * Resize + JPEG compress image
 * Store in "previews" S3 bucket
 * Create "previews" DB record
 * Multiple previews per original
 * CPU-heavy work (compression) → platform threads
 * IO-bound work (S3, waiting) → virtual threads
 * Minimize DB connections
 * Use in-memory queues/topics (replaceable with Kafka later)

## Preview GET endpoint:
 * Input: original filename + size
 * If preview exists → serve it
 * If not → create it (prioritized over background)
 * No caching

# Architecture:

 * ingest package: IngestResource, IngestService, IngestionQueue
 * preview package: PreviewResource, PreviewService, PreviewQueue
 * shared package: Original (entity), Preview (entity), S3Service

## Technology choices:

 * Quarkus with Mutiny (reactive)
 * Quarkus S3 (software.amazon.awssdk)
 * Quarkus Hibernate ORM with Panache (for MariaDB)
 * Virtual threads (@RunOnVirtualThread or ExecutorService.newVirtualThreadPerTaskExecutor())
 * Platform thread pool for CPU-heavy work (ExecutorService with fixed thread pool)
 * In-memory LinkedBlockingQueue or Flow/ExecutorService based queue for now
 * Semaphore for limiting concurrent ingestions to 4
 * Java image processing with ImageIO / Graphics2D

## Queue design (Kafka-replaceable):

 * Use an internal @ApplicationScoped bean with BlockingQueue<IngestionTask> and BlockingQueue<PreviewTask>
 * Background workers polling these queues
 * For priority: use PriorityBlockingQueue for preview tasks
