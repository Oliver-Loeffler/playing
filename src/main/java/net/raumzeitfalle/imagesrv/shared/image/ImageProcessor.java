package net.raumzeitfalle.imagesrv.shared.image;

import jakarta.enterprise.context.ApplicationScoped;
import org.jboss.logging.Logger;

import javax.imageio.IIOImage;
import javax.imageio.ImageIO;
import javax.imageio.ImageWriteParam;
import javax.imageio.ImageWriter;
import javax.imageio.stream.MemoryCacheImageOutputStream;
import java.awt.*;
import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Iterator;

/**
 * CPU-intensive image processing: scale to target dimensions and encode as JPEG.
 *
 * <p><strong>Thread model:</strong> this bean must only be invoked from
 * <em>platform (carrier) threads</em>, never directly from virtual threads.
 * The underlying {@link Graphics2D} and {@link ImageWriter} operations can
 * touch {@code synchronized} blocks inside the JDK's AWT/ImageIO implementation,
 * which would <em>pin</em> a virtual thread to its carrier thread and negate the
 * scalability benefit of virtual threads.
 *
 * <p>In {@link com.example.imageservice.preview.PreviewChannel} this bean is
 * called exclusively inside a {@code CompletableFuture.supplyAsync(..., cpuExecutor)}
 * where {@code cpuExecutor} uses a platform-thread factory.
 */
@ApplicationScoped
public class ImageProcessor {

    private static final Logger log = Logger.getLogger(ImageProcessor.class);

    /**
     * Resizes {@code inputData} to fit within {@code targetWidth × targetHeight}
     * (aspect-ratio preserved, never upscaled) and encodes the result as JPEG.
     *
     * @param inputData    raw bytes of any {@link ImageIO}-supported format
     * @param targetWidth  maximum output width in pixels
     * @param targetHeight maximum output height in pixels
     * @param jpegQuality  JPEG compression quality in the range {@code [0.0, 1.0]}
     * @return JPEG-encoded byte array of the resized image
     * @throws ImageProcessingException if decoding, scaling, or encoding fails
     */
    public byte[] resizeAndCompress(byte[] inputData, int targetWidth, int targetHeight,
                                    float jpegQuality) {
        if (inputData == null || inputData.length == 0) {
            throw new ImageProcessingException("Input image data is empty");
        }

        try {
            BufferedImage source = ImageIO.read(new ByteArrayInputStream(inputData));
            if (source == null) {
                throw new ImageProcessingException("ImageIO could not decode the provided bytes");
            }

            BufferedImage resized = scaleDown(source, targetWidth, targetHeight);
            byte[] result = encodeJpeg(resized, jpegQuality);

            log.debugf("Processed image: %dx%d → %dx%d  (%.0f%% quality, %,d bytes out)",
                    source.getWidth(), source.getHeight(),
                    resized.getWidth(), resized.getHeight(),
                    jpegQuality * 100, result.length);

            return result;

        } catch (IOException e) {
            throw new ImageProcessingException("I/O error during image processing", e);
        }
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    /**
     * Scales {@code source} so that it fits within {@code maxW × maxH},
     * preserving the aspect ratio. Images that are already smaller than the
     * target are returned at their original size (no upscaling).
     */
    private BufferedImage scaleDown(BufferedImage source, int maxW, int maxH) {
        int srcW = source.getWidth();
        int srcH = source.getHeight();

        double scale = Math.min(1.0, Math.min((double) maxW / srcW, (double) maxH / srcH));

        if (scale == 1.0) {
            // No resizing needed; convert to TYPE_INT_RGB to strip alpha (JPEG cannot carry it).
            return ensureRgb(source);
        }

        int newW = (int) Math.round(srcW * scale);
        int newH = (int) Math.round(srcH * scale);

        BufferedImage output = new BufferedImage(newW, newH, BufferedImage.TYPE_INT_RGB);
        Graphics2D g = output.createGraphics();
        try {
            g.setRenderingHint(RenderingHints.KEY_INTERPOLATION,
                    RenderingHints.VALUE_INTERPOLATION_BILINEAR);
            g.setRenderingHint(RenderingHints.KEY_RENDERING,
                    RenderingHints.VALUE_RENDER_QUALITY);
            g.setRenderingHint(RenderingHints.KEY_ANTIALIASING,
                    RenderingHints.VALUE_ANTIALIAS_ON);
            // Fill white background (handles transparent PNGs gracefully)
            g.setColor(Color.WHITE);
            g.fillRect(0, 0, newW, newH);
            g.drawImage(source, 0, 0, newW, newH, null);
        } finally {
            g.dispose();
        }
        return output;
    }

    /** Ensures the image is in RGB mode (JPEG encoder does not support alpha). */
    private BufferedImage ensureRgb(BufferedImage img) {
        if (img.getType() == BufferedImage.TYPE_INT_RGB) {
            return img;
        }
        BufferedImage rgb = new BufferedImage(img.getWidth(), img.getHeight(),
                BufferedImage.TYPE_INT_RGB);
        Graphics2D g = rgb.createGraphics();
        try {
            g.setColor(Color.WHITE);
            g.fillRect(0, 0, img.getWidth(), img.getHeight());
            g.drawImage(img, 0, 0, null);
        } finally {
            g.dispose();
        }
        return rgb;
    }

    /** Encodes {@code image} as JPEG with the given quality level. */
    private byte[] encodeJpeg(BufferedImage image, float quality) throws IOException {
        Iterator<ImageWriter> writers = ImageIO.getImageWritersByFormatName("jpeg");
        if (!writers.hasNext()) {
            throw new ImageProcessingException("No JPEG ImageWriter available in this JVM");
        }
        ImageWriter writer = writers.next();
        ImageWriteParam param = writer.getDefaultWriteParam();
        param.setCompressionMode(ImageWriteParam.MODE_EXPLICIT);
        param.setCompressionQuality(Math.max(0.0f, Math.min(1.0f, quality)));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (MemoryCacheImageOutputStream mos = new MemoryCacheImageOutputStream(out)) {
            writer.setOutput(mos);
            writer.write(null, new IIOImage(image, null, null), param);
        } finally {
            writer.dispose();
        }
        return out.toByteArray();
    }

    // ── Exception ─────────────────────────────────────────────────────────────

    public static class ImageProcessingException extends RuntimeException {
        public ImageProcessingException(String message) {
            super(message);
        }
        public ImageProcessingException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
