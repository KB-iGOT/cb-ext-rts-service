package com.igot.cb.websocket.auth;

import com.google.zxing.BarcodeFormat;
import com.google.zxing.EncodeHintType;
import com.google.zxing.WriterException;
import com.google.zxing.common.BitMatrix;
import com.google.zxing.qrcode.QRCodeWriter;
import com.google.zxing.qrcode.decoder.ErrorCorrectionLevel;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import javax.imageio.ImageIO;

/**
 * The QR of a join link as a PNG data URI ("data:image/png;base64,…"), for the portal to show as is (qrImage). CPU
 * work (a few ms): callers run it off the event loop. Error correction M, 1-module quiet zone.
 */
public final class QrImages {

    static final String DATA_URI_PREFIX = "data:image/png;base64,";
    static final String PNG = "png";
    static final int MIN_SIZE = 100;
    static final int MAX_SIZE = 1000;
    private static final Map<EncodeHintType, Object> HINTS = Map.of(
            EncodeHintType.ERROR_CORRECTION, ErrorCorrectionLevel.M,
            EncodeHintType.CHARACTER_SET, StandardCharsets.UTF_8.name(),
            EncodeHintType.MARGIN, 1);
    private static final int BLACK = 0xFF000000;
    private static final int WHITE = 0xFFFFFFFF;

    static {
        ImageIO.setUseCache(false); // encode in memory; no temp files
    }

    private QrImages() {
    }

    /** size: width = height in pixels, kept within [100, 1000]. */
    public static String pngDataUri(String text, int size) {
        int px = Math.max(MIN_SIZE, Math.min(MAX_SIZE, size));
        try {
            BitMatrix m = new QRCodeWriter().encode(text, BarcodeFormat.QR_CODE, px, px, HINTS);
            BufferedImage img = new BufferedImage(m.getWidth(), m.getHeight(), BufferedImage.TYPE_BYTE_BINARY);
            for (int y = 0; y < m.getHeight(); y++) {
                for (int x = 0; x < m.getWidth(); x++) {
                    img.setRGB(x, y, m.get(x, y) ? BLACK : WHITE);
                }
            }
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            ImageIO.write(img, PNG, out);
            return DATA_URI_PREFIX + Base64.getEncoder().encodeToString(out.toByteArray());
        } catch (WriterException e) {
            throw new IllegalArgumentException("QR encode failed", e);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
