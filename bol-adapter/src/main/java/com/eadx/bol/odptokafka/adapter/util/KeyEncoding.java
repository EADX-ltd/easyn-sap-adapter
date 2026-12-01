package com.eadx.bol.odptokafka.adapter.util;

import com.eadx.bol.odptokafka.common.util.CommonConstants;
import com.eadx.bol.odptokafka.common.util.Execution;
import io.lktk.NativeBLAKE3;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.StringJoiner;
import java.util.function.Supplier;

import static com.eadx.bol.odptokafka.common.util.CommonConstants.KEY_SEPARATOR;

/**
 * Turns the key fields of a record into its message key: converts each field to text, encodes the parts into one
 * unambiguous string and hashes it with BLAKE3. The key extractors call it.
 */
public final class KeyEncoding {

    private KeyEncoding() {
    }

    /**
     * The string form of a mapped property. Null in gives null out, so an absent property stays absent.
     *
     * @param prop the property value, may be null
     * @return {@code prop.toString()}, or {@code null} when {@code prop} is null
     */
    public static String convertToString(Object prop) {
        return prop == null ? null : prop.toString();
    }

    /**
     * Encodes the parts of a composite key into one string so that no two different part lists give the
     * same key. In each part every {@code \} becomes {@code \\}, then every {@code .} becomes {@code \.};
     * a null part is written as an empty part (null and empty are both SAP's initial value); the parts
     * are joined with {@link CommonConstants#KEY_SEPARATOR}. A key whose parts hold no {@code .} and no
     * {@code \} is the plain dotted join of its parts, a null part written empty.
     */
    public static String encodeKey(String... parts) {
        StringJoiner key = new StringJoiner(KEY_SEPARATOR);
        for (String part : parts) {
            key.add(part == null ? "" : part.replace("\\", "\\\\").replace(".", "\\."));
        }
        return key.toString();
    }

    /**
     * Returns the BLAKE3 hash of the UTF-8 bytes of {@code input} as lower-case hex.
     *
     * @param input the text to hash
     * @return the hash in hex
     */
    public static String calculateBlake3Hash(String input) {
        return calculateBlake3Hash(input, NativeBLAKE3::new);
    }

    static String calculateBlake3Hash(String input, Supplier<NativeBLAKE3> hasherFactory) {
        NativeBLAKE3 hasher = hasherFactory.get();
        try {
            hasher.initDefault();
            hasher.update(input.getBytes(StandardCharsets.UTF_8));
            byte[] out = Execution.callThrowing(hasher::getOutput);
            return HexFormat.of().formatHex(out);
        } finally {
            hasher.close();
        }
    }
}
