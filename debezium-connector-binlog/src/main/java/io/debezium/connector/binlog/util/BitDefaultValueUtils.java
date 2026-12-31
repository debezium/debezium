/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog.util;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Set;
import java.util.function.UnaryOperator;

/**
 * Converts BIT default literals while their numeric, binary, or string representation is still known.
 */
public final class BitDefaultValueUtils {

    public static final BigInteger UNSIGNED_LONG_MAX = BigInteger.ONE.shiftLeft(Long.SIZE).subtract(BigInteger.ONE);

    // The binlog client reads literals with these introducers like the statement around them, as the bytes of a UTF-16 or
    // UTF-32 literal can contain escape sequences and the other character sets have no Java equivalent.
    private static final Set<String> NOT_DECODED_BY_CLIENT = Set.of("binary", "ucs2", "utf16", "utf16le", "utf32",
            "armscii8", "dec8", "geostd8", "hp8", "keybcs2", "swe7");

    private BitDefaultValueUtils() {
    }

    public static String asBinaryString(BigInteger value) {
        // Negative defaults accepted by BIT(64) retain their unsigned 64-bit representation.
        return value.and(UNSIGNED_LONG_MAX).toString(2);
    }

    public static BigInteger parseNumber(String value, boolean approximate) {
        if (approximate) {
            // Truncate approximate numbers, clamping to the signed long range as MySQL does.
            // MariaDB callers must reject out-of-range values before using this conversion.
            return BigInteger.valueOf((long) Double.parseDouble(value));
        }
        return new BigDecimal(value).setScale(0, RoundingMode.HALF_UP).toBigIntegerExact();
    }

    public static BigInteger parseBinaryLiteral(String literal, int radix) {
        final var digits = literal.endsWith("'") ? literal.substring(2, literal.length() - 1) : literal.substring(2);
        return digits.isEmpty() ? BigInteger.ZERO : new BigInteger(digits, radix);
    }

    /**
     * Restores the bytes of a string literal with a character set introducer, which the server stores in a BIT column as they are.
     * The binlog client reads such a literal in the character set that the introducer names, not in the one of the statement.
     *
     * @param text the content of the literal
     * @param introducer the introducer, such as {@code _latin1}
     * @param statementCharset the character set of the statement, for literals that the client does not read in their own one
     * @param javaEncodings resolves the name of a MySQL or MariaDB character set to its Java encoding
     * @return the bytes of the literal
     */
    public static byte[] encodeIntroducedLiteral(String text, String introducer, Charset statementCharset, UnaryOperator<String> javaEncodings) {
        final var charsetName = introducer.substring(1).toLowerCase(Locale.ROOT);
        if (NOT_DECODED_BY_CLIENT.contains(charsetName)) {
            return text.getBytes(statementCharset);
        }
        final var encoding = javaEncodings.apply(charsetName);
        final var bytes = text.getBytes(encoding == null ? StandardCharsets.UTF_8 : Charset.forName(encoding));
        if ("latin1".equals(charsetName)) {
            // Windows-1252 leaves five bytes undefined, which the server and the client map to the control characters with the same code.
            for (int index = 0; index < bytes.length; index++) {
                final char character = text.charAt(index);
                if (character >= 0x80 && character < 0xA0) {
                    bytes[index] = (byte) character;
                }
            }
        }
        return bytes;
    }

    public static String unquote(String literal, boolean backslashEscapes) {
        final var result = new StringBuilder();
        final char quote = literal.charAt(0);
        for (int index = 1; index < literal.length() - 1; index++) {
            final char character = literal.charAt(index);
            if (character == quote && index + 1 < literal.length() - 1 && literal.charAt(index + 1) == quote) {
                result.append(quote);
                index++;
            }
            else if (character == '\\' && backslashEscapes && index + 1 < literal.length() - 1) {
                final char escaped = literal.charAt(++index);
                switch (escaped) {
                    case '0' -> result.append('\0');
                    case 'b' -> result.append('\b');
                    case 'n' -> result.append('\n');
                    case 'r' -> result.append('\r');
                    case 't' -> result.append('\t');
                    case 'Z' -> result.append('\u001a');
                    case '%', '_' -> result.append('\\').append(escaped);
                    default -> result.append(escaped);
                }
            }
            else {
                result.append(character);
            }
        }
        return result.toString();
    }
}
