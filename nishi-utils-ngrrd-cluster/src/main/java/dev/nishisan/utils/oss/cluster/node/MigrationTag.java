/*
 *  Copyright (C) 2020-2025 Lucas Nishimura <lucas.nishimura at gmail.com>
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU General Public License for more details.
 *
 *  You should have received a copy of the GNU General Public License
 *  along with this program.  If not, see <https://www.gnu.org/licenses/>
 */

package dev.nishisan.utils.oss.cluster.node;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;

/**
 * Identidade compacta de uma migração na custódia durável (8.16.0, marca "cedida"): os primeiros 8 bytes do SHA-256
 * do {@code migrationId} em UTF-8. O valor {@code 0} é reservado para "nenhuma migração" e vira {@code 1}.
 */
public final class MigrationTag {

    private MigrationTag() {
    }

    /** Tag da migração {@code migrationId}; nunca {@code 0}. */
    public static long of(String migrationId) {
        Objects.requireNonNull(migrationId, "migrationId");
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(migrationId.getBytes(StandardCharsets.UTF_8));
            long tag = ByteBuffer.wrap(digest, 0, Long.BYTES).getLong();
            return tag == 0L ? 1L : tag;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponível na JVM", e);
        }
    }

    /** Impressão de 64 bits de uma imagem: os primeiros 8 bytes do SHA-256 dela, nunca {@code 0}. */
    public static long image(byte[] image) {
        Objects.requireNonNull(image, "image");
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(image);
            long value = ByteBuffer.wrap(digest, 0, Long.BYTES).getLong();
            return value == 0L ? 1L : value;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponível na JVM", e);
        }
    }
}
