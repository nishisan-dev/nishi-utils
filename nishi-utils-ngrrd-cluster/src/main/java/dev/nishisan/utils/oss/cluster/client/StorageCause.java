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

package dev.nishisan.utils.oss.cluster.client;

import java.util.regex.Pattern;

/** Causa de uma recusa mandada pelo storage, pronta para um log ou uma mensagem de erro: uma linha, de tamanho limitado. */
final class StorageCause {

    private static final Pattern CONTROL = Pattern.compile("\\p{Cntrl}+");

    /** Teto de caracteres da causa. */
    static final int MAX_LENGTH = 300;

    private StorageCause() {
    }

    /** {@code "; causa: ..."}, ou vazio sem causa. */
    static String suffix(String message) {
        String cause = clip(message);
        return cause == null ? "" : "; causa: " + cause;
    }

    /** {@code message} numa linha só, cortada em {@link #MAX_LENGTH} caracteres; {@code null} se vazia. */
    static String clip(String message) {
        if (message == null || message.isBlank()) {
            return null;
        }
        // O corte vem antes da troca, para não percorrer uma mensagem enorme; nunca parte um par substituto.
        String kept = message;
        if (message.length() > MAX_LENGTH) {
            int end = Character.isHighSurrogate(message.charAt(MAX_LENGTH - 1)) ? MAX_LENGTH - 1 : MAX_LENGTH;
            kept = message.substring(0, end) + "...";
        }
        return CONTROL.matcher(kept).replaceAll(" ").strip();
    }
}
