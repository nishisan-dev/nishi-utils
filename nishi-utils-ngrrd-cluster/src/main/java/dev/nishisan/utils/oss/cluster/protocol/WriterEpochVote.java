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

package dev.nishisan.utils.oss.cluster.protocol;

import java.util.Objects;

/**
 * Resposta de um storage node a {@link Commands#WRITER_EPOCH_PROMISE}, {@link Commands#WRITER_EPOCH_READ} e
 * {@link Commands#WRITER_EPOCH_SYNC} (8.16.0, §3.3.6).
 *
 * <p>Só as respostas {@link Outcome#ACCEPTED} (no {@code PROMISE}) e {@link Outcome#OK} (no {@code READ} e no
 * {@code SYNC}) contam para a maioria. Um nó que ainda não fez o bootstrap responde {@link Outcome#ABSENT}
 * ou {@link Outcome#CORRUPT}, nunca um teto.</p>
 *
 * @param outcome resultado
 * @param ceiling teto de época do nó depois do pedido; {@code 0} num nó sem teto válido
 */
public record WriterEpochVote(Outcome outcome, long ceiling) {

    /** Resultado de um pedido ao registrador de época de um storage node. */
    public enum Outcome {
        /** {@code PROMISE} aceito: o teto agora é o fim do intervalo, já gravado com fsync. */
        ACCEPTED,
        /** {@code PROMISE} recusado: {@code rangeStart <= ceiling}; {@code ceiling} traz o teto atual. */
        REJECTED,
        /** {@code READ} ou {@code SYNC} atendido; {@code ceiling} é o teto durável. */
        OK,
        /** O nó não tem arquivo de teto (nó novo ou arquivo perdido) e ainda não fez o bootstrap. */
        ABSENT,
        /** O arquivo de teto do nó está ilegível (CRC ou versão) e o bootstrap ainda não o reparou. */
        CORRUPT,
        /** A gravação falhou: o pedido não ficou durável e a resposta não conta para a maioria. */
        FAILED
    }

    public WriterEpochVote {
        Objects.requireNonNull(outcome, "outcome");
    }
}
