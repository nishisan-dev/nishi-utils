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
 * Resposta de um storage node a um comando do registrador de época (8.16.0, §3).
 *
 * @param outcome  resultado
 * @param ceiling  teto do nó depois do pedido ({@code 0} em {@link Outcome#FAILED})
 * @param register registrador do nó depois do pedido; {@code null} só em {@link Outcome#FAILED}
 */
public record WriterEpochReply(Outcome outcome, long ceiling, WriterEpochRegister register) {

    /** Resultado de um pedido ao registrador (tabela da §3). */
    public enum Outcome {
        /** {@code READ}, {@code SYNC} ou {@code RESET} atendido. */
        OK,
        /** {@code PROMISE} ou {@code ACCEPT} aceito e gravado com fsync. */
        ACCEPTED,
        /** {@code PREPARE} prometido e gravado com fsync; o registrador traz o valor aceito do slot, se houver. */
        PROMISED,
        /** Ballot ou intervalo não supera o teto; {@code ceiling} traz o teto atual. */
        REJECTED,
        /** O nó já está num slot posterior (ou no mesmo slot, comprometido) da mesma linhagem. */
        NEWER,
        /** O nó não está no estado que o pedido exige (não utilizável, não aceitador, encarnação ou prior divergente). */
        STALE,
        /** O nó tem configuração de outra linhagem. */
        FOREIGN,
        /** O nó está em {@code mv = 0} cercado por outra linhagem. */
        FENCED,
        /** A configuração do {@code SYNC} não lista o nó com a encarnação dele. */
        NOT_MEMBER,
        /** A gravação falhou: o nó fica fora do registrador até reiniciar. */
        FAILED
    }

    public WriterEpochReply {
        Objects.requireNonNull(outcome, "outcome");
    }

    /** Resposta {@link Outcome#FAILED}. */
    public static WriterEpochReply failed() {
        return new WriterEpochReply(Outcome.FAILED, 0L, null);
    }
}
