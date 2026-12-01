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

import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;

import java.time.Duration;

/**
 * Buffer de escrita consumido por {@link RemoteSeriesHandle} — isola a
 * dependência de {@link WriteDispatcher} (threads e pool próprios) para
 * permitir um fake nos testes unitários do handle.
 */
public interface WriteBuffer {

    /** Enfileira {@code write} no buffer do nó {@code ownerNodeId}. */
    void enqueue(String ownerNodeId, SeriesWrite write);

    /** Explicit open starts a distinct admission/barrier generation. */
    default void beginGeneration(String key, String generation, String owner) { }

    /**
     * Como {@link #beginGeneration(String, String, String)}, registrando {@code holder} como dono da rota da
     * série. Só handles graváveis são holders; um handle somente leitura passa {@code null} e nunca cria rota.
     */
    default void beginGeneration(String key, String generation, String owner, Object holder) {
        beginGeneration(key, generation, owner);
    }

    /** O holder deixou de usar a rota; rota sem holder e ociosa sai do mapa. */
    default void endGeneration(String key, String generation, Object holder) { }

    default void checkGeneration(String key, String generation) { }
    default void flushGenerationSync(String key, String generation, String owner, Duration wait) {
        flushSeriesSync(key, owner, wait);
    }

    /**
     * Como {@link #flushGenerationSync(String, String, String, Duration)}, com o prazo da operação do handle
     * ({@code flush}/{@code checkpoint}): a espera consulta {@code deadline} a cada volta, com o dono atual das
     * escritas, e o prazo pode crescer no meio (manutenção do dono). Implementações sem essa consulta esperam o que
     * resta do prazo agora.
     */
    default void flushGenerationSync(String key, String generation, String owner, BarrierDeadline deadline) {
        flushGenerationSync(key, generation, owner, Duration.ofNanos(Math.max(0L, deadline.remainingNanos(owner))));
    }

    /**
     * Prazo da espera por escritas admitidas, consultado a cada volta da espera.
     */
    interface BarrierDeadline {

        /**
         * Nanossegundos restantes, em base monotônica, dado o dono atual das escritas (que pode estender o prazo);
         * zero ou negativo = esgotado.
         */
        long remainingNanos(String owner);

        /** Exceção lançada quando o prazo se esgota. */
        NgrrdClusterException expired();
    }

    /** Força o flush do buffer de {@code ownerNodeId} e espera sua conclusão, com o prazo padrão do dispatcher. */
    void flushNodeSync(String ownerNodeId);

    /**
     * Como {@link #flushNodeSync(String)}, mas com um teto explícito em vez do prazo padrão do
     * dispatcher — usado por {@code DefaultNgrrdClusterClient.close()} para respeitar um orçamento
     * TOTAL compartilhado entre vários handles (O1).
     */
    void flushNodeSync(String ownerNodeId, Duration maxWait);
    /**
     * Waits for writes already admitted for this series, regardless of redirects. A permanent
     * write failure must be reported instead of allowing a checkpoint to claim durability.
     * Implementations without per-series tracking can conservatively drain the whole node.
     */
    default void flushSeriesSync(String seriesKey, String ownerNodeId) {
        flushNodeSync(ownerNodeId);
    }

    /** Per-series barrier sharing the caller's total timeout budget. */
    default void flushSeriesSync(String seriesKey, String ownerNodeId, Duration maxWait) {
        flushNodeSync(ownerNodeId, maxWait);
    }
}
