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

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;

import java.time.Duration;

/**
 * Buffer de escrita consumido por {@link RemoteSeriesHandle} — isola a
 * dependência de {@link WriteDispatcher} (threads e pool próprios) para
 * permitir um fake nos testes unitários do handle.
 */
public interface WriteBuffer {

    /**
     * Enfileira {@code write}, admitida por {@code context}, no buffer do dono da série. {@code ownerNodeId} é o dono que
     * o escritor conhece: só uma dica, porque a rota da série pode já ter outro. A amostra leva a época de
     * {@code context} no instante da admissão, e o contexto fica ligado à rota. A rota é efêmera: sem nada em andamento
     * ela sai sozinha, e esta chamada a recria.
     *
     * @throws NgrrdClusterException {@link ErrorCode#CLOSED} se {@code context} não admite mais escrita
     */
    void enqueue(String ownerNodeId, SeriesWrite write, WriterContext context);

    /** Explicit open starts a distinct admission/barrier generation. */
    default void beginGeneration(String key, String generation, String owner) { }

    /**
     * Como {@link #beginGeneration(String, String, String)}, ligando {@code holder} à rota da série. Só escritores são
     * holders; um handle somente leitura passa {@code null} e nunca cria rota.
     */
    default void beginGeneration(String key, String generation, String owner, WriterContext holder) {
        beginGeneration(key, generation, owner);
    }

    /**
     * Como {@link #beginGeneration(String, String, String, WriterContext)}, depois de um {@code OPEN} aceito com o epoch
     * do escritor {@code writerEpoch} ({@code 0} = sem epoch; 8.16.0, cerca por escritor). Um epoch maior que o da rota
     * passa a ser o dela e limpa a rota terminal pela cerca; nunca abaixa o epoch da rota.
     */
    default void beginGeneration(String key, String generation, String owner, WriterContext holder, long writerEpoch) {
        beginGeneration(key, generation, owner, holder);
    }

    /**
     * Antes de um {@code OPEN} com epoch {@code newEpoch} maior que o da rota (D31): espera, dentro de
     * {@code deadline} e sem lançar por falha nem por prazo, o desfecho das amostras da geração já admitidas sob o
     * epoch anterior. Devolve quantas concluíram na espera.
     */
    default long drainBeforeEpochRaise(String key, String generation, long newEpoch, BarrierDeadline deadline) {
        return 0L;
    }

    /**
     * Torna terminal pela cerca ({@code FENCED} ou {@code UNSUPPORTED_BY_NODE}), decidida sob {@code epoch}, a rota da
     * geração {@code generation} de {@code key}: admissões novas lançam {@code code}, e as amostras pendentes do epoch
     * dela falham sem envio. Um {@code epoch} menor que o da rota (reabertura velha) não muda nada.
     */
    default void fenceRoute(String key, String generation, ErrorCode code, String message, long epoch) { }

    /**
     * O dono {@code owner} respondeu {@code OK} sem confirmar a cerca da série com epoch {@code writerEpoch} (D40):
     * registra a série como não cercada e avisa. Devolve {@code true} se a política exige a cerca
     * ({@code client.requireFencing}); nesse caso a rota já ficou terminal com {@code UNSUPPORTED_BY_NODE}.
     */
    default boolean noteUnfenced(String key, String generation, String owner, long writerEpoch, String via) {
        return false;
    }

    /**
     * O holder deixou de usar a rota atual da série; rota sem holder e ociosa sai do mapa na hora. Quem fecha precisa
     * deixar o contexto inadmissível antes, senão uma escrita concorrente dele recria a rota.
     */
    default void endGeneration(String key, String generation, WriterContext holder) { }

    /**
     * Espera as escritas já admitidas da geração. Sem rota no mapa porque ela saiu ociosa, não há nenhuma pendente e volta
     * na hora; se ela saiu por troca de geração e os contextos dela ainda estão sendo avisados, lança {@code CLOSED}.
     */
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
