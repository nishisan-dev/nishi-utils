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

import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

/**
 * Cerca por escritor no storage node (8.16, §3.3.1, D7/D27): o maior {@code writerEpoch} visto por série e geração,
 * guardado na entrada do journal de lifecycle.
 *
 * <p>Todas as decisões rodam sob o stripe da série, então são linearizáveis por série. Um OPEN que sobe o epoch o
 * publica na hora em {@code pendingEpochs} (vale em memória para as escritas seguintes) e pede a durabilidade ao
 * {@link BindingCommitter} em modo síncrono; o OK do OPEN só sai depois do {@code fsync} (o chamador espera o future
 * fora do stripe). Nenhuma resposta OK se apoia num epoch ainda não durável (D27): um OPEN com o mesmo epoch pendente
 * espera o mesmo future, e o {@code WRITE_BATCH} compara o epoch pedido com o epoch <strong>durável</strong> — se for
 * maior, a escrita o adota no {@code putAll} de {@code receipts()}, que faz o {@code fsync}. Uma falha de I/O no commit
 * mantém o epoch pendente em memória: isso só cerca mais.</p>
 */
public final class WriterFencing {

    /** Política para escrita sem epoch numa série que já viu epoch ({@code ngrrd.fencing.unfencedWrites}). */
    public enum UnfencedWrites {
        /** Responde {@code FENCED} ao cliente 8.16 (pedido com {@code writerEpochs}) e {@code ERROR} ao 8.15. */
        REJECT,
        /** Aceita a escrita. */
        ACCEPT;

        /** Lê o valor sem diferenciar maiúsculas de minúsculas. */
        public static UnfencedWrites parse(String raw) {
            Objects.requireNonNull(raw, "unfencedWrites");
            try {
                return valueOf(raw.trim().toUpperCase(java.util.Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("valor inválido '" + raw + "': use REJECT ou ACCEPT", e);
            }
        }
    }

    /** Epoch publicado em memória e ainda não durável. */
    private record PendingEpoch(String generationId, long epoch, CompletableFuture<Void> durable) {
    }

    /**
     * Decisão do OPEN.
     *
     * @param fenced  {@code true} quando o epoch pedido é menor que o corrente
     * @param epoch   epoch corrente depois da decisão ({@code storedEpoch} no {@code FENCED})
     * @param durable future que conclui quando {@code epoch} fica durável; {@code null} se já é
     */
    public record OpenDecision(boolean fenced, long epoch, CompletableFuture<Void> durable) {
    }

    /**
     * Decisão de uma série do {@code WRITE_BATCH}.
     *
     * @param status  {@code null} aceita; senão {@link SeriesStatus#FENCED} ou {@link SeriesStatus#ERROR}
     * @param adopt   epoch a adotar no {@code receipts()} ({@code 0} = nenhum)
     * @param message mensagem da recusa
     */
    public record WriteDecision(SeriesStatus status, long adopt, String message) {
        static final WriteDecision ACCEPT = new WriteDecision(null, 0L, null);
    }

    private final SeriesLifecycleJournal journal;
    private final BindingCommitter committer;
    private final UnfencedWrites unfencedWrites;
    private final ConcurrentMap<String, PendingEpoch> pendingEpochs = new ConcurrentHashMap<>();
    private final LongAdder rejectedWrites = new LongAdder();
    private final LongAdder rejectedOpens = new LongAdder();
    private final LongAdder epochRaises = new LongAdder();
    private final LongAdder epochAdoptedOnWrite = new LongAdder();
    private final LongAdder legacyRejected = new LongAdder();
    /** Lotes {@code WRITE_BATCH} que trouxeram a época padrão {@code batchWriterEpoch} (forma compacta, 8.17). */
    private final LongAdder batchEpochBatches = new LongAdder();
    /**
     * Gancho <strong>só para teste</strong>: roda logo depois de cada leitura da entrada do journal feita pela cerca
     * (simula um commit do {@link BindingCommitter} que termina nesse instante). Nulo em produção. Não é
     * {@code volatile} de propósito (a leitura fica no caminho quente da escrita, uma por série de cada lote): só é
     * definido pela mesma thread que chama a cerca, nunca por outra.
     */
    Consumer<String> afterEntryRead;
    /**
     * Gancho <strong>só para teste</strong>: roda logo depois de cada leitura do epoch pendente feita pela cerca, antes
     * da leitura da entrada do journal (simula um commit que termina entre as duas leituras). Mesmas regras de
     * {@link #afterEntryRead}: nulo em produção, sem {@code volatile}, definido na thread que chama a cerca.
     */
    Consumer<String> afterPendingRead;

    public WriterFencing(SeriesLifecycleJournal journal, BindingCommitter committer, UnfencedWrites unfencedWrites) {
        this.journal = Objects.requireNonNull(journal, "journal");
        this.committer = Objects.requireNonNull(committer, "committer");
        this.unfencedWrites = Objects.requireNonNull(unfencedWrites, "unfencedWrites");
    }

    /** Epoch pendente da série; roda o gancho de teste logo depois da leitura. */
    private PendingEpoch pending(String seriesKey) {
        PendingEpoch pending = pendingEpochs.get(seriesKey);
        Consumer<String> hook = afterPendingRead;
        if (hook != null) hook.accept(seriesKey);
        return pending;
    }

    /** Entrada do journal da série; roda o gancho de teste logo depois da leitura. */
    private SeriesLifecycleJournal.Entry entry(String seriesKey) {
        SeriesLifecycleJournal.Entry entry = journal.get(seriesKey);
        Consumer<String> hook = afterEntryRead;
        if (hook != null) hook.accept(seriesKey);
        return entry;
    }

    /** Política configurada para escritas sem epoch. */
    public UnfencedWrites unfencedWrites() {
        return unfencedWrites;
    }

    /** Epoch corrente da série na geração da entrada {@code ACTIVE}: o máximo entre o durável e o pendente. */
    public long currentEpoch(String seriesKey) {
        PendingEpoch pending = pending(seriesKey);
        SeriesLifecycleJournal.Entry entry = entry(seriesKey);
        return entry == null ? 0L : current(pending, entry);
    }

    /**
     * Máximo entre o epoch durável da entrada e o pendente da mesma geração. O pendente tem de ser lido
     * <strong>antes</strong> da entrada: ele só sai de {@code pendingEpochs} depois que o commit gravou o epoch no
     * journal (ou o descartou por geração substituída), e sob o stripe nenhum pendente novo aparece. Lido primeiro, ou
     * ele ainda vale, ou a entrada lida depois já traz o epoch dele. Na ordem inversa, um commit que terminasse entre
     * as duas leituras devolveria o durável antigo e deixaria passar um escritor de epoch menor.
     */
    private static long current(PendingEpoch pending, SeriesLifecycleJournal.Entry entry) {
        long inMemory = pending != null && pending.generationId().equals(entry.generationId()) ? pending.epoch() : 0L;
        return Math.max(entry.writerEpoch(), inMemory);
    }

    /**
     * Gate do OPEN, sob o stripe, depois de {@code beforeOpen} e antes de mexer na imagem. Sem epoch (nulo ou
     * {@code <= 0}), aceita sem mudar nada.
     */
    public OpenDecision onOpen(String seriesKey, Long requested) {
        // Pendente antes da entrada (ver current); a mesma leitura decide o reaproveitamento do future abaixo.
        PendingEpoch pending = pending(seriesKey);
        SeriesLifecycleJournal.Entry entry = entry(seriesKey);
        if (entry == null || entry.phase() != SeriesLifecycleJournal.Phase.ACTIVE) {
            return new OpenDecision(false, 0L, null);
        }
        long stored = current(pending, entry);
        if (requested == null || requested <= 0) {
            return new OpenDecision(false, stored, null);
        }
        long epoch = requested;
        if (epoch < stored) {
            rejectedOpens.increment();
            return new OpenDecision(true, stored, null);
        }
        if (epoch == entry.writerEpoch()) {
            return new OpenDecision(false, epoch, null);
        }
        if (pending != null && pending.generationId().equals(entry.generationId()) && pending.epoch() == epoch
                && !pending.durable().isCompletedExceptionally()) {
            // D27: o retry com o epoch pendente espera o mesmo fsync antes de responder. Um future já falho (I/O no
            // commit) não é reaproveitado: o retry reenvia o pedido, e o OK continua dependendo de um fsync novo.
            return new OpenDecision(false, epoch, pending.durable());
        }
        CompletableFuture<Void> durable = committer.submit(seriesKey,
                new SeriesLifecycleJournal.BindingUpdate(entry.generationId(), null, epoch), true);
        PendingEpoch raised = new PendingEpoch(entry.generationId(), epoch, durable);
        pendingEpochs.put(seriesKey, raised);
        epochRaises.increment();
        durable.whenComplete((ignored, failure) -> {
            // Falha de I/O: o epoch continua valendo em memória (só cerca mais). Geração substituída: sai.
            if (failure == null || failure instanceof BindingCommitter.StaleBindingException
                    || failure.getCause() instanceof BindingCommitter.StaleBindingException) {
                pendingEpochs.remove(seriesKey, raised);
            }
        });
        return new OpenDecision(false, epoch, durable);
    }

    /**
     * Gate de uma série do {@code WRITE_BATCH}, sob o stripe, depois do gate de lifecycle e antes de {@code receipts()}.
     *
     * @param epoch               epoch do lote para a série; nulo ou {@code <= 0} = escrita sem epoch
     * @param requestHasEpochs se o pedido trouxe o campo {@code writerEpochs} (mesmo vazio): cliente 8.16
     */
    public WriteDecision onWrite(String seriesKey, Long epoch, boolean requestHasEpochs) {
        // Pendente antes da entrada (ver current).
        PendingEpoch pending = pending(seriesKey);
        SeriesLifecycleJournal.Entry entry = entry(seriesKey);
        if (entry == null) {
            // Alcançável: série com placement ACTIVE(self) e handle aberto, mas sem entrada no journal (a escrita
            // chega sem um OPEN que passe por beforeOpen, ex.: série aberta antes do journal de lifecycle). Nesse
            // caso receipts() cria a entrada inicial (SeriesLifecycleService.receipts, "entry == null"); com epoch, a
            // escrita adota-o nesse mesmo putAll, e o eco do lote (writerEpochsHonored) continua verdadeiro: sem isso
            // a série ficaria com epoch 0 e um escritor de epoch menor seria aceito. Só chega aqui uma escrita da
            // geração do placement atual: a de outra geração já foi recusada por gateWithoutEntry, sem semear a
            // entrada da geração nova (D7).
            return epoch != null && epoch > 0 ? new WriteDecision(null, epoch, null) : WriteDecision.ACCEPT;
        }
        long stored = current(pending, entry);
        if (epoch == null || epoch <= 0) {
            if (stored == 0 || unfencedWrites == UnfencedWrites.ACCEPT) {
                return WriteDecision.ACCEPT;
            }
            String message = fencedMessage(seriesKey, 0L, stored);
            if (requestHasEpochs) {
                rejectedWrites.increment();
                return new WriteDecision(SeriesStatus.FENCED, 0L, message);
            }
            // A3/D8: um cliente 8.15 leria FENCED como nulo e quebraria a resposta; ERROR é falha final sem reenvio.
            legacyRejected.increment();
            return new WriteDecision(SeriesStatus.ERROR, 0L, message);
        }
        if (epoch < stored) {
            rejectedWrites.increment();
            return new WriteDecision(SeriesStatus.FENCED, 0L, fencedMessage(seriesKey, epoch, stored));
        }
        // Maior que o durável (inclusive igual ao pendente): a escrita adota o epoch no fsync de receipts().
        return epoch > entry.writerEpoch() ? new WriteDecision(null, epoch, null) : WriteDecision.ACCEPT;
    }

    /** Conta epochs adotados por escritas já duráveis em {@code receipts()}. */
    void recordAdopted(int series) {
        if (series > 0) epochAdoptedOnWrite.add(series);
    }

    /** Conta um {@code WRITE_BATCH} na forma compacta (com {@code batchWriterEpoch}). */
    void recordBatchEpochBatch() {
        batchEpochBatches.increment();
    }

    /** {@code FENCED série=<k> epoch=<e> atual=<stored>}. */
    static String fencedMessage(String seriesKey, long epoch, long stored) {
        return "FENCED série=" + seriesKey + " epoch=" + epoch + " atual=" + stored;
    }

    /** Métricas {@code fencing.*}. */
    public Map<String, Long> metrics() {
        Map<String, Long> metrics = new LinkedHashMap<>();
        metrics.put("fencing.rejectedWrites", rejectedWrites.sum());
        metrics.put("fencing.rejectedOpens", rejectedOpens.sum());
        metrics.put("fencing.epochRaises", epochRaises.sum());
        metrics.put("fencing.epochAdoptedOnWrite", epochAdoptedOnWrite.sum());
        metrics.put("fencing.legacyRejected", legacyRejected.sum());
        metrics.put("fencing.batchEpochBatches", batchEpochBatches.sum());
        return metrics;
    }
}
