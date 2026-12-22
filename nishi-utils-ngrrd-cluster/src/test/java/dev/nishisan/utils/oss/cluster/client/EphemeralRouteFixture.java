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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.BufferLimit;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.BufferFullPolicy;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Montagem comum dos testes da rota efêmera (spec 8.17.0, §4.1): {@link WriteDispatcher} real sobre {@link FencingNodes},
 * com relógio que o teste adianta e varredura só quando o teste a chama ({@link #evict}). Não é uma classe de teste.
 */
final class EphemeralRouteFixture {

    static final Duration AWAIT = Duration.ofSeconds(20);
    static final String A = "storage-a";
    static final String B = "storage-b";
    static final String K = "s1";
    static final String GEN = "g1";
    /** Atraso que só deixa o lote sair por tamanho ou por uma barreira. */
    static final Duration ONLY_ON_FLUSH = Duration.ofMinutes(10);
    private static final RetryPolicy RETRY = new RetryPolicy(Duration.ofSeconds(10), Duration.ofMillis(2),
            Duration.ofMillis(20));

    final FencingNodes nodes = new FencingNodes();
    final RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
    final ManualClock clock = new ManualClock();
    /** Catálogo do dispatcher, inclusive a consulta ao líder que desempata dicas de dono. */
    final FixedPlacementLookup placement = new FixedPlacementLookup(A, GEN);
    WriteDispatcher dispatcher;
    private final List<HeldNotice> held = new CopyOnWriteArrayList<>();
    private final Map<String, HeldNotice> confirmationHolds = new ConcurrentHashMap<>();
    private final Map<String, HeldNotice> ownerChangeHolds = new ConcurrentHashMap<>();

    /** Dispatcher com buffer de memória folgado e bloqueio com ele cheio. */
    WriteDispatcher start(WriteFailureReporting reporting, int batchMaxSamples, Duration batchMaxDelay) {
        return start(reporting, batchMaxSamples, batchMaxDelay, 10_000L, null);
    }

    /** Dispatcher completo; com {@code spillRoot}, transborda para lá. */
    WriteDispatcher start(WriteFailureReporting reporting, int batchMaxSamples, Duration batchMaxDelay, long capacity,
            Path spillRoot) {
        rpc.respondByTarget(nodes::respond);
        nodes.rpc = rpc;
        WriteDispatcher.SpillSettings spill = spillRoot == null ? null : new WriteDispatcher.SpillSettings(spillRoot,
                64L << 20, 1L << 30, Duration.ofMinutes(15), SpillSizing.REAL_DISK);
        dispatcher = new WriteDispatcher(rpc, placement, RETRY, batchMaxSamples, batchMaxDelay,
                new BufferLimit.Samples(capacity), spill == null ? BufferFullPolicy.BLOCK : BufferFullPolicy.SPILL,
                Duration.ofSeconds(5), clock, null, null, reporting, 2, spill);
        limits(Duration.ZERO, Integer.MAX_VALUE);
        return dispatcher;
    }

    void limits(Duration activeIdleTtl, int maxActive) {
        dispatcher.routeLimits(new WriteDispatcher.RouteLimits(activeIdleTtl, maxActive, Duration.ZERO));
    }

    /** Varredura com ociosidade zero: despeja toda rota quiescente agora; devolve quantas saíram. */
    int evict() {
        return dispatcher.sweepRoutes();
    }

    void write(FakeWriterContext context, String key, long ts) {
        write(context, A, key, ts);
    }

    void write(FakeWriterContext context, String owner, String key, long ts) {
        dispatcher.enqueue(owner, new SeriesWrite(key, "in", ts, ts, GEN), context);
    }

    void flush(String key) {
        dispatcher.flushSeriesSync(key, A, AWAIT);
    }

    /** Falhas colhidas por uma marca nova, depois de concluída. */
    long markFailures() {
        try {
            return dispatcher.mark().completion().get(AWAIT.toSeconds(), TimeUnit.SECONDS).samplesFailed();
        } catch (Exception e) {
            throw new AssertionError("marca não concluída", e);
        }
    }

    /**
     * Espera a thread que envia os lotes de {@code node} terminar o que fazia, inclusive os avisos aos contextos: os
     * lotes de um nó são tratados um por vez, então o desfecho de um lote novo só vem depois dos anteriores.
     */
    void settle(String node) {
        String key = "settle-" + node;
        write(new FakeWriterContext(), node, key, 1L);
        dispatcher.flushSeriesSync(key, node, AWAIT);
        evict();
    }

    /** Aviso que o teste segura entre a decisão de avisar e a chegada ao contexto. */
    static final class HeldNotice {
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch gate = new CountDownLatch(1);

        /** Chamado pela thread que avisa: fica aqui até {@link #release}. */
        void hold() {
            reached.countDown();
            await(gate, "aviso segurado não foi liberado");
        }

        void awaitReached() {
            await(reached, "aviso não chegou");
        }

        void release() {
            gate.countDown();
        }

        private static void await(CountDownLatch latch, String failure) {
            try {
                assertTrue(latch.await(AWAIT.toSeconds(), TimeUnit.SECONDS), failure);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(failure, e);
            }
        }
    }

    /** Segura o próximo aviso de que {@code owner} confirmou a cerca, uma vez. */
    HeldNotice holdConfirmation(String owner) {
        return holdNext(confirmationHolds, owner);
    }

    /** Segura o próximo aviso de que o dono passou a ser {@code owner}, uma vez. */
    HeldNotice holdOwnerChange(String owner) {
        return holdNext(ownerChangeHolds, owner);
    }

    private HeldNotice holdNext(Map<String, HeldNotice> holds, String owner) {
        HeldNotice notice = new HeldNotice();
        held.add(notice);
        holds.put(owner, notice);
        dispatcher.routeProbe(new WriteDispatcher.RouteProbe() {
            @Override
            public void beforeOwnerConfirmed(String seriesKey, String confirmed) {
                holdIfArmed(confirmationHolds, confirmed);
            }

            @Override
            public void beforeOwnerChanged(String seriesKey, String changed) {
                holdIfArmed(ownerChangeHolds, changed);
            }
        });
        return notice;
    }

    private static void holdIfArmed(Map<String, HeldNotice> holds, String owner) {
        HeldNotice notice = holds.remove(owner);
        if (notice != null) {
            notice.hold();
        }
    }

    void close() {
        nodes.releaseAll();
        held.forEach(HeldNotice::release);
        if (dispatcher != null) {
            dispatcher.close(Duration.ofSeconds(2));
        }
    }

    /** Janela de corrida em que um teste intervém uma única vez, na própria thread. */
    enum Window { ACTIVATION, ADMISSION, BARRIER_LOCK, REMOVAL }

    /** Roda {@code action} na próxima passagem por {@code window}, uma vez. */
    void once(Window window, Runnable action) {
        AtomicBoolean armed = new AtomicBoolean(true);
        Consumer<Window> fire = reached -> {
            if (reached == window && armed.compareAndSet(true, false)) {
                action.run();
            }
        };
        dispatcher.routeProbe(new WriteDispatcher.RouteProbe() {
            @Override
            public void beforeActivation(String seriesKey) {
                fire.accept(Window.ACTIVATION);
            }

            @Override
            public void beforeAdmission(String seriesKey) {
                fire.accept(Window.ADMISSION);
            }

            @Override
            public void beforeBarrierLock(String seriesKey) {
                fire.accept(Window.BARRIER_LOCK);
            }

            @Override
            public void beforeRemoval(String seriesKey) {
                fire.accept(Window.REMOVAL);
            }
        });
    }

    /**
     * Relógio real que o teste adianta. Não pode ficar parado: o backoff das retentativas e o prazo do {@code close} do
     * dispatcher usam o mesmo relógio.
     */
    static final class ManualClock extends Clock {
        private final AtomicLong offset = new AtomicLong();

        void advance(Duration step) {
            offset.addAndGet(step.toMillis());
        }

        @Override
        public long millis() {
            return System.currentTimeMillis() + offset.get();
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis());
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }
    }

    /** Cache de rotas simples, com as regras de {@link RouteCache#routeRetired} e sem teto. */
    static final class FakeRouteCache implements RouteCache {
        final Map<String, RouteEntry> entries = new ConcurrentHashMap<>();
        /** Quantas saídas de rota gravaram uma quarentena: cada uma recomeçaria o prazo dela no cache real. */
        final AtomicInteger quarantinesRecorded = new AtomicInteger();

        /** O prazo da recusa venceu: a entrada segue, sem ela. */
        void expireRefusal(String seriesKey) {
            entries.computeIfPresent(seriesKey, (key, entry) -> new RouteEntry(entry.ownerNodeId(),
                    entry.generationId(), entry.updatedAtEpochMs(), entry.authoritative(), entry.storedAtMs(),
                    entry.state(), entry.definitionName(), entry.geometryId(), null, 0L));
        }

        void tombstone(String seriesKey, String generation) {
            entries.put(seriesKey, new RouteEntry(null, generation, 1L, true, 1L, RouteEntry.State.DELETED, null, null,
                    null, 0L));
        }

        @Override
        public RouteEntry get(String seriesKey) {
            return entries.get(seriesKey);
        }

        @Override
        public void routeRetired(String seriesKey, String ownerNodeId, String generationId, ErrorCode refusalCode,
                long refusalEpoch) {
            if (refusalCode == ErrorCode.QUARANTINED) {
                quarantinesRecorded.incrementAndGet();
            }
            entries.compute(seriesKey, (key, previous) -> {
                if (previous != null && (previous.state() == RouteEntry.State.DELETED
                        || !previous.generationId().equals(generationId))) {
                    return previous;
                }
                if (previous != null && refusalCode == ErrorCode.QUARANTINED
                        && !previous.ownerNodeId().equals(ownerNodeId)) {
                    return previous;
                }
                if (previous != null && (refusalCode == null || (refusalCode == ErrorCode.FENCED
                        && previous.refusalCode() == ErrorCode.FENCED && previous.refusalEpoch() >= refusalEpoch))) {
                    return previous;
                }
                return new RouteEntry(previous == null ? ownerNodeId : previous.ownerNodeId(), generationId, 0L, false,
                        1L, RouteEntry.State.ACTIVE, null, null, refusalCode, refusalEpoch);
            });
        }
    }
}
