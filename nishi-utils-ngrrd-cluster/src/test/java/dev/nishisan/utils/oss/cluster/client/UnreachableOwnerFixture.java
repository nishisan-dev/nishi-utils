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
import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** Nós e líder falsos dos testes de dono inalcançável. Não é uma classe de teste. */
final class UnreachableOwnerFixture {

    static final String A = "storage-a";
    static final String B = "storage-b";

    private UnreachableOwnerFixture() {
    }

    static SeriesPlacement placement(String owner, PlacementState state) {
        return placement(owner, state, "g");
    }

    static SeriesPlacement placement(String owner, PlacementState state, String generation) {
        boolean migrating = state == PlacementState.MIGRATING;
        return new SeriesPlacement(owner, migrating ? B : null, state, migrating ? "m-1" : null, 0L, 0L, null, false,
                null, generation, null);
    }

    /** Trava de uso único: quem chega espera {@link #open}, e o teste espera a chegada com {@link #awaitEntered}. */
    static final class Gate {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final boolean ignoringInterrupts;
        /** Tempo que quem espera ainda leva para sair depois de interrompido. */
        private final long afterInterruptMs;

        Gate() {
            this(false, 0L);
        }

        private Gate(boolean ignoringInterrupts, long afterInterruptMs) {
            this.ignoringInterrupts = ignoringInterrupts;
            this.afterInterruptMs = afterInterruptMs;
        }

        void pass() {
            entered.countDown();
            if (ignoringInterrupts) {
                passIgnoringInterrupts();
                return;
            }
            try {
                released.await(60, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(afterInterruptMs));
                Thread.currentThread().interrupt();
            }
        }

        private void passIgnoringInterrupts() {
            for (;;) {
                try {
                    released.await(60, TimeUnit.SECONDS);
                    return;
                } catch (InterruptedException e) {
                    // Um envio que não reage à interrupção: segue esperando a trava abrir.
                }
            }
        }

        void awaitEntered() throws InterruptedException {
            assertTrue(entered.await(30, TimeUnit.SECONDS), "ninguém chegou à trava");
        }

        void open() {
            released.countDown();
        }
    }

    /** Nós de armazenamento: aceitam qualquer série, salvo os status roteirizados e os nós fora do ar. */
    static final class FakeNodes {
        /** Nó fora do ar → código da falha de cada chamada a ele. */
        final Map<String, ErrorCode> down = new ConcurrentHashMap<>();
        /** Status de uso único por {@code nó/série}, consumidos um por recebimento. */
        final Map<String, Deque<SeriesStatus>> scripted = new ConcurrentHashMap<>();
        /** Dono informado por um nó num {@code WRONG_OWNER}; ausente = resposta sem dono. */
        final Map<String, String> hint = new ConcurrentHashMap<>();
        /** Nó que falha de um jeito inesperado: lança a exceção, ou devolve resposta nula com {@link #NULL_REPLY}. */
        final Map<String, RuntimeException> broken = new ConcurrentHashMap<>();
        static final RuntimeException NULL_REPLY = new RuntimeException("resposta nula");
        /** Geração por {@code nó/série}: escrita de outra recebe {@code SERIES_DELETED}. Ausente = qualquer uma. */
        final Map<String, String> generations = new ConcurrentHashMap<>();
        private final Map<String, Gate> gates = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();
        private final Map<String, List<Long>> delivered = new LinkedHashMap<>();

        /** Segura a próxima chamada a {@code node}; o estado do nó só é lido depois de a trava abrir. */
        Gate holdNext(String node) {
            Gate gate = new Gate();
            gates.put(node, gate);
            return gate;
        }

        /** Como {@link #holdNext}, com uma chamada que não reage à interrupção da thread. */
        Gate holdNextIgnoringInterrupts(String node) {
            Gate gate = new Gate(true, 0L);
            gates.put(node, gate);
            return gate;
        }

        /** Como {@link #holdNext}, com uma chamada que reage à interrupção {@code afterInterruptMs} depois dela. */
        Gate holdNextReturningAfterInterrupt(String node, long afterInterruptMs) {
            Gate gate = new Gate(false, afterInterruptMs);
            gates.put(node, gate);
            return gate;
        }

        void script(String node, String key, SeriesStatus... statuses) {
            scripted.computeIfAbsent(node + "/" + key, ignored -> new ArrayDeque<>()).addAll(List.of(statuses));
        }

        int calls(String node) {
            AtomicInteger count = calls.get(node);
            return count == null ? 0 : count.get();
        }

        Object respond(NodeId target, String command, Object body) {
            String node = target.value();
            calls.computeIfAbsent(node, ignored -> new AtomicInteger()).incrementAndGet();
            Gate gate = gates.remove(node);
            if (gate != null) {
                gate.pass();
            }
            ErrorCode failure = down.get(node);
            if (failure != null) {
                throw new NgrrdClusterException(failure, "nó fora do ar: " + node);
            }
            RuntimeException unexpected = broken.get(node);
            if (unexpected == NULL_REPLY) {
                return null;
            }
            if (unexpected != null) {
                throw unexpected;
            }
            Map<String, List<Long>> bySeries = new LinkedHashMap<>();
            Set<String> deadGeneration = new HashSet<>();
            for (SeriesWrite write : ((WriteBatchRequest) body).writes()) {
                bySeries.computeIfAbsent(write.seriesKey(), ignored -> new ArrayList<>()).add(write.tsEpochMs());
                String current = generations.get(node + "/" + write.seriesKey());
                if (current != null && !current.equals(write.generationId())) {
                    deadGeneration.add(write.seriesKey());
                }
            }
            Map<String, SeriesStatus> status = new LinkedHashMap<>();
            Map<String, String> owners = new LinkedHashMap<>();
            synchronized (this) {
                bySeries.forEach((key, timestamps) -> {
                    if (deadGeneration.contains(key)) {
                        status.put(key, SeriesStatus.SERIES_DELETED);
                        return;
                    }
                    Deque<SeriesStatus> script = scripted.get(node + "/" + key);
                    SeriesStatus next = script == null ? null : script.pollFirst();
                    if (next == null || next == SeriesStatus.OK) {
                        status.put(key, SeriesStatus.OK);
                        delivered.computeIfAbsent(node + "/" + key, ignored -> new ArrayList<>()).addAll(timestamps);
                        return;
                    }
                    status.put(key, next);
                    if (next == SeriesStatus.WRONG_OWNER && hint.containsKey(node)) {
                        owners.put(key, hint.get(node));
                    }
                });
            }
            return new WriteBatchResponse(status, owners, Map.of(), Boolean.TRUE);
        }

        /** Timestamps aplicados por {@code node} à série, na ordem de chegada. */
        synchronized List<Long> delivered(String node, String key) {
            return List.copyOf(delivered.getOrDefault(node + "/" + key, List.of()));
        }
    }

    /** Resposta do líder para uma série: um placement, {@code null} (ausente) ou uma exceção. */
    @FunctionalInterface
    interface LeaderAnswer {
        SeriesPlacement answer(String seriesKey);
    }

    /** Líder: responde pela regra corrente e registra o que foi perguntado. */
    static final class FakeLeader implements PlacementLookup {
        volatile LeaderAnswer rule = key -> placement(A, PlacementState.ACTIVE);
        final Set<String> asked = ConcurrentHashMap.newKeySet();
        final AtomicInteger lookups = new AtomicInteger();
        final AtomicInteger largestPage = new AtomicInteger();
        /** Falha única da próxima {@code invalidate} e da próxima {@code noteOwner}; {@code null} = nenhuma. */
        final AtomicReference<RuntimeException> invalidateFailure = new AtomicReference<>();
        final AtomicReference<RuntimeException> noteOwnerFailure = new AtomicReference<>();
        private volatile Gate gate;

        /** Segura a próxima consulta; a regra só é lida depois de a trava abrir. */
        Gate holdNext() {
            Gate next = new Gate();
            gate = next;
            return next;
        }

        void owner(String owner) {
            rule = key -> placement(owner, PlacementState.ACTIVE);
        }

        @Override
        public Map<String, SeriesPlacement> resolveExistingAtLeader(Collection<String> seriesKeys, Duration maxWait) {
            Gate held = gate;
            if (held != null) {
                gate = null;
                held.pass();
            }
            LeaderAnswer current = rule;
            Map<String, SeriesPlacement> found = new LinkedHashMap<>();
            try {
                for (String key : seriesKeys) {
                    SeriesPlacement placement = current.answer(key);
                    if (placement != null) {
                        found.put(key, placement);
                    }
                }
            } finally {
                asked.addAll(seriesKeys);
                largestPage.accumulateAndGet(seriesKeys.size(), Math::max);
                lookups.incrementAndGet();
            }
            return found;
        }

        @Override
        public SeriesPlacement resolveExistingAtLeader(String seriesKey, Duration maxWait) {
            SeriesPlacement placement = resolveExistingAtLeader(List.of(seriesKey), maxWait).get(seriesKey);
            if (placement == null) {
                throw new SeriesNotFoundException(seriesKey, SeriesNotFoundException.Reason.NOT_PLACED);
            }
            return placement;
        }

        @Override
        public SeriesPlacement resolve(String seriesKey, String definitionHashHex) {
            throw new UnsupportedOperationException("não esperado neste teste");
        }

        @Override
        public SeriesPlacement resolveExisting(String seriesKey, Duration maxWait) {
            throw new UnsupportedOperationException("não esperado neste teste");
        }

        @Override
        public Optional<SeriesPlacement> placementCached(String seriesKey) {
            return Optional.empty();
        }

        @Override
        public void invalidate(String seriesKey) {
            throwOnce(invalidateFailure);
        }

        @Override
        public void noteOwner(String seriesKey, String ownerNodeId) {
            throwOnce(noteOwnerFailure);
        }

        private static void throwOnce(AtomicReference<RuntimeException> failure) {
            RuntimeException next = failure.getAndSet(null);
            if (next != null) {
                throw next;
            }
        }
    }
}
