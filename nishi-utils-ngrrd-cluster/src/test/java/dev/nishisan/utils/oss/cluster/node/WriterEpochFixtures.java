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

import dev.nishisan.utils.oss.cluster.protocol.WriterEpochVote;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Apoio dos testes do registrador de época: votantes em memória com injeção de falhas e a verificação de
 * linearizabilidade sobre o histórico de chamadas. Não é uma classe de teste.
 */
final class WriterEpochFixtures {

    private WriterEpochFixtures() {
    }

    /** Teto em memória (sem arquivo), no estado {@code kind}. */
    static WriterEpochState memoryState(WriterEpochState.Kind kind, long ceiling) {
        return new WriterEpochState(kind, ceiling, value -> { });
    }

    /**
     * Votantes em memória, cada um com um {@link WriterEpochState} real, e falhas injetáveis por nó: fora do ar
     * (sem resposta), resposta perdida depois de aplicar o pedido, perda aleatória e atraso aleatório.
     */
    static final class FakeVoters implements WriterEpochAllocator.Peers {

        final Map<String, WriterEpochState> states = new ConcurrentHashMap<>();
        /** Sem resposta e sem aplicar. */
        final Set<String> down = ConcurrentHashMap.newKeySet();
        /** Aplica o pedido e perde a resposta (queda entre a gravação e a resposta). */
        final Set<String> dropReplyAfterApply = ConcurrentHashMap.newKeySet();
        /** Probabilidade de perder o pedido (antes de aplicar) ou a resposta (depois de aplicar). */
        volatile double lossProbability;
        /** Nós que já anunciaram a capacidade (campo pegajoso), além dos que votam agora. */
        final Set<String> everVoted = ConcurrentHashMap.newKeySet();
        /** Atraso máximo por pedido, em microssegundos. */
        volatile long maxDelayMicros;
        final AtomicLong reads = new AtomicLong();
        final AtomicLong promises = new AtomicLong();
        final AtomicLong syncs = new AtomicLong();

        static FakeVoters ready(String... nodeIds) {
            FakeVoters voters = new FakeVoters();
            for (String nodeId : nodeIds) {
                voters.states.put(nodeId, memoryState(WriterEpochState.Kind.READY, 0L));
            }
            return voters;
        }

        WriterEpochState state(String nodeId) {
            return states.get(nodeId);
        }

        @Override
        public WriterEpochVote promise(String nodeId, long rangeStart, long rangeEnd, Duration timeout) {
            promises.incrementAndGet();
            return deliver(nodeId, state -> state.promise(rangeStart, rangeEnd));
        }

        @Override
        public WriterEpochVote read(String nodeId, Duration timeout) {
            reads.incrementAndGet();
            return deliver(nodeId, WriterEpochState::read);
        }

        @Override
        public WriterEpochVote sync(String nodeId, long value, Duration timeout) {
            syncs.incrementAndGet();
            return deliver(nodeId, state -> state.sync(value));
        }

        private WriterEpochVote deliver(String nodeId, java.util.function.Function<WriterEpochState, WriterEpochVote> call) {
            WriterEpochState state = states.get(nodeId);
            if (state == null || down.contains(nodeId) || lost()) {
                throw new IllegalStateException("sem resposta de " + nodeId);
            }
            delay();
            WriterEpochVote vote = call.apply(state);
            delay();
            if (dropReplyAfterApply.contains(nodeId) || lost()) {
                throw new IllegalStateException("resposta de " + nodeId + " perdida");
            }
            return vote;
        }

        private boolean lost() {
            double probability = lossProbability;
            return probability > 0 && ThreadLocalRandom.current().nextDouble() < probability;
        }

        private void delay() {
            long max = maxDelayMicros;
            if (max <= 0) {
                return;
            }
            long micros = ThreadLocalRandom.current().nextLong(max + 1);
            if (micros > 0) {
                try {
                    Thread.sleep(Duration.ofNanos(micros * 1_000L));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrompido", e);
                }
            }
        }
    }

    /**
     * {@code V} dado por {@code registered}; vota quem tem teto válido em {@code voters}; "já votou" inclui
     * {@link FakeVoters#everVoted}; nó sem arquivo é bootstrap pendente; alcançável quem não está em
     * {@link FakeVoters#down}; sempre em dia.
     */
    static WriterEpochAllocator.Membership membership(Supplier<Set<String>> registered, FakeVoters voters) {
        return new WriterEpochAllocator.Membership() {
            @Override
            public Set<String> registered() {
                return registered.get();
            }

            @Override
            public boolean votes(String nodeId) {
                WriterEpochState state = voters.state(nodeId);
                return state != null && state.isReady();
            }

            @Override
            public boolean caughtUp() {
                return true;
            }

            @Override
            public boolean corrupt(String nodeId) {
                WriterEpochState state = voters.state(nodeId);
                return state != null && state.kind() == WriterEpochState.Kind.CORRUPT;
            }

            @Override
            public boolean everVoted(String nodeId) {
                return voters.everVoted.contains(nodeId) || votes(nodeId);
            }

            @Override
            public boolean bootstrapPending(String nodeId) {
                WriterEpochState state = voters.state(nodeId);
                return state != null && state.kind() == WriterEpochState.Kind.ABSENT;
            }

            @Override
            public boolean reachable(String nodeId) {
                return !voters.down.contains(nodeId);
            }
        };
    }

    /** Uma chamada concluída com sucesso: instantes de início e fim ({@code System.nanoTime()}) e o valor. */
    record Op(long invokedNanos, long respondedNanos, long value) {
    }

    /**
     * Histórico de chamadas a {@code acquire}. A verificação de linearizabilidade do contrato (§3.3.6): todos os
     * valores distintos e, para quaisquer duas chamadas {@code a} e {@code b} em que {@code a} terminou antes de
     * {@code b} começar, {@code a.value < b.value}.
     */
    static final class History {

        private final List<Op> ops = java.util.Collections.synchronizedList(new ArrayList<>());

        /** Executa {@code call} registrando a chamada; falhas não entram no histórico e são propagadas. */
        long record(Supplier<Long> call) {
            long invoked = System.nanoTime();
            long value = call.get();
            ops.add(new Op(invoked, System.nanoTime(), value));
            return value;
        }

        void add(Op op) {
            ops.add(op);
        }

        int size() {
            return ops.size();
        }

        List<Op> snapshot() {
            synchronized (ops) {
                return List.copyOf(ops);
            }
        }

        long maxValue() {
            return snapshot().stream().mapToLong(Op::value).max().orElse(0L);
        }

        /** Falha com o primeiro par que viola o contrato. */
        void assertLinearizable() {
            List<Op> all = snapshot();
            Set<Long> seen = new HashSet<>();
            for (Op op : all) {
                assertTrue(op.value() > 0, "época não positiva: " + op);
                if (!seen.add(op.value())) {
                    fail("época repetida: " + op.value() + " (" + all.size() + " chamadas)");
                }
            }
            List<Op> byResponse = new ArrayList<>(all);
            byResponse.sort(Comparator.comparingLong(Op::respondedNanos));
            List<Op> byInvoke = new ArrayList<>(all);
            byInvoke.sort(Comparator.comparingLong(Op::invokedNanos));
            int completed = 0;
            Op maxCompleted = null;
            for (Op op : byInvoke) {
                while (completed < byResponse.size() && byResponse.get(completed).respondedNanos() < op.invokedNanos()) {
                    Op done = byResponse.get(completed++);
                    if (maxCompleted == null || done.value() > maxCompleted.value()) {
                        maxCompleted = done;
                    }
                }
                if (maxCompleted != null && op.value() <= maxCompleted.value()) {
                    fail("não linearizável: " + op + " começou depois de " + maxCompleted + " terminar e recebeu "
                            + "valor menor ou igual");
                }
            }
        }
    }
}
