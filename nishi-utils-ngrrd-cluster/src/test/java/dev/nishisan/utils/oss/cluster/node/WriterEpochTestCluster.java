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

import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcceptRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochConfig;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochLineage;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPromiseRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReadRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochRegister;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochResetRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochSyncRequest;

import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

/**
 * Cluster em memória do registrador de época (8.16.0) para os testes do líder e os roteiros determinísticos: nós
 * com o {@link WriterEpochState} de produção e líderes {@link WriterEpochLeader} de produção sobre ondas síncronas.
 * Cada pedido é entregue na hora, na ordem dos alvos; ganchos rodam antes da entrega de um pedido escolhido
 * (intercalações dos roteiros), e um pedido pode ser retido para entrega posterior (mensagem em trânsito). Todo
 * pedido entregue fica no registro para reentrega.
 */
final class WriterEpochTestCluster {

    /** Pedido entregue ou retido. */
    record Sent(String leader, String target, String command, Object body) {
    }

    /** Alocação devolvida por um líder. */
    record Allocation(String leader, WriterEpochLineage lineage, long start, long end, Set<String> acceptedBy) {
        boolean overlaps(Allocation other) {
            return !(end < other.start || other.end < start);
        }
    }

    /** Gancho de uma única vez, antes da entrega de um pedido que casa com {@code matches}. */
    private record Interceptor(Predicate<Sent> matches, Runnable action, boolean hold) {
    }

    private final Map<String, WriterEpochState> nodes = new TreeMap<>();
    private final Set<WriterEpochMutation> nodeMutations;
    private final AtomicLong incarnations = new AtomicLong(1_000L);
    private final Set<String> dead = new HashSet<>();
    private final Set<String> legacy = new HashSet<>();
    private final Map<String, Boolean> mirror = new TreeMap<>();
    private final List<Sent> delivered = new ArrayList<>();
    private final List<Sent> held = new ArrayList<>();
    private final List<Interceptor> interceptors = new ArrayList<>();
    final List<Allocation> allocations = new ArrayList<>();
    /** Espelho com todas as escritas perdidas: a segurança não pode depender dele (desenho T14 §1). */
    boolean mirrorLost;

    WriterEpochTestCluster(Set<WriterEpochMutation> nodeMutations, String... ids) {
        this.nodeMutations = nodeMutations.isEmpty() ? Set.of() : EnumSet.copyOf(nodeMutations);
        for (String id : ids) {
            add(id, 0L);
        }
    }

    WriterEpochTestCluster(String... ids) {
        this(Set.of(), ids);
    }

    /** Nó blank novo com teto {@code ceiling}. */
    WriterEpochState add(String id, long ceiling) {
        WriterEpochState state = WriterEpochState.inMemory(id,
                WriterEpochRegister.blank(incarnations.incrementAndGet(), ceiling, false), incarnations::incrementAndGet,
                nodeMutations);
        nodes.put(id, state);
        return state;
    }

    WriterEpochState node(String id) {
        return nodes.get(id);
    }

    WriterEpochRegister reg(String id) {
        return nodes.get(id).register();
    }

    long inc(String id) {
        return reg(id).incarnation();
    }

    Set<String> ids() {
        return nodes.keySet();
    }

    /** Perda do arquivo: blank com encarnação nova e teto 0 (P1: amnésia visível). */
    void loseFile(String id) {
        add(id, 0L);
    }

    /** O nó para de responder para sempre. */
    void kill(String id) {
        dead.add(id);
    }

    /** O nó passa a parecer de versão anterior (sem {@code writer.epoch.acquire}). */
    void legacy(String id) {
        legacy.add(id);
    }

    /** Espelho: marca de votante do nó. */
    boolean mirrored(String id) {
        return mirror.getOrDefault(id, false);
    }

    void mirror(String id, boolean voter) {
        if (!mirrorLost) {
            mirror.put(id, voter);
        }
    }

    /** Roda {@code action} antes da próxima entrega que casar com {@code matches}. */
    void before(Predicate<Sent> matches, Runnable action) {
        interceptors.add(new Interceptor(matches, action, false));
    }

    /** Retém a próxima entrega que casar com {@code matches} (fica em trânsito, sem resposta). */
    void hold(Predicate<Sent> matches) {
        interceptors.add(new Interceptor(matches, () -> { }, true));
    }

    static Predicate<Sent> to(String leader, String command, String target) {
        return sent -> (leader == null || sent.leader().equals(leader)) && sent.command().equals(command)
                && sent.target().equals(target);
    }

    /** Entrega {@code body} a {@code target} fora de qualquer onda (reentrega ou mensagem em trânsito). */
    WriterEpochReply deliver(String target, String command, Object body) {
        if (dead.contains(target)) {
            return null;
        }
        WriterEpochState state = nodes.get(target);
        return switch (command) {
            case Commands.WRITER_EPOCH_READ -> state.read((WriterEpochReadRequest) body);
            case Commands.WRITER_EPOCH_PROMISE -> state.promise((WriterEpochPromiseRequest) body);
            case Commands.WRITER_EPOCH_PREPARE -> state.prepare((WriterEpochPrepareRequest) body);
            case Commands.WRITER_EPOCH_ACCEPT -> state.accept((WriterEpochAcceptRequest) body);
            case Commands.WRITER_EPOCH_SYNC -> state.sync((WriterEpochSyncRequest) body);
            case Commands.WRITER_EPOCH_RESET -> state.reset((WriterEpochResetRequest) body);
            default -> throw new IllegalArgumentException(command);
        };
    }

    /** Pedidos retidos que casam com {@code matches}, na ordem; saem da lista. */
    List<Sent> takeHeld(Predicate<Sent> matches) {
        List<Sent> out = held.stream().filter(matches).toList();
        held.removeAll(out);
        return out;
    }

    /** Reentrega os retidos que casam com {@code matches}; devolve os resultados. */
    List<WriterEpochReply.Outcome> releaseHeld(Predicate<Sent> matches) {
        List<WriterEpochReply.Outcome> outcomes = new ArrayList<>();
        for (Sent sent : takeHeld(matches)) {
            WriterEpochReply reply = deliver(sent.target(), sent.command(), sent.body());
            outcomes.add(reply != null ? reply.outcome() : null);
        }
        return outcomes;
    }

    /** Último pedido entregue que casa com {@code matches} (para reentrega). */
    Sent lastDelivered(Predicate<Sent> matches) {
        for (int i = delivered.size() - 1; i >= 0; i--) {
            if (matches.test(delivered.get(i))) {
                return delivered.get(i);
            }
        }
        throw new AssertionError("nenhum pedido entregue casa");
    }

    /** Se há duas alocações sobrepostas (época repetida). */
    boolean repeated() {
        for (int i = 0; i < allocations.size(); i++) {
            for (int j = i + 1; j < allocations.size(); j++) {
                if (allocations.get(i).overlaps(allocations.get(j))) {
                    return true;
                }
            }
        }
        return false;
    }

    /** Vista de um líder: catálogo, nós inalcançáveis por ele e ordem de entrega. */
    final class LeaderView {
        final String name;
        final Set<String> catalog = new TreeSet<>();
        final Set<String> unreachable = new TreeSet<>();
        List<String> order;
        /** Relógio do piso de tempo deste líder ({@code now × 1000}); 0 = relógio parado. */
        long now;
        WriterEpochLeader leader;
        private long nonces;

        LeaderView(String name, Collection<String> catalog) {
            this.name = name;
            this.catalog.addAll(catalog);
        }

        WriterEpochLeader leader() {
            return leader;
        }

        /** Alocação de {@code k} épocas registrada no cluster; {@code null} se o líder recusou. */
        Allocation allocate(int k) {
            try {
                leader.allocate(k);
            } catch (RuntimeException e) {
                lastFailure = e;
                return null;
            }
            return allocations.get(allocations.size() - 1);
        }

        RuntimeException lastFailure;

        WriterEpochLeader.Environment environment(String self) {
            return new WriterEpochLeader.Environment() {
                @Override
                public String self() {
                    return self;
                }

                @Override
                public Set<String> catalogNodes() {
                    return Set.copyOf(catalog);
                }

                @Override
                public Set<String> meshStorageNodes() {
                    Set<String> mesh = new TreeSet<>(catalog);
                    mesh.removeIf(id -> !reachable(id));
                    return mesh;
                }

                @Override
                public boolean reachable(String node) {
                    return nodes.containsKey(node) && !dead.contains(node) && !unreachable.contains(node);
                }

                @Override
                public boolean supportsRegister(String node) {
                    return !legacy.contains(node);
                }

                @Override
                public boolean mirrorVoter(String node) {
                    return mirrored(node);
                }

                @Override
                public boolean mirrorHistory() {
                    return false;
                }

                @Override
                public void mirror(Map<String, Long> voters) {
                    for (String node : catalog) {
                        WriterEpochTestCluster.this.mirror(node, voters.containsKey(node));
                    }
                }

                @Override
                public void clearMirror(Collection<String> cleared) {
                    cleared.forEach(node -> WriterEpochTestCluster.this.mirror(node, false));
                }

                @Override
                public boolean caughtUp() {
                    return true;
                }

                @Override
                public long nowMillis() {
                    return now;
                }

                @Override
                public long jitter() {
                    return 0L;
                }

                @Override
                public long nonce() {
                    return (name.hashCode() & 0xFFFFL) << 32 | ++nonces;
                }

                @Override
                public void backoff() {
                }
            };
        }

        WriterEpochLeader.Waves waves() {
            return (calls, enough) -> {
                Map<String, WriterEpochReply> replies = new LinkedHashMap<>();
                List<String> targets = new ArrayList<>(calls.keySet());
                if (order != null) {
                    targets.sort((a, b) -> Integer.compare(rank(a), rank(b)));
                }
                for (String target : targets) {
                    WriterEpochLeader.Call call = calls.get(target);
                    Sent sent = new Sent(name, target, call.command(), call.body());
                    boolean hold = false;
                    for (Interceptor interceptor : new ArrayList<>(interceptors)) {
                        if (interceptor.matches().test(sent)) {
                            interceptors.remove(interceptor);
                            interceptor.action().run();
                            hold |= interceptor.hold();
                        }
                    }
                    if (hold) {
                        held.add(sent);
                        continue;
                    }
                    if (dead.contains(target) || unreachable.contains(target)) {
                        continue;
                    }
                    WriterEpochReply reply = deliver(target, call.command(), call.body());
                    delivered.add(sent);
                    if (reply != null) {
                        replies.put(target, reply);
                    }
                }
                return replies;
            };
        }

        private int rank(String node) {
            int index = order.indexOf(node);
            return index < 0 ? Integer.MAX_VALUE : index;
        }
    }

    /** Líder {@code name} hospedado em {@code self}, com catálogo {@code catalog} e mutantes de líder. */
    LeaderView leader(String name, String self, Collection<String> catalog, Set<WriterEpochMutation> mutations) {
        LeaderView view = new LeaderView(name, catalog);
        view.leader = new WriterEpochLeader(view.waves(), view.environment(self), mutations);
        view.leader.hooks(new WriterEpochLeader.Hooks() {
            @Override
            public void afterPromiseQuorum(long start, long end, Set<String> acceptedBy) {
                WriterEpochConfig conf = view.leader.cachedConfig();
                allocations.add(new Allocation(name, conf != null ? conf.lineage() : null, start, end, acceptedBy));
            }
        });
        return view;
    }

    LeaderView leader(String name, String self, Collection<String> catalog) {
        return leader(name, self, catalog, Set.of());
    }
}
