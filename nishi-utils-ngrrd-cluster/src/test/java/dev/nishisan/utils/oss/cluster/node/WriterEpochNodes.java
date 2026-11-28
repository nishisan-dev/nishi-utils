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

import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcceptRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochConfig;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochLineage;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPromiseRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReadRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochRegister;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply.Outcome;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochResetRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochSyncRequest;

import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Apoio dos testes do registrador de época (8.16.0): nós em memória com encarnações determinísticas e atalhos para
 * os pedidos da tabela da §3.
 */
final class WriterEpochNodes {

    /** Linhagem de teste com ballot {@code ballot} e nonce derivado dele. */
    static WriterEpochLineage lineage(long ballot) {
        return new WriterEpochLineage(ballot, 0x5EED_0000L + ballot);
    }

    /** Mapa ordenado {@code id → encarnação} a partir de pares alternados. */
    static Map<String, Long> members(Object... pairs) {
        Map<String, Long> members = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            members.put((String) pairs[i], ((Number) pairs[i + 1]).longValue());
        }
        return members;
    }

    static WriterEpochConfig config(WriterEpochLineage lineage, long mv, long ballot, Map<String, Long> voters,
            Map<String, Long> prior) {
        return new WriterEpochConfig(lineage, mv, ballot, voters, prior);
    }

    private final AtomicLong nextIncarnation;
    private final Set<WriterEpochMutation> mutations;

    WriterEpochNodes() {
        this(1_000L, Set.of());
    }

    WriterEpochNodes(long firstIncarnation, Set<WriterEpochMutation> mutations) {
        this.nextIncarnation = new AtomicLong(firstIncarnation);
        this.mutations = mutations.isEmpty() ? Set.of() : EnumSet.copyOf(mutations);
    }

    /** Nó blank com teto {@code ceiling} e encarnação nova. */
    WriterEpochState blank(String id, long ceiling) {
        return WriterEpochState.inMemory(id, WriterEpochRegister.blank(nextIncarnation.incrementAndGet(), ceiling, false),
                nextIncarnation::incrementAndGet, mutations);
    }

    /** Nó com o registrador {@code register}. */
    WriterEpochState with(String id, WriterEpochRegister register) {
        return WriterEpochState.inMemory(id, register, nextIncarnation::incrementAndGet, mutations);
    }

    static WriterEpochReply read(WriterEpochState node, WriterEpochLineage lineage, long mv) {
        return node.read(new WriterEpochReadRequest(lineage, mv));
    }

    static WriterEpochReply promise(WriterEpochState node, WriterEpochLineage lineage, long mv, long a, long e) {
        return node.promise(new WriterEpochPromiseRequest(lineage, mv, a, e));
    }

    static WriterEpochReply prepare(WriterEpochState node, WriterEpochLineage lineage, long slot, long ballot,
            long target) {
        return node.prepare(new WriterEpochPrepareRequest(lineage, slot, ballot, target));
    }

    static WriterEpochReply accept(WriterEpochState node, WriterEpochConfig config) {
        return node.accept(new WriterEpochAcceptRequest(config.mv(), config.ballot(), config));
    }

    static WriterEpochReply sync(WriterEpochState node, WriterEpochConfig config, long floor) {
        return node.sync(new WriterEpochSyncRequest(config, floor));
    }

    static WriterEpochReply reset(WriterEpochState node, WriterEpochRegister expected) {
        return node.reset(WriterEpochResetRequest.expecting("t", expected));
    }

    static Outcome outcome(WriterEpochReply reply) {
        return reply.outcome();
    }

    /**
     * Forma a linhagem {@code lineage} (slot 1) em {@code nodes} como um {@code init} sem falhas: cerca, aceite e
     * instalação, com ballot {@code lineage.ballot()}. Devolve a configuração.
     */
    static WriterEpochConfig form(WriterEpochLineage lineage, WriterEpochState... nodes) {
        Map<String, Long> expect = new LinkedHashMap<>();
        for (WriterEpochState node : nodes) {
            WriterEpochReply promised = prepare(node, lineage, 1, lineage.ballot(), node.register().incarnation());
            if (promised.outcome() != Outcome.PROMISED) {
                throw new AssertionError("cerca recusada em " + node.self() + ": " + promised);
            }
            expect.put(node.self(), node.register().incarnation());
        }
        WriterEpochConfig config = config(lineage, 1, lineage.ballot(), expect, expect);
        for (WriterEpochState node : nodes) {
            if (accept(node, config).outcome() != Outcome.ACCEPTED) {
                throw new AssertionError("ACCEPT{1} recusado em " + node.self());
            }
        }
        for (WriterEpochState node : nodes) {
            if (sync(node, config, lineage.ballot()).outcome() != Outcome.OK) {
                throw new AssertionError("SYNC{1} recusado em " + node.self());
            }
        }
        return config;
    }
}
