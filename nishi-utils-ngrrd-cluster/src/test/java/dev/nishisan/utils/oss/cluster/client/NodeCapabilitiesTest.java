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
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.ReconcileRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReconcileResponse;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cobre {@link NodeCapabilities}: réplica local primeiro; leitura forte quando o local não basta; status
 * ausente ou leitura forte falhando são relidos dentro do prazo — com relógio e espera falsos, sem dormir.
 */
class NodeCapabilitiesTest {

    private static final Duration MAX_WAIT = Duration.ofSeconds(5);
    /** Prazo de operação bem maior que o limite de recusa (o {@code retryTimeout} padrão do cliente). */
    private static final Duration LONG_WAIT = Duration.ofMinutes(5);
    /** Limite de recusa do {@code reconcile} do CLI: o {@code leaderWaitTimeout} padrão do cliente. */
    private static final Duration CLI_REFUSING_LIMIT = Duration.ofSeconds(30);

    private final AtomicInteger strongReads = new AtomicInteger();
    private final FakeClock clock = new FakeClock();

    @Test
    void statusLocalComACapacidadeSegueSemLeituraForte() {
        NodeCapabilities capabilities = capabilities(id -> Optional.of(status(id, StorageCapabilities.ALL)),
                id -> Optional.empty());

        assertDoesNotThrow(() -> capabilities.require("storage-a", StorageCapabilities.CATALOG_LOOKUP, MAX_WAIT));
        assertEquals(0, strongReads.get());
    }

    @Test
    void statusLocalAtrasadoSemACapacidadeEForteComElaSegue() {
        NodeCapabilities capabilities = capabilities(id -> Optional.of(status(id, Set.of())),
                id -> Optional.of(status(id, StorageCapabilities.ALL)));

        assertDoesNotThrow(() -> capabilities.require("storage-a", StorageCapabilities.CATALOG_LOOKUP, MAX_WAIT));
        assertEquals(1, strongReads.get());
        assertEquals(0, clock.sleptMillis(), "decidido na primeira leitura forte");
    }

    @Test
    void statusSemACapacidadeTambemNoLiderFalhaNaHoraComUnsupportedByNode() {
        NodeCapabilities capabilities = capabilities(id -> Optional.of(status(id, Set.of())),
                id -> Optional.of(status(id, Set.of())));

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> capabilities.require("storage-a", StorageCapabilities.CATALOG_LOOKUP, MAX_WAIT));

        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, ex.code());
        assertEquals("storage-a não anuncia catalog.lookup", ex.getMessage());
        assertEquals(1, strongReads.get());
        assertEquals(0, clock.sleptMillis(), "o líder confirmou: nada a esperar");
    }

    @Test
    void statusLocalAusenteConfereComUmaLeituraForte() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(),
                id -> Optional.of(status(id, StorageCapabilities.ALL)));

        assertDoesNotThrow(() -> capabilities.require("storage-a", StorageCapabilities.OPEN_CREATE_IF_MISSING,
                MAX_WAIT));
        assertEquals(1, strongReads.get());
    }

    @Test
    void statusQueApareceDepoisDeAlgunsInstantesSegue() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(),
                id -> strongReads.get() < 4 ? Optional.empty() : Optional.of(status(id, StorageCapabilities.ALL)));

        assertDoesNotThrow(() -> capabilities.require("storage-a", StorageCapabilities.CATALOG_LOOKUP, MAX_WAIT));
        assertEquals(4, strongReads.get());
        assertTrue(clock.sleptMillis() > 0 && clock.sleptMillis() < MAX_WAIT.toMillis(), "" + clock.sleptMillis());
    }

    @Test
    void statusQueNuncaApareceFalhaComUnsupportedByNodeNoFimDoPrazo() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> Optional.empty());

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> capabilities.require("storage-a", StorageCapabilities.OPEN_CREATE_IF_MISSING, MAX_WAIT));

        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, ex.code());
        assertTrue(ex.getMessage().startsWith("status de storage-a indisponível"), ex.getMessage());
        assertTrue(ex.getMessage().contains("open.createIfMissing"), ex.getMessage());
        assertEquals(MAX_WAIT.toMillis(), clock.sleptMillis(), "releu até o fim do prazo, nem antes nem depois");
        assertTrue(strongReads.get() > 2);
    }

    @Test
    void falhaDeTransporteNaLeituraForteEhRetentadaESegue() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            if (strongReads.get() == 1) {
                throw new IllegalStateException("falha ao chamar o líder", new IOException("conexão caiu"));
            }
            return Optional.of(status(id, StorageCapabilities.ALL));
        });

        assertDoesNotThrow(() -> capabilities.require("storage-a", StorageCapabilities.CATALOG_LOOKUP, MAX_WAIT));
        assertEquals(2, strongReads.get());
    }

    @Test
    void leituraForteQueSoFalhaViraTimeoutNoFimDoPrazoENuncaUnsupportedByNode() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            throw new IllegalStateException("No leader available after 5 attempts");
        });

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> capabilities.require("storage-a", StorageCapabilities.CATALOG_LOOKUP, MAX_WAIT));

        assertEquals(ErrorCode.TIMEOUT, ex.code(), "sem confirmar o status, não se sabe se falta a capacidade");
        assertTrue(ex.getCause() instanceof IllegalStateException);
        assertEquals(MAX_WAIT.toMillis(), clock.sleptMillis());
    }

    @Test
    void falhaDeAplicacaoDoClusterNaLeituraForteSobeNaHora() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "erro de aplicação");
        });

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> capabilities.require("storage-a", StorageCapabilities.CATALOG_LOOKUP, MAX_WAIT));

        assertEquals(ErrorCode.REMOTE_ERROR, ex.code());
        assertFalse(clock.sleptMillis() > 0);
    }

    @Test
    void semLimiteDeRecusaOLiderQueRecusaEEsperadoAteOPrazoEViraTimeoutComoAntes() {
        // O padrão de todos os chamadores (open, find, delete): uma troca de liderança longa não corta antes do prazo.
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            throw new IllegalStateException("Not the leader");
        });

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> capabilities.require("storage-a", StorageCapabilities.OPEN_CREATE_IF_MISSING, LONG_WAIT));

        assertEquals(ErrorCode.TIMEOUT, ex.code());
        assertTrue(ex.getCause() instanceof IllegalStateException);
        assertEquals(LONG_WAIT.toMillis(), clock.sleptMillis(), "esperou o prazo inteiro, sem corte em 30 s");
    }

    @Test
    void recusaQueSeResolveDepoisDoLimiteDoCliSegueSemLimite() {
        long refuseUntil = clock.millis() + Duration.ofMinutes(2).toMillis();
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            if (clock.millis() < refuseUntil) {
                throw new IllegalStateException("Not the leader");
            }
            return Optional.of(status(id, StorageCapabilities.ALL));
        });

        assertDoesNotThrow(() -> capabilities.require("storage-a", StorageCapabilities.OPEN_CREATE_IF_MISSING,
                LONG_WAIT), "troca de liderança de ~2 min: o open conclui, como antes");
    }

    @Test
    void comOLimiteDoCliOLiderQueRecusaFalhaComNoLeaderNoLimiteENaoNoPrazo() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            throw new IllegalStateException("Not the leader");
        });

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> capabilities.require("storage-a", StorageCapabilities.RECONCILE, LONG_WAIT, CLI_REFUSING_LIMIT));

        assertEquals(ErrorCode.NO_LEADER, ex.code());
        assertTrue(ex.getMessage().contains("--seed"), ex.getMessage());
        assertTrue(ex.getMessage().contains("storage-a"), ex.getMessage());
        assertTrue(ex.getCause() instanceof IllegalStateException);
        long limit = CLI_REFUSING_LIMIT.toMillis();
        assertTrue(clock.sleptMillis() >= limit && clock.sleptMillis() < limit + 1_000,
                "cortou no limite de recusa, não no prazo de " + LONG_WAIT + ": " + clock.sleptMillis());
    }

    @Test
    void limiteDeRecusaNaoPositivoERecusado() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> Optional.empty());

        assertThrows(IllegalArgumentException.class,
                () -> capabilities.require("storage-a", StorageCapabilities.RECONCILE, LONG_WAIT, Duration.ZERO));
    }

    @Test
    void comOLimiteDoCliRecusaQueSeResolveAntesDoLimiteSegue() {
        long refuseUntil = clock.millis() + Duration.ofSeconds(20).toMillis();
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            if (clock.millis() < refuseUntil) {
                throw new IllegalStateException("Not the leader");
            }
            return Optional.of(status(id, StorageCapabilities.ALL));
        });

        assertDoesNotThrow(() -> capabilities.require("storage-a", StorageCapabilities.RECONCILE, LONG_WAIT,
                CLI_REFUSING_LIMIT));
        assertTrue(clock.sleptMillis() >= 20_000 && clock.sleptMillis() < 21_000, "" + clock.sleptMillis());
    }

    @Test
    void comOLimiteDoCliLeituraQueRespondeNoMeioReiniciaAContagemDaRecusa() {
        long start = clock.millis();
        AtomicBoolean answered = new AtomicBoolean();
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            long elapsed = clock.millis() - start;
            // Recusa por 20 s, uma resposta sem status, recusa por mais 25 s e então o status.
            if (elapsed >= 20_000 && answered.compareAndSet(false, true)) {
                return Optional.empty();
            }
            if (elapsed < 45_000) {
                throw new IllegalStateException("Not the leader");
            }
            return Optional.of(status(id, StorageCapabilities.ALL));
        });

        assertDoesNotThrow(() -> capabilities.require("storage-a", StorageCapabilities.RECONCILE, LONG_WAIT,
                CLI_REFUSING_LIMIT));
        assertTrue(clock.sleptMillis() >= 45_000, "recusa somada > 30 s, mas nunca contínua: " + clock.sleptMillis());
    }

    @Test
    void comOLimiteDoCliFalhaDeTransporteContinuaNaoContaComoRecusaETerminaEmTimeoutNoPrazo() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "líder não respondeu");
        });

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> capabilities.require("storage-a", StorageCapabilities.RECONCILE, Duration.ofSeconds(60),
                        CLI_REFUSING_LIMIT));

        assertEquals(ErrorCode.TIMEOUT, ex.code());
        assertEquals(60_000, clock.sleptMillis());
    }

    @Test
    void requireThenEntregaAAcaoSoASobraDoPrazo() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            clock.advance(Duration.ofSeconds(2));
            return Optional.of(status(id, StorageCapabilities.ALL));
        });
        AtomicLong received = new AtomicLong();

        String result = capabilities.requireThen("storage-a", StorageCapabilities.RECONCILE, MAX_WAIT,
                CLI_REFUSING_LIMIT, remaining -> {
            received.set(remaining);
            return "ok";
        });

        assertEquals("ok", result);
        assertEquals(MAX_WAIT.toMillis() - 2_000, received.get(), "um prazo só para a conferência e a chamada");
    }

    @Test
    void reconcileDoCliCortaOLiderQueRecusaEmLeaderWaitTimeoutSemChamarORpc() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            throw new IllegalStateException("Not the leader");
        });
        AtomicInteger calls = new AtomicInteger();

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> capabilities.requireThen("storage-a", StorageCapabilities.RECONCILE, LONG_WAIT,
                        CLI_REFUSING_LIMIT, remaining -> calls.incrementAndGet()));

        assertEquals(ErrorCode.NO_LEADER, ex.code());
        assertEquals(0, calls.get(), "o RPC de reconcile não sai");
        assertTrue(clock.sleptMillis() < CLI_REFUSING_LIMIT.toMillis() + 1_000, "" + clock.sleptMillis());
    }

    @Test
    void reconcileDoClienteUsaLeaderWaitTimeoutComoLimiteDeRecusa() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            throw new IllegalStateException("Not the leader");
        });
        RecordingRpc rpc = new RecordingRpc();
        NgrrdClusterConfig config = config(Duration.ofMinutes(5), Duration.ofSeconds(7));

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class, () -> DefaultNgrrdClusterClient.reconcile(
                capabilities, rpc, config, "storage-a", new ReconcileRequest(ReconcileRequest.Action.REPORT, null)));

        assertEquals(ErrorCode.NO_LEADER, ex.code());
        assertTrue(clock.sleptMillis() >= 7_000 && clock.sleptMillis() < 8_000,
                "cortou no leaderWaitTimeout da configuração: " + clock.sleptMillis());
        assertTrue(rpc.timeouts.isEmpty(), "o RPC de reconcile não sai");
    }

    @Test
    void reconcileDoClienteRepassaAoRpcASobraDoRetryTimeout() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            clock.advance(Duration.ofSeconds(2));
            return Optional.of(status(id, StorageCapabilities.ALL));
        });
        RecordingRpc rpc = new RecordingRpc();
        NgrrdClusterConfig config = config(Duration.ofMinutes(5), Duration.ofSeconds(7));

        ReconcileResponse response = DefaultNgrrdClusterClient.reconcile(capabilities, rpc, config, "storage-a",
                new ReconcileRequest(ReconcileRequest.Action.REPORT, null));

        assertEquals(Map.of(), response.results());
        assertEquals(List.of(Duration.ofMinutes(5).minusSeconds(2)), rpc.timeouts, "um prazo só para os dois passos");
    }

    private static NgrrdClusterConfig config(Duration retryTimeout, Duration leaderWaitTimeout) {
        return NgrrdClusterConfig.builder().clientId("reconcile-test").host("127.0.0.1").seed("127.0.0.1:9000")
                .retryTimeout(retryTimeout).leaderWaitTimeout(leaderWaitTimeout).build();
    }

    /** RPC que responde {@code RECONCILE} vazio e registra o prazo de cada chamada. */
    private static final class RecordingRpc implements ClusterRpc {
        final List<Duration> timeouts = new ArrayList<>();

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            throw new UnsupportedOperationException("só a variante com prazo é usada");
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType, Duration timeout) {
            assertEquals(Commands.RECONCILE, command);
            timeouts.add(timeout);
            return responseType.cast(new ReconcileResponse(Map.of(), 0));
        }

        @Override
        public NodeId localId() {
            return NodeId.of("cli");
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.of(NodeId.of("storage-a"));
        }
    }

    @Test
    void requireThenSemSobraDoPrazoFalhaComTimeoutSemChamarAAcao() {
        NodeCapabilities capabilities = capabilities(id -> Optional.empty(), id -> {
            clock.advance(MAX_WAIT);
            return Optional.of(status(id, StorageCapabilities.ALL));
        });
        AtomicInteger actions = new AtomicInteger();

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> capabilities.requireThen("storage-a", StorageCapabilities.RECONCILE, MAX_WAIT,
                        CLI_REFUSING_LIMIT, remaining -> actions.incrementAndGet()));

        assertEquals(ErrorCode.TIMEOUT, ex.code());
        assertEquals(0, actions.get());
    }

    private NodeCapabilities capabilities(Function<String, Optional<StorageNodeStatus>> local,
            Function<String, Optional<StorageNodeStatus>> strong) {
        return new NodeCapabilities(local, id -> {
            strongReads.incrementAndGet();
            return strong.apply(id);
        }, clock, clock::sleep);
    }

    private static StorageNodeStatus status(String nodeId, Set<String> capabilities) {
        return CapabilityFixtures.status(nodeId, capabilities);
    }

    /** Relógio que só anda quando {@link NodeCapabilities} "dorme". */
    private static final class FakeClock extends Clock {
        private final AtomicLong now = new AtomicLong(1_000_000L);
        private final AtomicLong slept = new AtomicLong();

        void sleep(Duration duration) {
            now.addAndGet(duration.toMillis());
            slept.addAndGet(duration.toMillis());
        }

        /** Avança o relógio sem contar como espera (tempo gasto dentro de uma leitura). */
        void advance(Duration duration) {
            now.addAndGet(duration.toMillis());
        }

        long sleptMillis() {
            return slept.get();
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public long millis() {
            return now.get();
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(now.get());
        }
    }
}
