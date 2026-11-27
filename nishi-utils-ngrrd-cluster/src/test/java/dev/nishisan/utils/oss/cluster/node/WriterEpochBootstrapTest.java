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

import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.node.WriterEpochFixtures.FakeVoters;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireResponse;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPromiseRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochSyncRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochVote;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Bootstrap do teto de época e comandos do registrador no storage node (8.16.0, §3.3.6, §12.1). */
class WriterEpochBootstrapTest {

    private static final NodeId SELF = NodeId.of("x");
    private static final Duration TIMEOUT = Duration.ofSeconds(1);

    private final List<WriterEpochRequestHandler> handlers = new ArrayList<>();

    @AfterEach
    void tearDown() {
        handlers.forEach(WriterEpochRequestHandler::close);
    }

    @Test
    void noNovoFazBootstrapPelaMaioriaDeVComOMaiorTeto() {
        FakeVoters peers = FakeVoters.ready("a", "b", "c");
        peers.state("a").sync(10);
        peers.state("b").sync(30);
        peers.state("c").sync(20);
        Views views = new Views(Set.of("a", "b", "c", "x"));
        WriterEpochRequestHandler handler = handler(WriterEpochState.Kind.ABSENT, peers, views);

        assertTrue(handler.capabilities().isEmpty(), "sem teto não anuncia");
        assertTrue(handler.tryBootstrap());
        assertEquals(30, handler.state().ceiling());
        assertEquals(Set.of(StorageCapabilities.WRITER_EPOCH_PROVIDER, StorageCapabilities.WRITER_EPOCH_REPAIRED),
                handler.capabilities(), "teto vindo de bootstrap neste processo: anuncia também o reparo");
    }

    @Test
    void comSoUmaMinoriaAtrasadaAlcancavelNaoAnuncia() {
        // V = {a, b, x}: b, que tem o teto mais alto, está fora; a sozinho é minoria (e pode estar atrasado).
        FakeVoters peers = FakeVoters.ready("a", "b");
        peers.state("a").sync(5);
        peers.state("b").sync(50);
        peers.down.add("b");
        Views views = new Views(Set.of("a", "b", "x"));
        WriterEpochRequestHandler handler = handler(WriterEpochState.Kind.ABSENT, peers, views);

        assertFalse(handler.tryBootstrap());
        assertTrue(handler.capabilities().isEmpty());
        assertEquals(WriterEpochState.Kind.ABSENT, handler.state().kind());

        peers.down.clear();
        assertTrue(handler.tryBootstrap());
        assertEquals(50, handler.state().ceiling());
    }

    @Test
    void arquivoCorrompidoEmMinoriaVoltaComOTetoDosPares() {
        FakeVoters peers = FakeVoters.ready("a", "b");
        peers.state("a").sync(70);
        peers.state("b").sync(90);
        WriterEpochRequestHandler handler = handler(WriterEpochState.Kind.CORRUPT, peers,
                new Views(Set.of("a", "b", "x")));

        assertTrue(handler.tryBootstrap());
        assertEquals(90, handler.state().ceiling(), "nunca volta a 0");
        assertTrue(handler.capabilities().contains(StorageCapabilities.WRITER_EPOCH_REPAIRED),
                "reparado por bootstrap: o líder classifica uma queda do teto como reparo, não como backup");
    }

    @Test
    void clusterNovoSemNenhumArquivoInicializaPelaVisaoCompleta() {
        FakeVoters peers = new FakeVoters();
        peers.states.put("a", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        peers.states.put("b", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        Views views = new Views(Set.of("a", "b", "x"));
        WriterEpochRequestHandler handler = handler(WriterEpochState.Kind.ABSENT, peers, views);

        assertTrue(handler.tryBootstrap());
        assertEquals(0, handler.state().ceiling());

        // Sem visão completa (um par fora) e sem maioria durável, não inicializa.
        FakeVoters partial = new FakeVoters();
        partial.states.put("a", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        partial.states.put("b", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        partial.down.add("b");
        WriterEpochRequestHandler blocked = handler(WriterEpochState.Kind.ABSENT, partial, views);
        assertFalse(blocked.tryBootstrap());
    }

    @Test
    void depoisDoPrimeiroInicializarOsDemaisEntramSemTravar() {
        // a já inicializou pela visão completa; b ainda sem arquivo. x vê a com teto e b sem: visão completa.
        FakeVoters peers = FakeVoters.ready("a");
        peers.states.put("b", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        WriterEpochRequestHandler handler = handler(WriterEpochState.Kind.ABSENT, peers,
                new Views(Set.of("a", "b", "x")));

        assertTrue(handler.tryBootstrap());
    }

    @Test
    void esperaLiderCatchUpERegistroProprio() {
        FakeVoters peers = FakeVoters.ready("a", "b");
        Views views = new Views(Set.of("a", "b", "x"));
        WriterEpochRequestHandler handler = handler(WriterEpochState.Kind.ABSENT, peers, views);

        views.leaderKnown = false;
        assertFalse(handler.tryBootstrap());
        views.leaderKnown = true;
        views.caughtUp = false;
        assertFalse(handler.tryBootstrap());
        views.caughtUp = true;
        views.registered = Set.of("a", "b");
        assertFalse(handler.tryBootstrap(), "réplica sem o próprio nó: ainda atrasada");
        views.registered = Set.of("a", "b", "x");
        assertTrue(handler.tryBootstrap());
        assertEquals(0L, peers.promises.get() + peers.syncs.get(), "o bootstrap só lê");
    }

    @Test
    void membrosAtivosDaMalhaEntramEmV() {
        // A réplica ainda não tem c, mas a malha já o vê: V = {a, b, c, x}, maioria durável exige 3 pares.
        FakeVoters peers = FakeVoters.ready("a", "b", "c");
        peers.down.add("c");
        Views views = new Views(Set.of("a", "b", "x"));
        views.active = Set.of("a", "b", "c", "x");
        WriterEpochRequestHandler handler = handler(WriterEpochState.Kind.ABSENT, peers, views);

        assertFalse(handler.tryBootstrap());
        peers.down.clear();
        assertTrue(handler.tryBootstrap());
    }

    @Test
    void clusterDeUmNoSoInicializaSoSemArquivo() {
        Views views = new Views(Set.of("x"));
        assertTrue(handler(WriterEpochState.Kind.ABSENT, new FakeVoters(), views).tryBootstrap());
        assertFalse(handler(WriterEpochState.Kind.CORRUPT, new FakeVoters(), views).tryBootstrap(),
                "sem pares, o arquivo corrompido não volta a 0");
    }

    @Test
    void parCorrompidoBloqueiaAVisaoCompleta() {
        // Todos responderam, mas b tem teto ilegível: o valor que ele guardava se perdeu, e só a maioria durável
        // pode reparar. a sozinho (1 de 2 exigidos) não basta.
        FakeVoters peers = FakeVoters.ready("a");
        peers.states.put("b", WriterEpochFixtures.memoryState(WriterEpochState.Kind.CORRUPT, 0));
        assertFalse(handler(WriterEpochState.Kind.ABSENT, peers, new Views(Set.of("a", "b", "x"))).tryBootstrap());

        FakeVoters noValid = new FakeVoters();
        noValid.states.put("a", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        noValid.states.put("b", WriterEpochFixtures.memoryState(WriterEpochState.Kind.CORRUPT, 0));
        assertFalse(handler(WriterEpochState.Kind.ABSENT, noValid, new Views(Set.of("a", "b", "x"))).tryBootstrap());
    }

    @Test
    void oProprioNoCorrompidoNaoEntraPelaVisaoCompleta() {
        // Contraexemplo da revisão: V = {x, a}, x corrompido, a sem arquivo. x nunca volta com teto 0.
        FakeVoters peers = new FakeVoters();
        peers.states.put("a", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        WriterEpochRequestHandler corrupt = handler(WriterEpochState.Kind.CORRUPT, peers, new Views(Set.of("a", "x")));
        assertFalse(corrupt.tryBootstrap());
        assertEquals(WriterEpochState.Kind.CORRUPT, corrupt.state().kind());
        assertEquals(Set.of(StorageCapabilities.WRITER_EPOCH_STATE_CORRUPT), corrupt.capabilities(),
                "o corrompido anuncia o marcador que explica o UNSUPPORTED_BY_NODE");

        // Com o par válido, o mesmo nó entra pelo quórum de leitura (|V| = 2 exige 1 par válido).
        FakeVoters valid = FakeVoters.ready("a");
        valid.state("a").sync(40);
        WriterEpochRequestHandler repaired = handler(WriterEpochState.Kind.CORRUPT, valid, new Views(Set.of("a", "x")));
        assertTrue(repaired.tryBootstrap());
        assertEquals(40, repaired.state().ceiling());
    }

    @Test
    void quorumDeLeituraExigeTresValidosEmVDeQuatro() {
        // V = {a, b, n} com M1 = {a, n} (só eles guardam 100). x entra (|V| = 4) e n perde o arquivo. Com x fora,
        // n lê só a e b: 2 tetos válidos não bastam (exige min(3, 3) = 3) nem há visão completa.
        FakeVoters peers = FakeVoters.ready("a", "b", "x");
        peers.state("a").sync(100);
        peers.state("b").sync(50);
        peers.state("x").sync(50);
        peers.down.add("x");
        NodeId n = NodeId.of("n");
        Views views = new Views(Set.of("a", "b", "n", "x"));
        WriterEpochRequestHandler lost = handler(n, WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0),
                peers, views, new LeaderView());
        assertFalse(lost.tryBootstrap(), "2 leituras válidas em V de 4 não passam");

        peers.down.clear();
        assertTrue(lost.tryBootstrap(), "3 leituras válidas passam");
        assertEquals(100, lost.state().ceiling(), "adota o máximo, que cobre M1");
    }

    @Test
    void quorumDeLeituraComXAlcancavelESemArquivoDependeDoEstadoDeN() {
        // X entrou e ainda está sem arquivo, alcançável; só A e B têm teto válido.
        FakeVoters peers = FakeVoters.ready("a", "b");
        peers.state("a").sync(100);
        peers.state("b").sync(50);
        peers.states.put("x", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        Views views = new Views(Set.of("a", "b", "n", "x"));

        // N com o arquivo corrompido: o próprio CORRUPT bloqueia a visão completa, e 2 válidos não fazem quórum.
        WriterEpochRequestHandler corrupt = handler(NodeId.of("n"),
                WriterEpochFixtures.memoryState(WriterEpochState.Kind.CORRUPT, 0), peers, views, new LeaderView());
        assertFalse(corrupt.tryBootstrap());
        assertEquals(WriterEpochState.Kind.CORRUPT, corrupt.state().kind());

        // N com o arquivo apagado: visão completa sem CORRUPT, entra com o máximo dos válidos.
        WriterEpochRequestHandler absent = handler(NodeId.of("n"),
                WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0), peers, views, new LeaderView());
        assertTrue(absent.tryBootstrap());
        assertEquals(100, absent.state().ceiling());
    }

    @Test
    void parComTetoValidoMasNaoAdmitidoNaoContaParaOQuorum() {
        // x corrompido (sem visão completa); V = {a, b, c, x} exige 3 pares admitidos com teto válido.
        FakeVoters peers = FakeVoters.ready("a", "b", "c");
        peers.state("a").sync(10);
        peers.state("b").sync(90);
        peers.state("c").sync(20);
        Views views = new Views(Set.of("a", "b", "c", "x"));
        views.admitted = Set.of("a", "c");
        WriterEpochRequestHandler corrupt = handler(WriterEpochState.Kind.CORRUPT, peers, views);

        assertFalse(corrupt.tryBootstrap(), "b responde, mas não foi admitido pelo líder");
        views.admitted = Set.of("a", "b", "c");
        assertTrue(corrupt.tryBootstrap());
        assertEquals(90, corrupt.state().ceiling());
    }

    @Test
    void tresNosSemArquivoFazendoBootstrapEmParaleloConvergem() throws Exception {
        FakeVoters cluster = new FakeVoters();
        List<String> ids = List.of("p", "q", "r");
        for (String id : ids) {
            cluster.states.put(id, WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        }
        cluster.maxDelayMicros = 500;
        Views views = new Views(Set.copyOf(ids));
        List<WriterEpochRequestHandler> group = ids.stream()
                .map(id -> handler(NodeId.of(id), cluster.state(id), cluster, views, new LeaderView()))
                .toList();

        runRounds(group, 20);

        for (WriterEpochRequestHandler member : group) {
            assertTrue(member.state().isReady(), "sem deadlock: todos entram");
            assertEquals(Set.of(StorageCapabilities.WRITER_EPOCH_PROVIDER, StorageCapabilities.WRITER_EPOCH_REPAIRED),
                    member.capabilities());
        }
    }

    @Test
    void comUmNoDeVForaNinguemAnuncia() throws Exception {
        FakeVoters cluster = new FakeVoters();
        List<String> ids = List.of("p", "q", "r");
        for (String id : ids) {
            cluster.states.put(id, WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        }
        cluster.down.add("r");
        Views views = new Views(Set.copyOf(ids));
        List<WriterEpochRequestHandler> alive = ids.stream().filter(id -> !id.equals("r"))
                .map(id -> handler(NodeId.of(id), cluster.state(id), cluster, views, new LeaderView()))
                .toList();

        runRounds(alive, 10);
        for (WriterEpochRequestHandler member : alive) {
            assertFalse(member.state().isReady(), "sem visão completa nem quórum, ninguém anuncia");
            assertTrue(member.capabilities().isEmpty());
        }

        cluster.down.clear();
        runRounds(alive, 5);
        assertTrue(alive.stream().allMatch(member -> member.state().isReady()));
    }

    @Test
    void liderEmBootstrapRespondeRecusaRetentavelEDepoisAloca() {
        FakeVoters cluster = new FakeVoters();
        List<String> ids = List.of("x", "a", "b");
        for (String id : ids) {
            cluster.states.put(id, WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        }
        Views views = new Views(Set.copyOf(ids));
        WriterEpochRequestHandler leader = handler(SELF, cluster.state("x"), cluster, views, new LeaderView());

        WriterEpochAcquireResponse pending = (WriterEpochAcquireResponse) leader.handleLocal(
                Commands.WRITER_EPOCH_ACQUIRE, new WriterEpochAcquireRequest("p"));
        assertEquals(SeriesStatus.ERROR, pending.status());
        assertEquals(ErrorCode.TIMEOUT, pending.errorCode(), "bootstrap em andamento não é UNSUPPORTED_BY_NODE: "
                + pending.message());

        assertTrue(leader.tryBootstrap());
        for (String id : List.of("a", "b")) {
            assertTrue(handler(NodeId.of(id), cluster.state(id), cluster, views, new LeaderView()).tryBootstrap());
        }
        WriterEpochAcquireResponse ok = (WriterEpochAcquireResponse) leader.handleLocal(
                Commands.WRITER_EPOCH_ACQUIRE, new WriterEpochAcquireRequest("p"));
        assertEquals(SeriesStatus.OK, ok.status(), ok.message());
        assertTrue(ok.epoch() > 0);
    }

    @Test
    void noUnicoCorrompidoRespondeUnsupportedComOMotivo() {
        WriterEpochRequestHandler solo = handler(WriterEpochState.Kind.CORRUPT, new FakeVoters(),
                new Views(Set.of("x")));
        assertFalse(solo.tryBootstrap());
        WriterEpochAcquireResponse response = (WriterEpochAcquireResponse) solo.handleLocal(
                Commands.WRITER_EPOCH_ACQUIRE, new WriterEpochAcquireRequest("p"));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, response.errorCode());
        assertTrue(response.message().contains(StorageCapabilities.WRITER_EPOCH_CORRUPT_REASON), response.message());
    }

    /** {@code rounds} rodadas de {@code tryBootstrap} em paralelo, uma thread por handler. */
    private static void runRounds(List<WriterEpochRequestHandler> group, int rounds) throws Exception {
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        try {
            for (int round = 0; round < rounds; round++) {
                CountDownLatch start = new CountDownLatch(1);
                List<Future<Boolean>> results = new ArrayList<>();
                for (WriterEpochRequestHandler member : group) {
                    results.add(pool.submit(() -> {
                        start.await();
                        return member.tryBootstrap();
                    }));
                }
                start.countDown();
                for (Future<Boolean> result : results) {
                    result.get(10, TimeUnit.SECONDS);
                }
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void comandosDoRegistradorAtendemPeloTetoLocal() {
        WriterEpochRequestHandler handler = handler(WriterEpochState.Kind.READY, new FakeVoters(),
                new Views(Set.of("x")));
        assertEquals(Set.of(StorageCapabilities.WRITER_EPOCH_PROVIDER), handler.capabilities(),
                "teto lido do disco na subida: sem o marcador de reparo");

        assertEquals(new WriterEpochVote(WriterEpochVote.Outcome.ACCEPTED, 5),
                handler.handleLocal(Commands.WRITER_EPOCH_PROMISE, new WriterEpochPromiseRequest(1, 5)));
        assertEquals(new WriterEpochVote(WriterEpochVote.Outcome.OK, 5),
                handler.handleLocal(Commands.WRITER_EPOCH_READ, null));
        assertEquals(new WriterEpochVote(WriterEpochVote.Outcome.OK, 9),
                handler.handleLocal(Commands.WRITER_EPOCH_SYNC, new WriterEpochSyncRequest(9)));
        assertEquals(9L, handler.metrics().get("writerEpoch.ceiling"));
        assertEquals(1L, handler.metrics().get("writerEpoch.ready"));
    }

    @Test
    void acquireForaDoLiderRespondeNotLeaderEComVotantesInsuficientesUnsupported() {
        Views views = new Views(Set.of("x", "a", "b"));
        FakeVoters peers = new FakeVoters();
        LeaderView leaderView = new LeaderView();
        WriterEpochRequestHandler handler = handler(WriterEpochState.Kind.READY, peers, views, leaderView);

        leaderView.leader = false;
        leaderView.leaderId = Optional.of("a");
        WriterEpochAcquireResponse notLeader = (WriterEpochAcquireResponse) handler.handleLocal(
                Commands.WRITER_EPOCH_ACQUIRE, new WriterEpochAcquireRequest("p"));
        assertEquals(SeriesStatus.NOT_LEADER, notLeader.status());
        assertEquals("a", notLeader.leaderNodeId());

        leaderView.leader = true;
        WriterEpochAcquireResponse unsupported = (WriterEpochAcquireResponse) handler.handleLocal(
                Commands.WRITER_EPOCH_ACQUIRE, new WriterEpochAcquireRequest("p"));
        assertEquals(SeriesStatus.ERROR, unsupported.status());
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, unsupported.errorCode());
    }

    private WriterEpochRequestHandler handler(WriterEpochState.Kind kind, FakeVoters peers, Views views) {
        return handler(kind, peers, views, new LeaderView());
    }

    private WriterEpochRequestHandler handler(WriterEpochState.Kind kind, FakeVoters peers, Views views,
            LeaderView leaderView) {
        return handler(SELF, WriterEpochFixtures.memoryState(kind, 0), peers, views, leaderView);
    }

    /** Handler de {@code self} com o teto {@code state}; os pares são os estados de {@code peers}. */
    private WriterEpochRequestHandler handler(NodeId self, WriterEpochState state, FakeVoters peers, Views views,
            LeaderView leaderView) {
        WriterEpochAllocator.Membership membership = new WriterEpochAllocator.Membership() {
            private WriterEpochState of(String nodeId) {
                return nodeId.equals(self.value()) ? state : peers.state(nodeId);
            }

            @Override
            public Set<String> registered() {
                return views.registered;
            }

            @Override
            public boolean votes(String nodeId) {
                WriterEpochState peer = of(nodeId);
                return peer != null && peer.isReady();
            }

            @Override
            public boolean caughtUp() {
                return views.caughtUp;
            }

            @Override
            public boolean corrupt(String nodeId) {
                WriterEpochState peer = of(nodeId);
                return peer != null && peer.kind() == WriterEpochState.Kind.CORRUPT;
            }

            @Override
            public boolean bootstrapPending(String nodeId) {
                WriterEpochState peer = of(nodeId);
                return peer != null && peer.kind() == WriterEpochState.Kind.ABSENT;
            }
        };
        WriterEpochRequestHandler handler = new WriterEpochRequestHandler(new FakeTransport(self), self, state,
                new VotersRpc(peers), leaderView, membership, views, TIMEOUT);
        handlers.add(handler);
        return handler;
    }

    /** Visão de membros ajustável pelo teste. */
    private static final class Views implements WriterEpochRequestHandler.BootstrapView {
        volatile Set<String> registered;
        volatile Set<String> active = Set.of();
        volatile boolean caughtUp = true;
        volatile boolean leaderKnown = true;
        /** Admitidos pelo líder; {@code null} = todos. */
        volatile Set<String> admitted;

        Views(Set<String> registered) {
            this.registered = registered;
        }

        @Override
        public boolean admitted(String nodeId) {
            Set<String> current = admitted;
            return current == null || current.contains(nodeId);
        }

        @Override
        public Set<String> registered() {
            return registered;
        }

        @Override
        public Set<String> activeStorageMembers() {
            return active;
        }

        @Override
        public boolean caughtUp() {
            return caughtUp;
        }

        @Override
        public boolean leaderKnown() {
            return leaderKnown;
        }
    }

    private static final class LeaderView implements PlacementRequestHandler.LeaderView {
        volatile boolean leader = true;
        volatile Optional<String> leaderId = Optional.of(SELF.value());

        @Override
        public boolean isLeader() {
            return leader;
        }

        @Override
        public Optional<String> leaderId() {
            return leaderId;
        }

        @Override
        public Set<String> reachableNodeIds() {
            return Set.of();
        }
    }

    /** {@link ClusterRpc} que entrega os comandos do registrador aos votantes em memória. */
    private static final class VotersRpc implements ClusterRpc {
        private final FakeVoters voters;

        VotersRpc(FakeVoters voters) {
            this.voters = voters;
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            return call(target, command, body, responseType, TIMEOUT);
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType, Duration timeout) {
            WriterEpochVote vote = switch (command) {
                case Commands.WRITER_EPOCH_READ -> voters.read(target.value(), timeout);
                case Commands.WRITER_EPOCH_PROMISE -> {
                    WriterEpochPromiseRequest request = (WriterEpochPromiseRequest) body;
                    yield voters.promise(target.value(), request.rangeStart(), request.rangeEnd(), timeout);
                }
                case Commands.WRITER_EPOCH_SYNC ->
                        voters.sync(target.value(), ((WriterEpochSyncRequest) body).value(), timeout);
                default -> throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "comando inesperado " + command);
            };
            return responseType.cast(vote);
        }

        @Override
        public NodeId localId() {
            return SELF;
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.of(SELF);
        }
    }

    /** Transporte mínimo: o handler só o usa para responder pela rede, o que este teste não exercita. */
    private static final class FakeTransport implements Transport {
        private final NodeInfo local;

        FakeTransport(NodeId id) {
            this.local = new NodeInfo(id, "127.0.0.1", 0, Set.of("storage"));
        }

        @Override
        public void start() {
        }

        @Override
        public NodeInfo local() {
            return local;
        }

        @Override
        public Collection<NodeInfo> peers() {
            return List.of();
        }

        @Override
        public void addListener(TransportListener listener) {
        }

        @Override
        public void removeListener(TransportListener listener) {
        }

        @Override
        public void broadcast(ClusterMessage message) {
        }

        @Override
        public void send(ClusterMessage message) {
        }

        @Override
        public CompletableFuture<ClusterMessage> sendAndAwait(ClusterMessage message) {
            return new CompletableFuture<>();
        }

        @Override
        public boolean isConnected(NodeId nodeId) {
            return true;
        }

        @Override
        public boolean isReachable(NodeId nodeId) {
            return true;
        }

        @Override
        public void addPeer(NodeInfo peer) {
        }

        @Override
        public void close() {
        }
    }
}
