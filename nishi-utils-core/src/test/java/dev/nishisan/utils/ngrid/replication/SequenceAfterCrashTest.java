/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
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

package dev.nishisan.utils.ngrid.replication;

import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.common.SyncResponsePayload;
import dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.LogCapture;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static dev.nishisan.utils.ngrid.replication.CrashTestNode.crashImage;
import static dev.nishisan.utils.ngrid.replication.CrashTestNode.values;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frontier;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.status;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * O líder cai entre duas gravações do estado de sequência e volta a liderar sozinho: as escritas novas não podem
 * receber números que o op-log já tem (8.16.0). O handler guarda uma lista, como uma fila: aplicar duas vezes aparece.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class SequenceAfterCrashTest {

    private static final String TOPIC = "queue:orders";
    private static final String OTHER_TOPIC = "queue:audit";
    private static final String SEEDED = "NGRID_SEQUENCE_SEEDED_FROM_OPLOG";

    @TempDir
    Path root;

    @Test
    @DisplayName("Quem sempre liderou também arma o bootstrap na volta, e liderar sozinho o desarma sem instalar nada")
    void liderarSozinhoDesarmaOBootstrapDaVoltaSuja() throws Exception {
        Path before = root.resolve("before");
        try (CrashTestNode leader = new CrashTestNode(before).register(TOPIC, List.of()).start().lead()) {
            leader.write(TOPIC, "old-1");
            awaitCondition(() -> Files.isDirectory(before.resolve("relay").resolve(RelayStore.dirName(TOPIC))), 10_000,
                    "o laço de aplicação abre o relay do tópico mesmo em quem só liderou");
        }
        Path after = root.resolve("after");
        crashImage(before, after, Map.of(TOPIC, 1L));
        try (CrashTestNode restarted = new CrashTestNode(after).register(TOPIC, List.of("old-1")).start()) {
            assertTrue(status(restarted.manager, TOPIC).relayPendingBootstrap());
            assertFalse(restarted.manager.isLeadershipEligible());
            restarted.lead();
            assertFalse(status(restarted.manager, TOPIC).relayPendingBootstrap());
        }
    }

    @ParameterizedTest(name = "handler registrado antes de start()={0}")
    @ValueSource(booleans = {true, false})
    @DisplayName("Escritas aceitas depois da volta chegam ao seguidor que já estava em dia")
    void escritasAceitasDepoisDaVoltaChegamAoSeguidorEmDia(boolean registeredBeforeStart) throws Exception {
        List<String> old = writeAndCrash(5, 3L);
        try (CrashTestNode restarted = new CrashTestNode(root.resolve("after"))) {
            if (registeredBeforeStart) {
                restarted.register(TOPIC, old).start().lead();
            } else {
                restarted.start().register(TOPIC, old).lead();
            }
            restarted.write(TOPIC, "new-1", "new-2");

            RelayStreamBatchPayload batch = restarted.fetch(TOPIC, 6L);

            assertEquals(List.of("new-1", "new-2"), values(batch), "hwm=" + batch.leaderHighWatermark()
                    + " needSnapshot=" + batch.needSnapshot());
            assertEquals(7L, batch.leaderHighWatermark());
        }
    }

    @Test
    @DisplayName("Seguidor novo recebe todas as escritas aceitas, antes e depois da queda")
    void seguidorNovoRecebeTodasAsEscritasAceitas() throws Exception {
        try (CrashTestNode restarted = restart(writeAndCrash(5, 3L))) {
            restarted.write(TOPIC, "new-1");

            assertEquals(List.of("old-1", "old-2", "old-3", "old-4", "old-5", "new-1"),
                    values(restarted.fetch(TOPIC, 1L)));
        }
    }

    @Test
    @DisplayName("Depois do snapshot do líder não vem escrita que ele já trazia")
    void depoisDoSnapshotDoLiderNaoVemEscritaAnteriorAEle() throws Exception {
        try (CrashTestNode restarted = restart(writeAndCrash(5, 3L))) {
            restarted.write(TOPIC, "new-1");

            SyncResponsePayload snapshot = restarted.snapshot(TOPIC);
            assertEquals(List.of("old-1", "old-2", "old-3", "old-4", "old-5", "new-1"), snapshot.data());

            assertEquals(List.of(), values(restarted.fetch(TOPIC, snapshot.sequence() + 1L)),
                    "escrita reaplicada por cima do snapshot de rótulo " + snapshot.sequence());
        }
    }

    @Test
    @DisplayName("O número de um registro que o líder não aplicou não é reutilizado, e o aviso diz quantos há em dúvida")
    void registroNoOpLogENaoAplicadoNaoTemONumeroReutilizado() throws Exception {
        List<String> old = writeAndCrash(5, 3L);
        try (LogCapture capture = LogCapture.attach(); CrashTestNode restarted = restart(old.subList(0, 3))) {
            assertEquals(1, capture.countAny(SEEDED));
            assertTrue(capture.contains(Level.WARNING, SEEDED + " topic=" + TOPIC
                    + " savedFrontier=3 savedCounter=3 opLogNewest=5 inDoubt=2 uncleanRestart=true: operations 4..5 "));
            restarted.write(TOPIC, "new-1");

            RelayStreamBatchPayload batch = restarted.fetch(TOPIC, 4L);

            assertEquals(List.of("old-4", "old-5", "new-1"), values(batch),
                    "old-4 e old-5 já podem ter chegado a um seguidor");
            assertEquals(6L, batch.leaderHighWatermark());
        }
    }

    @ParameterizedTest(name = "aplicadas antes da queda={0}")
    @ValueSource(ints = {3, 5})
    @DisplayName("O nó não aplica de novo o que está no op-log: nenhum item em dobro")
    void nadaDoOpLogEReaplicado(int applied) throws Exception {
        List<String> state = new ArrayList<>(writeAndCrash(5, 3L).subList(0, applied));
        try (CrashTestNode restarted = restart(state)) {
            assertEquals(5L, restarted.snapshot(TOPIC).sequence());
            restarted.write(TOPIC, "new-1");
            state.add("new-1");

            SyncResponsePayload snapshot = restarted.snapshot(TOPIC);

            assertEquals(state, snapshot.data());
            assertEquals(6L, snapshot.sequence());
            assertEquals(state, restarted.state(TOPIC));
        }
    }

    /**
     * O tópico entra num nó que já lidera: não passa pelo portão da promoção, e a primeira escrita pode chegar logo
     * depois do registro.
     */
    @Test
    @DisplayName("Tópico registrado depois da promoção numera a partir do op-log")
    void topicoRegistradoDepoisDaPromocaoNumeraAPartirDoOpLog() throws Exception {
        List<String> old = writeTwoTopicsAndCrash();
        try (LogCapture capture = LogCapture.attach();
                CrashTestNode restarted = new CrashTestNode(root.resolve("after"))
                        .register(OTHER_TOPIC, List.of("t-1")).start().lead()) {
            assertEquals(0, capture.countAny(SEEDED));

            restarted.register(TOPIC, old);
            restarted.write(TOPIC, "new-1");

            RelayStreamBatchPayload batch = restarted.fetch(TOPIC, 4L);
            assertEquals(List.of("old-4", "old-5", "new-1"), values(batch));
            assertEquals(6L, batch.leaderHighWatermark());
            assertEquals(1, capture.countAny(SEEDED));
            assertTrue(capture.contains(Level.WARNING, SEEDED + " topic=" + TOPIC + " "));
            assertTrue(capture.contains(Level.WARNING, " inDoubt=2 "));
        }
    }

    @Test
    @DisplayName("Contador gravado acima do op-log não desce")
    void contadorGravadoAcimaDoOpLogNaoDesce() throws Exception {
        try (LogCapture capture = LogCapture.attach(); CrashTestNode restarted = restart(writeAndCrash(3, 5L))) {
            restarted.write(TOPIC, "new-1");

            assertEquals(6L, restarted.snapshot(TOPIC).sequence());
            assertEquals(0, capture.countAny(SEEDED));
        }
    }

    @Test
    @DisplayName("Volta depois de parada limpa continua a numeração sem aviso")
    void voltaLimpaContinuaSemAviso() throws Exception {
        Path data = root.resolve("clean");
        try (CrashTestNode leader = new CrashTestNode(data).register(TOPIC, List.of()).start().lead()) {
            leader.write(TOPIC, "old-1", "old-2");
        }
        try (LogCapture capture = LogCapture.attach();
                CrashTestNode restarted = new CrashTestNode(data).register(TOPIC, List.of("old-1", "old-2")).start()
                        .lead()) {
            restarted.write(TOPIC, "new-1");

            assertEquals(List.of("old-1", "old-2", "new-1"), values(restarted.fetch(TOPIC, 1L)));
            assertEquals(0, capture.countAny(SEEDED));
        }
    }

    @Test
    @DisplayName("Sem o arquivo de estado, a numeração sai toda do op-log")
    void semOArquivoDeEstadoNumeraPeloOpLog() throws Exception {
        List<String> old = writeAndCrash(5, 3L);
        Files.delete(root.resolve("after").resolve("sequence-state.dat"));
        try (LogCapture capture = LogCapture.attach(); CrashTestNode restarted = restart(old)) {
            assertTrue(capture.contains(Level.WARNING, SEEDED + " topic=" + TOPIC
                    + " savedFrontier=0 savedCounter=0 opLogNewest=5 inDoubt=5 "));
            restarted.write(TOPIC, "new-1");

            RelayStreamBatchPayload batch = restarted.fetch(TOPIC, 6L);
            assertEquals(List.of("new-1"), values(batch));
            assertEquals(6L, batch.leaderHighWatermark());
            assertEquals(6L, restarted.snapshot(TOPIC).sequence());
        }
    }

    @Test
    @DisplayName("Duas e três quedas seguidas sem gravar o estado continuam a mesma numeração")
    void quedasSeguidasSemGravarOEstadoContinuamANumeracao() throws Exception {
        List<String> state = new ArrayList<>(writeAndCrash(5, 3L));
        Path second = root.resolve("second");
        Path third = root.resolve("third");
        try (CrashTestNode ignored = restart(state)) {
            crashImage(root.resolve("after"), second, Map.of(TOPIC, 3L));
        }
        try (CrashTestNode restarted = restart(second, state)) {
            restarted.write(TOPIC, "new-1");
            state.add("new-1");
            crashImage(second, third, Map.of(TOPIC, 3L));
        }
        try (CrashTestNode restarted = restart(third, state)) {
            restarted.write(TOPIC, "new-2");

            RelayStreamBatchPayload batch = restarted.fetch(TOPIC, 4L);
            assertEquals(List.of("old-4", "old-5", "new-1", "new-2"), values(batch));
            assertEquals(7L, batch.leaderHighWatermark());
        }
    }

    /** Numa volta suja sem líder conhecido, os laços do tópico não passam do bootstrap: só a própria subida numera. */
    @ParameterizedTest(name = "handler registrado antes de start()={0}")
    @ValueSource(booleans = {true, false})
    @DisplayName("O tópico já sai numerado de start() e de registerHandler(), antes de haver líder")
    void topicoSaiNumeradoAntesDeHaverLider(boolean registeredBeforeStart) throws Exception {
        List<String> old = writeAndCrash(5, 3L);
        try (CrashTestNode restarted = new CrashTestNode(root.resolve("after"))) {
            if (registeredBeforeStart) {
                restarted.register(TOPIC, old).start();
            } else {
                restarted.start().register(TOPIC, old);
            }

            assertEquals(5L, frontier(restarted.manager, TOPIC));
        }
    }

    /** Sem dados de relay do tópico, a volta não arma bootstrap: só o op-log diz de onde seguir. */
    @ParameterizedTest(name = "handler registrado antes de start()={0}")
    @ValueSource(booleans = {true, false})
    @DisplayName("Quem volta como seguidor busca a partir do que o próprio op-log já tem")
    void seguidorBuscaAPartirDoProprioOpLog(boolean registeredBeforeStart) throws Exception {
        List<String> old = writeAndCrash(5, 3L);
        Path after = root.resolve("after");
        Files.delete(after.resolve("relay").resolve(RelayStore.dirName(TOPIC)));
        try (CrashTestNode restarted = CrashTestNode.besideLeader(after)) {
            if (registeredBeforeStart) {
                restarted.register(TOPIC, old).start();
            } else {
                restarted.start().register(TOPIC, old);
            }
            restarted.follow(Map.of(TOPIC, 20L));

            awaitCondition(() -> !restarted.fetchStarts(TOPIC).isEmpty(), 10_000, "o nó segue o líder");
            assertEquals(6L, restarted.fetchStarts(TOPIC).get(0));
        }
    }

    @Test
    @DisplayName("O seguidor descarta do relay o que o próprio op-log já tem e aplica só o resto")
    void seguidorDescartaDoRelayOQueOOpLogJaTem() throws Exception {
        List<String> old = writeAndCrash(5, 3L);
        Path relayDirectory = root.resolve("after").resolve("relay");
        RelayStore relay = new RelayStore(relayDirectory, Duration.ofHours(1));
        for (byte[] frame : TopicHoldTestSupport.frames(TOPIC, 1L, CrashTestNode.LEADER, 4, 7, "left-")) {
            relay.relayFor(TOPIC).offer(frame);
        }
        relay.close();
        RelayStore.writeCleanMarker(relayDirectory); // sem ele, o snapshot do líder substituiria o tópico
        try (CrashTestNode restarted = CrashTestNode.besideLeader(root.resolve("after")).register(TOPIC, old).start()
                .follow(Map.of(TOPIC, 20L))) {
            awaitCondition(() -> frontier(restarted.manager, TOPIC) == 7L, 10_000, "o relay drena");

            List<String> expected = new ArrayList<>(old);
            expected.addAll(List.of("left-6", "left-7"));
            assertEquals(expected, restarted.state(TOPIC), "left-4 e left-5 repetiriam as operações 4 e 5");
        }
    }

    /** Grava {@code old-1..old-n} e deixa em {@code after} o disco da queda, com o contador gravado em {@code saved}. */
    private List<String> writeAndCrash(int written, long saved) throws Exception {
        List<String> old = new ArrayList<>();
        for (int i = 1; i <= written; i++) {
            old.add("old-" + i);
        }
        Path before = root.resolve("before");
        try (CrashTestNode leader = new CrashTestNode(before).register(TOPIC, List.of()).start().lead()) {
            leader.write(TOPIC, old.toArray(String[]::new));
            crashImage(before, root.resolve("after"), Map.of(TOPIC, saved));
        }
        return old;
    }

    /** Como {@link #writeAndCrash}, com o outro tópico em dia no estado gravado. */
    private List<String> writeTwoTopicsAndCrash() throws Exception {
        List<String> old = List.of("old-1", "old-2", "old-3", "old-4", "old-5");
        Path before = root.resolve("before");
        try (CrashTestNode leader = new CrashTestNode(before).register(TOPIC, List.of())
                .register(OTHER_TOPIC, List.of()).start().lead()) {
            leader.write(TOPIC, old.toArray(String[]::new));
            leader.write(OTHER_TOPIC, "t-1");
            crashImage(before, root.resolve("after"), Map.of(TOPIC, 3L, OTHER_TOPIC, 1L));
        }
        return old;
    }

    private CrashTestNode restart(List<String> restored) throws InterruptedException {
        return restart(root.resolve("after"), restored);
    }

    private static CrashTestNode restart(Path data, List<String> restored) throws InterruptedException {
        return new CrashTestNode(data).register(TOPIC, restored).start().lead();
    }
}
