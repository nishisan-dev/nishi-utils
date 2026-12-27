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
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.api.OnGeometryChange;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesDeletion;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReadPresetRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReadPresetResponse;
import dev.nishisan.utils.oss.cluster.protocol.ReadRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReadResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCommandRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * {@code SERIES_DELETED} só sai com prova positiva: a lápide confirmada da geração da escrita (regra a) ou a sucessora
 * em serviço neste nó (regra b). Sem prova, a resposta vem da decisão de dono e é sempre retentável; a ausência no
 * catálogo nunca prova nada. Cada {@link Node} é um "processo" do storage node sobre os mesmos diretórios, e
 * {@link #restart()} simula o reinício.
 */
class StorageRequestHandlerDeletedProofTest {

    private static final String SELF = "node-self";
    private static final String OTHER = "node-other";
    private static final String STALE_OWNER = "node-stale";
    private static final NodeId SOURCE = NodeId.of("node-client");
    private static final long HOUR = 3_600_000L;
    private static final long T0 = 1_700_000_100_000L;
    /** {@code baseStepSec} da definição do teste. */
    private static final long STEP_MS = 300_000L;
    private static final String DS = "in_octets";
    private static final String G1 = "g1";
    private static final String G2 = "g2";
    private static final String G3 = "g3";
    /** Comandos do handle que passam pelo gate e, sem prova, pela decisão de dono. */
    private static final List<String> HANDLE_COMMANDS =
            List.of(Commands.READ, Commands.READ_PRESET, Commands.CHECKPOINT, Commands.FLUSH);
    /** Teto do laço que força a compactação do journal. */
    private static final int MAX_COMPACTION_PUTS = 10_000;

    private static final Duration WAIT = Duration.ofSeconds(10);

    @TempDir Path base;
    private String yaml;
    private volatile long now = Instant.parse("2026-11-26T10:00:00Z").toEpochMilli();
    private final Clock clock = new Clock() {
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return Instant.ofEpochMilli(now); }
    };
    /** Visão do líder (forte); a réplica local fica em {@link LookupFake#local}. */
    private final Map<String, SeriesPlacement> leader = new ConcurrentHashMap<>();
    /** Leituras fortes do catálogo do lifecycle ({@code gateWithoutEntry}, {@code beforeOpen}). */
    private final AtomicInteger lifecycleReads = new AtomicInteger();
    private final LookupFake lookup = new LookupFake();
    private long nextSampleMs = T0;
    private Node node;

    @BeforeEach
    void setUp() throws IOException {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        node = new Node();
    }

    @AfterEach
    void tearDown() {
        if (node != null) node.close();
    }

    // ------------------------------------------------------------------ regra (a): lápide confirmada

    @Test
    void lapideConfirmadaRespondeApagadaSemConsultaTambemDepoisDeRestartECompactacao() throws Exception {
        for (Phase phase : List.of(Phase.DELETED, Phase.FINISHED)) {
            String key = "s-" + phase;
            tombstone(key, G1, phase);
            // Réplica local atrasada, ainda com a geração apagada neste nó: a decisão de dono é local.
            lookup.local.put(key, placement(SELF, G1));
        }
        assertDeletedWithoutQuery("mesmo processo");
        restart();
        assertDeletedWithoutQuery("depois do restart");
        compactJournal();
        assertDeletedWithoutQuery("depois da compactação");
        restart();
        assertDeletedWithoutQuery("depois da compactação e do restart");
    }

    private void assertDeletedWithoutQuery(String moment) throws Exception {
        for (Phase phase : List.of(Phase.DELETED, Phase.FINISHED)) {
            String key = "s-" + phase;
            assertEquals(phase, node.journal.get(key).phase(), moment);
            int before = queries();
            assertEquals(SeriesStatus.SERIES_DELETED, write(key, G1).statusBySeries().get(key), moment + " " + phase);
            for (String command : HANDLE_COMMANDS) {
                assertEquals(SeriesStatus.SERIES_DELETED, call(command, key, G1).status(),
                        moment + " " + phase + " " + command);
            }
            assertEquals(before, queries(), moment + ": a lápide responde sem consultar o líder");
        }
    }

    /** Regrava uma chave auxiliar até o journal compactar (o arquivo dobra em relação ao tamanho mínimo do teste). */
    private void compactJournal() {
        long before = node.journal.compactionCount();
        for (int i = 1; i <= MAX_COMPACTION_PUTS && node.journal.compactionCount() == before; i++) {
            node.journal.put("filler", new SeriesLifecycleJournal.Entry("g-filler", i, Phase.ACTIVE, null));
        }
        assertTrue(node.journal.compactionCount() > before, "o journal não compactou");
    }

    @Test
    void lapideDeOutraGeracaoOuNaoConfirmadaNaoProvaNada() throws Exception {
        String other = "s-outra-geracao";
        tombstone(other, G1, Phase.FINISHED);
        String reserved = "s-reserva";
        node.journal.put(reserved, new SeriesLifecycleJournal.Entry(G1, HOUR, Phase.DELETED,
                placement(SELF, G1).withDeletion(new SeriesDeletion("op", now, List.of(SELF), false), now)));
        String mismatched = "s-reserva-de-outra-geracao";
        node.journal.put(mismatched, new SeriesLifecycleJournal.Entry(G1, HOUR, Phase.FINISHED,
                placement(SELF, G2).withDeletion(new SeriesDeletion("op", now, List.of(SELF), true), now)));
        for (String key : List.of(other, reserved, mismatched)) placeEverywhere(key, placement(SELF, G3));

        assertEquals(SeriesStatus.MIGRATING, write(other, G2).statusBySeries().get(other), "lápide é de outra geração");
        assertEquals(SeriesStatus.MIGRATING, write(reserved, G1).statusBySeries().get(reserved),
                "exclusão não confirmada");
        assertEquals(SeriesStatus.MIGRATING, write(mismatched, G1).statusBySeries().get(mismatched),
                "a exclusão confirmada é de outra geração");
    }

    @Test
    void purgeDoReconcileNaoProvaQueASerieFoiApagada() throws Exception {
        String elsewhere = "s-purge-viva";
        purged(elsewhere, G1);
        placeEverywhere(elsewhere, placement(OTHER, G1));
        String absent = "s-purge-ausente";
        purged(absent, G1);

        WriteBatchResponse response = writeBatch(sample(elsewhere, G1), sample(absent, G1));

        assertEquals(SeriesStatus.WRONG_OWNER, response.statusBySeries().get(elsewhere));
        assertEquals(OTHER, response.ownerBySeries().get(elsewhere), "a cópia viva está no outro nó");
        assertEquals(SeriesStatus.MIGRATING, response.statusBySeries().get(absent));
        assertNull(response.ownerBySeries().get(absent));
        assertTrue(response.errorBySeries().get(absent).contains("exclusão da geração " + G1 + " não confirmada"),
                response.errorBySeries().get(absent));
    }

    @Test
    void marcaDeExclusaoPerdidaNoLiderNaoDesfazAProvaLocalNemRecriaASerie() throws Exception {
        // A exclusão passou do ponto sem volta e este participante já apagou o objeto; numa troca de líder a marca se
        // perdeu, e o catálogo voltou a mostrar a mesma geração ACTIVE aqui. A lápide confirmada continua sendo prova, e
        // a recusa não é silenciosa: conta a amostra como falha e diz o status.
        for (Phase phase : List.of(Phase.DELETED, Phase.FINISHED)) {
            String key = "s-marca-perdida-" + phase;
            tombstone(key, G1, phase);
            placeEverywhere(key, placement(SELF, G1));
            long failedBefore = node.handler.metricsSnapshot().samplesFailed();

            WriteBatchResponse response = write(key, G1);

            assertEquals(SeriesStatus.SERIES_DELETED, response.statusBySeries().get(key));
            assertNotNull(response.errorBySeries().get(key));
            assertEquals(1L, node.handler.metricsSnapshot().samplesFailed() - failedBefore);
            assertEquals(SeriesStatus.SERIES_DELETED, open(key, G1).status());
            assertFalse(node.volume.storage().exists("series/" + key + ".ngrr"), "nenhuma série vazia no lugar");
            assertEquals(phase, node.journal.get(key).phase());
        }
        // Só o registro DELETED, sem a exclusão confirmada, não prova: a amostra fica retida no cliente.
        String unproven = "s-marca-perdida-sem-prova";
        purged(unproven, G1);
        placeEverywhere(unproven, placement(SELF, G1));
        assertEquals(SeriesStatus.MIGRATING, write(unproven, G1).statusBySeries().get(unproven),
                "o OPEN seria recusado: reabrir não adianta");
        assertEquals(SeriesStatus.MIGRATING, open(unproven, G1).status());
    }

    // ------------------------------------------------------------------ cópia removida com o placement de volta

    /** O que o nó tem de uma série que já não serve, e em que geração. */
    enum Leftover { PURGED, PURGED_FINISHED, RESERVED, TOMBSTONE, PURGED_OTHER_GENERATION, TOMBSTONE_OTHER_GENERATION }

    @ParameterizedTest
    @EnumSource(Leftover.class)
    void aRespostaSoMandaReabrirQuandoOOpenAceitaria(Leftover leftover) throws Exception {
        List<String> commands = new ArrayList<>(HANDLE_COMMANDS);
        commands.add(Commands.WRITE_BATCH);
        for (String command : commands) {
            for (String generation : Arrays.asList(G2, null)) {
                String key = "s-simetria-" + command.replace('.', '-') + "-" + generation;
                switch (leftover) {
                    case PURGED -> purged(key, G2);
                    case PURGED_FINISHED -> node.journal.put(key,
                            new SeriesLifecycleJournal.Entry(G2, HOUR, Phase.FINISHED, null));
                    case RESERVED -> node.journal.put(key, new SeriesLifecycleJournal.Entry(G2, HOUR, Phase.DELETED,
                            placement(SELF, G2).withDeletion(new SeriesDeletion("op", now, List.of(SELF), false), now)));
                    case TOMBSTONE -> tombstone(key, G2, Phase.FINISHED);
                    case PURGED_OTHER_GENERATION -> purged(key, G1);
                    case TOMBSTONE_OTHER_GENERATION -> tombstone(key, G1, Phase.FINISHED);
                }
                placeEverywhere(key, placement(SELF, G2));

                SeriesStatus answer = command.equals(Commands.WRITE_BATCH)
                        ? write(key, generation).statusBySeries().get(key) : call(command, key, generation).status();
                // A definição vem do handle, que conhece a geração do placement.
                SeriesStatus opened = open(key, G2).status();

                String what = command + " geração=" + generation;
                switch (leftover) {
                    case PURGED, PURGED_FINISHED, RESERVED -> {
                        assertEquals(SeriesStatus.MIGRATING, opened, what);
                        assertEquals(SeriesStatus.MIGRATING, answer, what);
                    }
                    case PURGED_OTHER_GENERATION, TOMBSTONE_OTHER_GENERATION -> {
                        assertEquals(SeriesStatus.OK, opened, what);
                        assertEquals(SeriesStatus.NOT_OPEN, answer, what);
                        assertEquals(SeriesStatus.OK, write(key, G2).statusBySeries().get(key), "voltou: " + what);
                    }
                    case TOMBSTONE -> {
                        // Com a prova, o OPEN encerra a série na hora: sem geração no pedido, quem decide é ele.
                        assertEquals(SeriesStatus.SERIES_DELETED, opened, what);
                        assertEquals(generation == null ? SeriesStatus.NOT_OPEN : SeriesStatus.SERIES_DELETED, answer, what);
                    }
                }
            }
        }
    }

    @Test
    void replicaAtrasadaNaoPrendeUmaSerieQueOOpenRecuperaria() throws Exception {
        // A réplica local ainda mostra aqui a geração removida; quem decide, como no OPEN, é o líder.
        String elsewhere = "s-replica-outro-no";
        String recreated = "s-replica-recriada";
        String absent = "s-replica-ausente";
        List<String> keys = List.of(elsewhere, recreated, absent);
        for (String key : keys) {
            staleReplica(key);
        }
        leader.put(elsewhere, placement(OTHER, G1));
        leader.put(recreated, placement(SELF, G2));

        // A primeira resposta não espera o líder.
        WriteBatchResponse first = writeBatch(sample(elsewhere, G1), sample(recreated, G2), sample(absent, G1));
        for (String key : keys) {
            assertEquals(SeriesStatus.MIGRATING, first.statusBySeries().get(key), key);
        }

        awaitWriteStatus(elsewhere, G1, SeriesStatus.WRONG_OWNER);
        awaitWriteStatus(recreated, G2, SeriesStatus.NOT_OPEN);
        awaitAnswered(absent);
        WriteBatchResponse response = writeBatch(sample(elsewhere, G1), sample(recreated, G2), sample(absent, G1));
        assertEquals(OTHER, response.ownerBySeries().get(elsewhere));
        assertEquals(SeriesStatus.NOT_OPEN, response.statusBySeries().get(recreated));
        assertEquals(SeriesStatus.MIGRATING, response.statusBySeries().get(absent));
        for (int i = 0; i < 10; i++) {
            assertEquals(SeriesStatus.MIGRATING, write(absent, G1).statusBySeries().get(absent));
        }
        for (String key : keys) {
            assertEquals(1, asked(key), "uma pergunta por série, também quando o líder não a conhece: " + key);
        }
        assertEquals(0, lookup.strong.get());

        assertEquals(SeriesStatus.OK, open(recreated, G2).status());
        assertEquals(SeriesStatus.OK, write(recreated, G2).statusBySeries().get(recreated));
        for (String command : HANDLE_COMMANDS) {
            Answer answer = call(command, elsewhere, G1);
            assertEquals(SeriesStatus.WRONG_OWNER, answer.status(), command);
            assertEquals(OTHER, answer.owner(), command);
        }
    }

    @Test
    void copiaRemovidaNaoSeguraOLoteNemOsComandosEnquantoOLiderNaoResponde() throws Exception {
        String healthy = "s-removida-sadia";
        openAt(healthy, G1);
        String removed = "s-removida-lider-mudo";
        staleReplica(removed);
        CountDownLatch leaderMute = new CountDownLatch(1);
        lookup.hold = leaderMute;
        try {
            for (int i = 0; i < 20; i++) {
                WriteBatchResponse response = withoutWaiting(
                        () -> writeBatch(sample(healthy, G1), sample(removed, G1)));
                assertEquals(SeriesStatus.OK, response.statusBySeries().get(healthy));
                assertEquals(SeriesStatus.MIGRATING, response.statusBySeries().get(removed));
            }
            for (String command : HANDLE_COMMANDS) {
                assertEquals(SeriesStatus.MIGRATING, withoutWaiting(() -> call(command, removed, G1)).status(), command);
            }
            await("pergunta em segundo plano", () -> asked(removed) > 0);
            assertEquals(1, asked(removed), "uma consulta por vez");
        } finally {
            leaderMute.countDown();
        }
    }

    @Test
    void copiaRemovidaNaoSomaASuaConsultaADaBarreiraDoLote() throws Exception {
        String barrier = "s-removida-com-barreira";
        openAt(barrier, G1);
        restart();
        String removed = "s-removida-junto-da-barreira";
        staleReplica(removed);
        lookup.failure = new IllegalStateException("líder lento");
        lookup.requestThread = Thread.currentThread();

        WriteBatchResponse response = writeBatch(sample(removed, G1), sample(barrier, G1));

        assertEquals(SeriesStatus.MIGRATING, response.statusBySeries().get(removed));
        assertEquals(SeriesStatus.NOT_OPEN, response.statusBySeries().get(barrier));
        assertEquals(List.of(List.of(barrier)), lookup.onRequestThread, "o lote só espera a consulta da barreira");
    }

    @Test
    void copiaRemovidaComOLiderForaSeguraEVoltaADecidirQuandoEleResponde() throws Exception {
        String healthy = "s-removida-sadia";
        openAt(healthy, G1);
        String removed = "s-removida-lider-fora";
        staleReplica(removed);
        String withoutEntry = "s-removida-sem-entrada";
        lookup.local.put(withoutEntry, placement(SELF, G1));
        lookup.failure = new IllegalStateException("líder lento");

        WriteBatchResponse response = writeBatch(sample(removed, G1), sample(withoutEntry, G1), sample(healthy, G1));
        assertEquals(SeriesStatus.MIGRATING, response.statusBySeries().get(removed));
        assertEquals(SeriesStatus.MIGRATING, response.statusBySeries().get(withoutEntry));
        assertEquals(SeriesStatus.OK, response.statusBySeries().get(healthy));

        // Depois da falha há uma folga; passada ela, a resposta do líder volta a valer sem outro empurrão.
        lookup.failure = null;
        leader.put(removed, placement(OTHER, G1));
        await("decisão do líder", () -> {
            now += 1_000L;
            return write(removed, G1).statusBySeries().get(removed) == SeriesStatus.WRONG_OWNER;
        });
    }

    @Test
    void respostaVelhaDoLiderValeAteARenovacaoEUmaReplicaNovaADescarta() throws Exception {
        String key = "s-removida-resposta-velha";
        staleReplica(key);
        leader.put(key, placement(OTHER, G1));
        awaitWriteStatus(key, G1, SeriesStatus.WRONG_OWNER);
        assertEquals(1, asked(key));

        // Pedidos espaçados e o líder mudo: a resposta velha continua valendo, e uma renovação sai.
        CountDownLatch leaderMute = new CountDownLatch(1);
        lookup.hold = leaderMute;
        try {
            now += 60_000L;
            assertEquals(SeriesStatus.WRONG_OWNER,
                    withoutWaiting(() -> write(key, G1)).statusBySeries().get(key));
            await("renovação pedida", () -> asked(key) == 2);
            // Sem líder conhecido também não há a quem perguntar, e a resposta continua servindo.
            lookup.leaderKnown = false;
            assertEquals(SeriesStatus.WRONG_OWNER, write(key, G1).statusBySeries().get(key));
            lookup.leaderKnown = true;
            // A réplica andou: a resposta é anterior a ela e não decide mais.
            now += 1L;
            lookup.local.put(key, placement(SELF, G1));
            assertEquals(SeriesStatus.MIGRATING,
                    withoutWaiting(() -> write(key, G1)).statusBySeries().get(key));
        } finally {
            leader.put(key, placement(STALE_OWNER, G1));
            leaderMute.countDown();
        }
        await("resposta renovada", () -> {
            WriteBatchResponse response = write(key, G1);
            return STALE_OWNER.equals(response.ownerBySeries().get(key));
        });
    }

    @Test
    void semLiderConhecidoACopiaRemovidaFicaRetidaSemPerguntar() throws Exception {
        String key = "s-removida-sem-lider";
        staleReplica(key);
        leader.put(key, placement(OTHER, G1));
        lookup.leaderKnown = false;
        for (int i = 0; i < 3; i++) {
            now += 60_000L;
            assertEquals(SeriesStatus.MIGRATING, write(key, G1).statusBySeries().get(key));
        }
        assertEquals(0, asked(key));
        lookup.leaderKnown = true;
        awaitWriteStatus(key, G1, SeriesStatus.WRONG_OWNER);
    }

    /** O que o líder respondeu sobre a cópia removida de {@code G1}. */
    enum Kept { ABSENT, SAME_GENERATION_HERE, OTHER_GENERATION_HERE, OTHER_NODE, OTHER_NODE_OTHER_GENERATION, DELETING }

    @ParameterizedTest
    @EnumSource(Kept.class)
    void respostaGuardadaNuncaProvaExclusaoNemLiberaGravacao(Kept kept) throws Exception {
        String key = "s-guardada";
        staleReplica(key);
        SeriesPlacement atLeader = switch (kept) {
            case ABSENT -> null;
            case SAME_GENERATION_HERE -> placement(SELF, G1);
            case OTHER_GENERATION_HERE -> placement(SELF, G2);
            case OTHER_NODE -> placement(OTHER, G1);
            case OTHER_NODE_OTHER_GENERATION -> placement(OTHER, G2);
            case DELETING -> placement(SELF, G1).withDeletion(
                    new SeriesDeletion("op", now, List.of(SELF), true), now);
        };
        if (atLeader != null) leader.put(key, atLeader);
        write(key, G1);
        awaitAnswered(key);
        SeriesLifecycleJournal.Entry before = node.journal.get(key);

        List<String> commands = new ArrayList<>(HANDLE_COMMANDS);
        commands.add(Commands.WRITE_BATCH);
        for (String generation : Arrays.asList(G1, G2, G3, null)) {
            for (String command : commands) {
                SeriesStatus answer = command.equals(Commands.WRITE_BATCH)
                        ? write(key, generation).statusBySeries().get(key) : call(command, key, generation).status();
                boolean here = kept == Kept.OTHER_GENERATION_HERE && (generation == null || generation.equals(G2));
                SeriesStatus expected = kept == Kept.OTHER_NODE || kept == Kept.OTHER_NODE_OTHER_GENERATION
                        ? SeriesStatus.WRONG_OWNER : here ? SeriesStatus.NOT_OPEN : SeriesStatus.MIGRATING;
                assertEquals(expected, answer, command + " geração=" + generation);
            }
        }
        assertEquals(1, asked(key), "todas saíram da resposta guardada");
        assertEquals(before, node.journal.get(key));
        assertFalse(node.registry.isOpen(key));
        assertFalse(node.volume.storage().exists("series/" + key + ".ngrr"));
        assertEquals(0L, node.handler.metricsSnapshot().samplesWritten());

        // Uma entrada ACTIVE da geração que a resposta mostra, sem a série em serviço, continua sem provar a anterior.
        node.journal.put(key, new SeriesLifecycleJournal.Entry(G2, HOUR, Phase.ACTIVE, null));
        assertEquals(SeriesStatus.NOT_OPEN, write(key, G1).statusBySeries().get(key));
    }

    // ------------------------------------------------------------------ líder atrasado

    @Test
    void liderAtrasadoSeguraAEscritaEQuandoSeAtualizaEntrega() throws Exception {
        String moved = "s-lider-atrasado-outro-no";
        String here = "s-lider-atrasado-mesmo-no";
        for (String key : List.of(moved, here)) {
            tombstone(key, G1, Phase.FINISHED);
            placeEverywhere(key, placement(SELF, G1));
        }
        WriteBatchResponse stale = writeBatch(sample(moved, G2), sample(here, G2));
        assertEquals(SeriesStatus.MIGRATING, stale.statusBySeries().get(moved));
        assertEquals(SeriesStatus.MIGRATING, stale.statusBySeries().get(here));

        now += 1_000L;
        placeEverywhere(moved, placement(OTHER, G2));
        placeEverywhere(here, placement(SELF, G2));
        WriteBatchResponse caughtUp = writeBatch(sample(moved, G2), sample(here, G2));
        assertEquals(SeriesStatus.WRONG_OWNER, caughtUp.statusBySeries().get(moved));
        assertEquals(OTHER, caughtUp.ownerBySeries().get(moved));
        assertEquals(SeriesStatus.NOT_OPEN, caughtUp.statusBySeries().get(here));
        assertEquals(SeriesStatus.OK, open(here, G2).status());
        assertEquals(SeriesStatus.OK, write(here, G2).statusBySeries().get(here));
    }

    // ------------------------------------------------------------------ ausência nunca prova

    @Test
    void placementAusenteNuncaViraApagadaNemErro() throws Exception {
        // gate(): entrada de outra geração, catálogo vazio.
        String gate = "s-gate";
        tombstone(gate, G1, Phase.FINISHED);
        // gateWithoutEntry(): dono local, sem entrada no journal e sem placement no líder.
        String withoutEntry = "s-sem-entrada";
        lookup.local.put(withoutEntry, placement(SELF, G1));
        // Barreira de dono: vínculo persistido, processo reiniciado, placement sumiu do líder.
        String barrier = "s-barreira";
        openAt(barrier, G1);
        String healthy = "s-sadia";
        openAt(healthy, G1);
        restart();
        leader.remove(barrier);
        long failedBefore = node.handler.metricsSnapshot().samplesFailed();

        WriteBatchResponse response = writeBatch(sample(gate, G2), sample(withoutEntry, G1), sample(barrier, G1),
                sample(healthy, G1));

        for (String key : List.of(gate, withoutEntry, barrier)) {
            assertEquals(SeriesStatus.MIGRATING, response.statusBySeries().get(key), key);
            assertNull(response.ownerBySeries().get(key), key);
            assertNotNull(response.errorBySeries().get(key), "a mensagem diz a causa: " + key);
        }
        assertEquals(SeriesStatus.OK, response.statusBySeries().get(healthy),
                "a série sem placement não derruba as demais do lote");
        assertNull(node.journal.get(withoutEntry), "a recusa não cria a entrada");
        assertFalse(node.registry.isOpen(barrier));
        assertEquals(failedBefore, node.handler.metricsSnapshot().samplesFailed(),
                "recusa retentável não conta amostra como falha");

        // beforeOpen(): OPEN de uma geração que o líder não mostra.
        SeriesStatusResponse opened = open(gate, G2);
        assertEquals(SeriesStatus.MIGRATING, opened.status());
        assertTrue(opened.message().contains("sem placement no líder"), opened.message());
        assertEquals(SeriesStatus.SERIES_DELETED, open(gate, G1).status(), "a lápide confirmada prova a geração dela");
        assertEquals(SeriesStatus.WRONG_OWNER, open(gate, null).status(), "sem geração, como antes");
    }

    @Test
    void recusaDaBarreiraDeDonoLevaACausaEmCadaComando() throws Exception {
        String absent = "s-barreira-sem-placement";
        String newer = "s-barreira-mais-nova";
        for (String key : List.of(absent, newer)) openAt(key, G1);
        restart();
        leader.remove(absent);
        leader.put(newer, placement(SELF, G2));

        for (String command : HANDLE_COMMANDS) {
            Answer missing = call(command, absent, G1);
            assertEquals(SeriesStatus.MIGRATING, missing.status(), command);
            assertTrue(missing.message().contains("sem placement no líder"), command + ": " + missing.message());
            Answer other = call(command, newer, G1);
            assertEquals(SeriesStatus.MIGRATING, other.status(), command);
            assertTrue(other.message().contains("o líder mostra a geração " + G2), command + ": " + other.message());
        }
    }

    @Test
    void openDeOutraGeracaoSegueOPlacementDoLider() throws Exception {
        String elsewhere = "s-open-outro-no";
        placeEverywhere(elsewhere, placement(OTHER, G2));
        SeriesStatusResponse redirected = open(elsewhere, G1);
        assertEquals(SeriesStatus.WRONG_OWNER, redirected.status());
        assertEquals(OTHER, redirected.ownerNodeId());

        String successor = "s-open-sucessora";
        openAt(successor, G2);
        assertEquals(SeriesStatus.SERIES_DELETED, open(successor, G1).status(),
                "a entrada ACTIVE daqui é da geração que o líder mostra");

        String unknown = "s-open-desconhecida";
        placeEverywhere(unknown, placement(SELF, G2));
        SeriesStatusResponse held = open(unknown, G1);
        assertEquals(SeriesStatus.MIGRATING, held.status());
        assertTrue(held.message().contains("o líder mostra a geração " + G2), held.message());
        assertNull(node.journal.get(unknown), "o OPEN recusado não cria a entrada");

        // O líder voltou a mostrar, neste nó, uma geração purgada daqui: nem apagada nem uma série vazia no lugar.
        String purged = "s-open-purge";
        purged(purged, G1);
        placeEverywhere(purged, placement(SELF, G1));
        assertEquals(SeriesStatus.MIGRATING, open(purged, G1).status());
        assertFalse(node.volume.storage().exists("series/" + purged + ".ngrr"));
        assertEquals(Phase.DELETED, node.journal.get(purged).phase());
    }

    @Test
    void openSoProvaPelaSucessoraNaGeracaoEmServicoQueOLiderMostra() throws Exception {
        // O líder mostra aqui uma geração que não é a da entrada: ela não é a sucessora em serviço.
        String newer = "s-open-lider-mais-novo";
        openAt(newer, G2);
        placeEverywhere(newer, placement(SELF, G3));
        SeriesStatusResponse held = open(newer, G1);
        assertEquals(SeriesStatus.MIGRATING, held.status());
        assertTrue(held.message().contains("o líder mostra a geração " + G3), held.message());

        // A sucessora está saindo deste nó: a posse não está decidida.
        String moving = "s-open-sucessora-migrando";
        openAt(moving, G2);
        placeEverywhere(moving, SeriesPlacement.migrating(placement(SELF, G2), OTHER, "m1", now));
        assertEquals(SeriesStatus.MIGRATING, open(moving, G1).status());
    }

    @Test
    void openComLapideConfirmadaRespondeApagadaMesmoComASucessoraNoutroNo() throws Exception {
        String key = "s-open-lapide-sucessora-fora";
        tombstone(key, G1, Phase.FINISHED);
        placeEverywhere(key, placement(OTHER, G2));

        assertEquals(SeriesStatus.SERIES_DELETED, open(key, G1).status(), "a lápide prova a geração dela");
        SeriesStatusResponse redirected = open(key, G2);
        assertEquals(SeriesStatus.WRONG_OWNER, redirected.status());
        assertEquals(OTHER, redirected.ownerNodeId());
    }

    // ------------------------------------------------------------------ regra (b): sucessora em serviço

    @Test
    void sucessoraEmServicoProvaAApagadaEDepoisDoRestartSoComAPosseConfirmada() throws Exception {
        String key = "s-sucessora";
        openAt(key, G2);
        int before = queries();
        assertEquals(SeriesStatus.SERIES_DELETED, write(key, G1).statusBySeries().get(key));
        assertEquals(before, queries());
        restart();

        assertTrue(node.registry.needsOwnerBarrier(key));
        assertEquals(SeriesStatus.MIGRATING, write(key, G1).statusBySeries().get(key),
                "sem posse confirmada neste processo, a entrada pode ser antiga");
        assertEquals(SeriesStatus.OK, write(key, G2).statusBySeries().get(key));
        assertEquals(SeriesStatus.SERIES_DELETED, write(key, G1).statusBySeries().get(key));
    }

    @Test
    void sucessoraSoProvaComADecisaoNaMesmaGeracaoESemExclusao() throws Exception {
        String other = "s-sucessora-outra-geracao";
        String deleting = "s-sucessora-em-exclusao";
        String moved = "s-sucessora-outro-dono";
        for (String key : List.of(other, deleting, moved)) openAt(key, G2);
        placeEverywhere(other, placement(SELF, G3));
        placeEverywhere(deleting, placement(SELF, G2).withDeletion(
                new SeriesDeletion("op", now, List.of(SELF), false), now));
        placeEverywhere(moved, placement(OTHER, G2));

        WriteBatchResponse response = writeBatch(sample(other, G1), sample(deleting, G1), sample(moved, G1));

        assertEquals(SeriesStatus.MIGRATING, response.statusBySeries().get(other));
        assertEquals(SeriesStatus.MIGRATING, response.statusBySeries().get(deleting));
        assertEquals(SeriesStatus.WRONG_OWNER, response.statusBySeries().get(moved));
        assertEquals(OTHER, response.ownerBySeries().get(moved));
    }

    @Test
    void entradaRemovidaDaGeracaoDoLiderNaoEUmaSucessoraEmServico() throws Exception {
        // A geração que o líder mostra aqui é a da entrada, mas a cópia dela saiu por um PURGE: não está em serviço, e a
        // escrita da geração anterior não tem prova de nada.
        String confirmed = "s-purge-da-sucessora";
        purged(confirmed, G2);
        leader.put(confirmed, placement(SELF, G2));

        assertEquals(SeriesStatus.MIGRATING, write(confirmed, G1).statusBySeries().get(confirmed));
        assertEquals(SeriesStatus.MIGRATING, open(confirmed, G1).status());
        assertEquals(Phase.DELETED, node.journal.get(confirmed).phase());
    }

    @Test
    void sucessoraSemVinculoSoProvaComODonoConfirmadoNoLider() throws Exception {
        // Entrada ACTIVE sem vínculo persistido, como a que a 8.15 deixou, num processo que ainda não abriu a série: a
        // barreira de dono não se aplica a ela, então só a leitura forte da própria recusa confirma a posse.
        String confirmed = "s-sem-vinculo-confirmada";
        String moved = "s-sem-vinculo-outro-dono";
        String newer = "s-sem-vinculo-mais-nova";
        String replica = "s-sem-vinculo-so-replica";
        String unreachable = "s-sem-vinculo-lider-fora";
        for (String key : List.of(confirmed, moved, newer, replica, unreachable)) {
            node.journal.put(key, new SeriesLifecycleJournal.Entry(G2, HOUR, Phase.ACTIVE, null));
            assertFalse(node.registry.needsOwnerBarrier(key), "sem vínculo não há barreira: " + key);
        }
        leader.put(confirmed, placement(SELF, G2));
        leader.put(moved, placement(OTHER, G2));
        leader.put(newer, placement(SELF, G3));
        // A réplica local se diz dona e a recusa não consulta ninguém; no líder a série já é de outro nó.
        lookup.local.put(replica, placement(SELF, G2));
        leader.put(replica, placement(OTHER, G2));

        assertEquals(SeriesStatus.SERIES_DELETED, write(confirmed, G1).statusBySeries().get(confirmed));
        WriteBatchResponse redirected = write(moved, G1);
        assertEquals(SeriesStatus.WRONG_OWNER, redirected.statusBySeries().get(moved));
        assertEquals(OTHER, redirected.ownerBySeries().get(moved));
        assertEquals(SeriesStatus.MIGRATING, write(newer, G1).statusBySeries().get(newer));
        int before = queries();
        assertEquals(SeriesStatus.MIGRATING, write(replica, G1).statusBySeries().get(replica));
        assertEquals(before, queries(), "a recusa não ganha consulta");

        lookup.failure = new IllegalStateException("líder lento");
        assertEquals(SeriesStatus.MIGRATING, write(unreachable, G1).statusBySeries().get(unreachable));
        lookup.leaderKnown = false;
        assertEquals(SeriesStatus.MIGRATING, write(unreachable, G1).statusBySeries().get(unreachable));

        // Aberta a sucessora neste processo (o OPEN passa pelo líder), a réplica local basta.
        lookup.failure = null;
        lookup.leaderKnown = true;
        leader.put(replica, placement(SELF, G2));
        assertEquals(SeriesStatus.OK, open(replica, G2).status());
        assertEquals(SeriesStatus.SERIES_DELETED, write(replica, G1).statusBySeries().get(replica));
    }

    // ------------------------------------------------------------------ dono = este nó, geração da escrita

    @Test
    void diarioComGeracaoAnteriorEDonoAquiReabreUmaVezEAceitaAEscrita() throws Exception {
        String tombstoned = "s-diario-lapide";
        tombstone(tombstoned, G1, Phase.FINISHED);
        String active = "s-diario-active";
        node.journal.put(active, new SeriesLifecycleJournal.Entry(G1, HOUR, Phase.ACTIVE, null));
        for (String key : List.of(tombstoned, active)) {
            placeEverywhere(key, placement(SELF, G2));
            assertEquals(SeriesStatus.NOT_OPEN, write(key, G2).statusBySeries().get(key), key);
            assertEquals(SeriesStatus.OK, open(key, G2).status(), key);
            assertEquals(SeriesStatus.OK, write(key, G2).statusBySeries().get(key), "um OPEN basta: " + key);
            assertEquals(G2, node.journal.get(key).generationId(), key);
        }
    }

    @Test
    void escritaSemGeracaoNuncaERespondidaComoApagada() throws Exception {
        String mine = "s-sem-geracao-aqui";
        String elsewhere = "s-sem-geracao-outro";
        String absent = "s-sem-geracao-ausente";
        for (String key : List.of(mine, elsewhere, absent)) tombstone(key, G1, Phase.FINISHED);
        placeEverywhere(mine, placement(SELF, G2));
        placeEverywhere(elsewhere, placement(OTHER, G2));

        WriteBatchResponse response = writeBatch(sample(mine, null), sample(elsewhere, null), sample(absent, null));

        assertEquals(SeriesStatus.NOT_OPEN, response.statusBySeries().get(mine));
        assertEquals(SeriesStatus.WRONG_OWNER, response.statusBySeries().get(elsewhere));
        assertEquals(OTHER, response.ownerBySeries().get(elsewhere));
        assertEquals(SeriesStatus.MIGRATING, response.statusBySeries().get(absent));
    }

    @Test
    void exclusaoEmCursoNoLiderSeguraAEscritaEmVezDeMandarReabrir() throws Exception {
        String key = "s-purge-em-exclusao";
        purged(key, G1);
        placeEverywhere(key, placement(SELF, G1).withDeletion(
                new SeriesDeletion("op", now, List.of(SELF), false), now));

        assertEquals(SeriesStatus.MIGRATING, write(key, G1).statusBySeries().get(key));
        assertEquals(SeriesStatus.MIGRATING, write(key, null).statusBySeries().get(key));
    }

    // ------------------------------------------------------------------ dono informado

    @Test
    void donoInformadoVemDaDecisaoConfirmadaENaoDaReplicaLocal() throws Exception {
        String key = "s-dono-confirmado";
        tombstone(key, G1, Phase.FINISHED);
        lookup.local.put(key, placement(STALE_OWNER, G1));
        leader.put(key, placement(OTHER, G2));

        WriteBatchResponse response = write(key, G2);
        assertEquals(SeriesStatus.WRONG_OWNER, response.statusBySeries().get(key));
        assertEquals(OTHER, response.ownerBySeries().get(key));
        for (String command : HANDLE_COMMANDS) {
            Answer answer = call(command, key, G2);
            assertEquals(SeriesStatus.WRONG_OWNER, answer.status(), command);
            assertEquals(OTHER, answer.owner(), command);
        }
    }

    @Test
    void semEntradaNoJournalOOutroDonoLidoNoLiderRedireciona() throws Exception {
        String key = "s-sem-entrada-outro-dono";
        lookup.local.put(key, placement(SELF, G1));
        leader.put(key, placement(OTHER, G2));

        WriteBatchResponse response = write(key, G1);

        assertEquals(SeriesStatus.WRONG_OWNER, response.statusBySeries().get(key));
        assertEquals(OTHER, response.ownerBySeries().get(key));
        assertNull(node.journal.get(key), "a recusa não cria a entrada");
    }

    // ------------------------------------------------------------------ quarentena

    @Test
    void quarentenaSoETerminalSemOutroDonoConhecido() throws Exception {
        Map<String, SeriesStatus> expected = new LinkedHashMap<>();
        expected.put("s-quarentena-outro", SeriesStatus.WRONG_OWNER);
        expected.put("s-quarentena-migrando", SeriesStatus.MIGRATING);
        expected.put("s-quarentena-excluindo", SeriesStatus.MIGRATING);
        expected.put("s-quarentena-aqui", SeriesStatus.QUARANTINED);
        expected.put("s-quarentena-ausente", SeriesStatus.QUARANTINED);
        for (String key : expected.keySet()) {
            node.journal.put(key, new SeriesLifecycleJournal.Entry(G1, HOUR, Phase.QUARANTINED, null));
        }
        placeEverywhere("s-quarentena-outro", placement(OTHER, G1));
        placeEverywhere("s-quarentena-migrando", SeriesPlacement.migrating(placement(OTHER, G1), SELF, "m1", now));
        placeEverywhere("s-quarentena-excluindo", placement(SELF, G1).withDeletion(
                new SeriesDeletion("op", now, List.of(SELF), false), now));
        placeEverywhere("s-quarentena-aqui", placement(SELF, G1));

        WriteBatchResponse response = writeBatch(expected.keySet().stream().map(key -> sample(key, G1))
                .toArray(SeriesWrite[]::new));
        assertEquals(expected, new LinkedHashMap<>(response.statusBySeries()));
        assertEquals(Map.of("s-quarentena-outro", OTHER), response.ownerBySeries());
        expected.forEach((key, status) -> {
            for (String command : HANDLE_COMMANDS) assertEquals(status, call(command, key, G1).status(), command + key);
        });

        // Sem líder, a quarentena continua terminal: nada aponta outro dono.
        lookup.leaderKnown = false;
        now += 10_000L;
        assertEquals(SeriesStatus.QUARANTINED,
                write("s-quarentena-ausente", G1).statusBySeries().get("s-quarentena-ausente"));
        assertEquals(SeriesStatus.QUARANTINED, call(Commands.READ, "s-quarentena-ausente", G1).status());
    }

    @Test
    void openEmQuarentenaSegueOOutroDonoDoLider() throws Exception {
        for (String key : List.of("s-open-q-outro", "s-open-q-aqui", "s-open-q-ausente", "s-open-q-migrando",
                "s-open-q-excluindo")) {
            node.journal.put(key, new SeriesLifecycleJournal.Entry(G1, HOUR, Phase.QUARANTINED, null));
        }
        placeEverywhere("s-open-q-outro", placement(OTHER, G1));
        placeEverywhere("s-open-q-aqui", placement(SELF, G1));
        placeEverywhere("s-open-q-migrando", SeriesPlacement.migrating(placement(OTHER, G1), SELF, "m1", now));
        placeEverywhere("s-open-q-excluindo", placement(SELF, G1).withDeletion(
                new SeriesDeletion("op", now, List.of(SELF), false), now));

        SeriesStatusResponse redirected = open("s-open-q-outro", G1);
        assertEquals(SeriesStatus.WRONG_OWNER, redirected.status());
        assertEquals(OTHER, redirected.ownerNodeId());
        assertEquals(SeriesStatus.QUARANTINED, open("s-open-q-aqui", G1).status());
        assertEquals(SeriesStatus.QUARANTINED, open("s-open-q-ausente", G1).status());
        assertEquals(SeriesStatus.MIGRATING, open("s-open-q-migrando", G1).status());
        assertEquals(SeriesStatus.MIGRATING, open("s-open-q-excluindo", G1).status());
    }

    // ------------------------------------------------------------------ comandos do handle

    @Test
    void comandosDoHandleSeguemAsMesmasLinhasDaEscritaEOCloseNaoConsulta() throws Exception {
        Map<String, SeriesStatus> expected = new LinkedHashMap<>();
        expected.put("s-cmd-outro-dono", SeriesStatus.WRONG_OWNER);
        expected.put("s-cmd-migrando", SeriesStatus.MIGRATING);
        expected.put("s-cmd-geracao-daqui", SeriesStatus.NOT_OPEN);
        expected.put("s-cmd-outra-geracao", SeriesStatus.MIGRATING);
        expected.put("s-cmd-ausente", SeriesStatus.MIGRATING);
        for (String key : expected.keySet()) tombstone(key, G1, Phase.FINISHED);
        placeEverywhere("s-cmd-outro-dono", placement(OTHER, G2));
        placeEverywhere("s-cmd-migrando", SeriesPlacement.migrating(placement(OTHER, G2), SELF, "m1", now));
        placeEverywhere("s-cmd-geracao-daqui", placement(SELF, G2));
        placeEverywhere("s-cmd-outra-geracao", placement(SELF, G3));
        String successor = "s-cmd-sucessora";
        openAt(successor, G2);

        for (String command : HANDLE_COMMANDS) {
            expected.forEach((key, status) -> {
                Answer answer = call(command, key, G2);
                assertEquals(status, answer.status(), command + " " + key);
                assertEquals(status == SeriesStatus.WRONG_OWNER ? OTHER : SELF, answer.owner(), command + " " + key);
            });
            assertEquals(SeriesStatus.SERIES_DELETED, call(command, successor, G1).status(), command);
        }

        // Sem líder: a falha da consulta também é retentável, nunca uma exceção nem apagada.
        lookup.failure = new IllegalStateException("líder lento");
        now += 10_000L;
        for (String command : HANDLE_COMMANDS) {
            Answer answer = call(command, "s-cmd-ausente", G2);
            assertEquals(SeriesStatus.MIGRATING, answer.status(), command);
            assertTrue(answer.message().contains("decisão=indisponível"), answer.message());
        }

        int before = queries();
        for (String key : expected.keySet()) {
            assertEquals(SeriesStatus.SERIES_DELETED, call(Commands.CLOSE, key, G2).status(),
                    "CLOSE não muda: " + key);
        }
        assertEquals(before, queries(), "CLOSE não consulta o dono");
    }

    // ------------------------------------------------------------------ sem líder

    @Test
    void semLiderOLoteMistoNaoRecusaAsSeriesSadias() throws Exception {
        String purgedFirst = "s-a-purge";
        String healthyFirst = "s-b-sadia";
        String withoutEntry = "s-c-sem-entrada";
        String purgedSecond = "s-d-purge";
        String redirected = "s-e-outro-dono";
        String redirectedWithoutEntry = "s-f-outro-dono-sem-entrada";
        String healthyLast = "s-g-sadia";
        openAt(healthyFirst, G1);
        openAt(healthyLast, G1);
        for (String key : List.of(purgedFirst, purgedSecond)) {
            purged(key, G1);
            // Como na exclusão no mesmo processo: a decisão de dono só aceita a leitura forte, que sem líder falha.
            node.registry.forget(key);
        }
        lookup.local.put(withoutEntry, placement(SELF, G1));
        tombstone(redirected, G1, Phase.FINISHED);
        lookup.local.put(redirected, placement(OTHER, G2));
        lookup.local.put(redirectedWithoutEntry, placement(OTHER, G1));
        lookup.leaderKnown = false;
        lookup.failure = new IllegalStateException("sem líder");
        int strongBefore = lookup.strong.get();
        int readsBefore = lifecycleReads.get();

        WriteBatchResponse response = writeBatch(sample(purgedFirst, G1), sample(healthyFirst, G1),
                sample(withoutEntry, G1), sample(purgedSecond, G1), sample(redirected, G2),
                sample(redirectedWithoutEntry, G1), sample(healthyLast, G1));

        assertEquals(SeriesStatus.OK, response.statusBySeries().get(healthyFirst));
        assertEquals(SeriesStatus.OK, response.statusBySeries().get(healthyLast));
        for (String key : List.of(purgedFirst, purgedSecond, withoutEntry)) {
            assertEquals(SeriesStatus.MIGRATING, response.statusBySeries().get(key), key);
        }
        for (String key : List.of(redirected, redirectedWithoutEntry)) {
            assertEquals(SeriesStatus.WRONG_OWNER, response.statusBySeries().get(key),
                    "sem líder, vale o outro dono da réplica local, como antes: " + key);
            assertEquals(OTHER, response.ownerBySeries().get(key));
        }
        assertEquals(1, lookup.strong.get() - strongBefore,
                "depois da primeira falha o lote não espera o líder de novo");
        assertEquals(readsBefore, lifecycleReads.get(), "nem pela leitura do gate");
        assertEquals(List.of(), lookup.batches);
        assertNull(node.journal.get(withoutEntry));
    }

    @Test
    void ausenciaEmCacheComAFalhaDoLiderNaPropriaSerieRespondeMigrating() throws Exception {
        String key = "s-cache-ausente";
        cacheAbsence(key);
        lookup.failure = new IllegalStateException("líder lento");
        int strongBefore = lookup.strong.get();

        // A leitura da própria série falha no gate.
        assertHeldWithoutOwner(write(key, G1), key);
        assertEquals(strongBefore, lookup.strong.get(), "a ausência veio do cache");
    }

    @Test
    void ausenciaEmCacheComAFalhaDoLiderEmOutraSerieDoLoteRespondeMigrating() throws Exception {
        String key = "s-cache-ausente-lote";
        cacheAbsence(key);
        lookup.failure = new IllegalStateException("líder lento");
        int readsBefore = lifecycleReads.get();

        // Outra série do lote já esgotou o líder: a leitura desta nem é tentada.
        WriteBatchResponse response = writeBatch(sample("s-a-desconhecida", G1), sample(key, G1));
        assertHeldWithoutOwner(response, key);
        assertHeldWithoutOwner(response, "s-a-desconhecida");
        assertEquals(readsBefore, lifecycleReads.get());
    }

    /** Uma escrita sem placement no líder, que deixa a ausência no cache da decisão de dono. */
    private void cacheAbsence(String key) {
        assertEquals(SeriesStatus.MIGRATING, write(key, G1).statusBySeries().get(key));
    }

    private void assertHeldWithoutOwner(WriteBatchResponse response, String key) {
        assertEquals(SeriesStatus.MIGRATING, response.statusBySeries().get(key), key);
        assertNull(response.ownerBySeries().get(key), key);
        assertNotNull(response.errorBySeries().get(key), "a mensagem diz a causa: " + key);
        assertNull(node.journal.get(key), "a recusa não cria a entrada: " + key);
    }

    @Test
    void depoisDaPrimeiraFalhaOLoteNaoConsultaOLiderDeNovo() throws Exception {
        String healthy = "s-c-sadia";
        openAt(healthy, G1);
        String first = "s-a-sem-entrada";
        String second = "s-b-sem-entrada";
        for (String key : List.of(first, second)) lookup.local.put(key, placement(SELF, G1));
        lookup.failure = new IllegalStateException("líder lento");
        int readsBefore = lifecycleReads.get();

        // A falha aparece na leitura do gate: a segunda série não a repete, e a sadia segue.
        WriteBatchResponse response = writeBatch(sample(first, G1), sample(second, G1), sample(healthy, G1));
        assertHeldWithoutOwner(response, first);
        assertHeldWithoutOwner(response, second);
        assertEquals(SeriesStatus.OK, response.statusBySeries().get(healthy));
        assertEquals(readsBefore + 1, lifecycleReads.get(), "uma leitura forte por lote");

        // A falha aparece na decisão de dono, com um líder conhecido: o redirecionamento não paga a confirmação.
        String redirected = "s-b-outro-dono";
        lookup.local.put(redirected, placement(OTHER, G1));
        WriteBatchResponse redirect = writeBatch(sample("s-a-desconhecida", G1), sample(redirected, G1));
        assertEquals(SeriesStatus.MIGRATING, redirect.statusBySeries().get("s-a-desconhecida"));
        assertEquals(SeriesStatus.WRONG_OWNER, redirect.statusBySeries().get(redirected));
        assertEquals(OTHER, redirect.ownerBySeries().get(redirected));
        assertEquals(List.of(), lookup.batches, "a confirmação esperaria o líder outra vez");
    }

    // ------------------------------------------------------------------ custo

    @Test
    void consultasAoLiderNoCaminhoNormalSaoAsDeAntes() throws Exception {
        openAt("s-n1", G1);
        openAt("s-n2", G1);
        int readsAfterOpen = lifecycleReads.get();
        int before = queries();
        for (int i = 0; i < 3; i++) {
            WriteBatchResponse response = writeBatch(sample("s-n1", G1), sample("s-n2", G1));
            assertEquals(SeriesStatus.OK, response.statusBySeries().get("s-n1"));
            assertEquals(SeriesStatus.OK, response.statusBySeries().get("s-n2"));
        }
        for (String command : HANDLE_COMMANDS) {
            assertEquals(SeriesStatus.OK, call(command, "s-n1", G1).status(), command);
        }
        assertEquals(before, queries(), "séries abertas e aceitas: nenhuma consulta");
        assertEquals(readsAfterOpen, lifecycleReads.get(), "nem leitura forte do lifecycle");

        // Recusa sem prova no lote: a decisão de dono é a que o lote já calculava, aqui toda local.
        tombstone("s-n3", G1, Phase.FINISHED);
        lookup.local.put("s-n3", placement(SELF, G1));
        assertEquals(SeriesStatus.MIGRATING, write("s-n3", G2).statusBySeries().get("s-n3"));
        assertEquals(before, queries());
        assertEquals(readsAfterOpen, lifecycleReads.get());

        restart();
        for (int i = 0; i < 3; i++) writeBatch(sample("s-n1", G1), sample("s-n2", G1));
        assertEquals(List.of(List.of("s-n1", "s-n2")), lookup.batches, "uma barreira por série por processo");
        assertEquals(readsAfterOpen, lifecycleReads.get());

        // Sem entrada no journal: uma leitura forte do gate, reaproveitada por receipts().
        placeEverywhere("s-n4", placement(SELF, G1));
        assertEquals(SeriesStatus.NOT_OPEN, write("s-n4", G1).statusBySeries().get("s-n4"));
        assertEquals(readsAfterOpen + 1, lifecycleReads.get());
    }

    // ------------------------------------------------------------------ sinais

    @Test
    void recusaSemProvaContaSempreEAvisaNoMaximoUmaVezPorMinuto() throws Exception {
        String key = "s-sinal";
        purged(key, G1);
        String proven = "s-sinal-provada";
        tombstone(proven, G1, Phase.FINISHED);
        String redirected = "s-sinal-outro-dono";
        purged(redirected, G1);
        placeEverywhere(redirected, placement(OTHER, G2));
        String unknown = "s-sinal-sem-entrada";
        String newer = "s-sinal-dono-aqui";
        purged(newer, G1);
        placeEverywhere(newer, placement(SELF, G3));
        List<String> warnings = new CopyOnWriteArrayList<>();
        Handler capture = new Handler() {
            @Override public void publish(LogRecord record) {
                if (record.getMessage() != null && record.getMessage().startsWith("NGRRD_DELETED_UNCONFIRMED")) {
                    warnings.add(record.getMessage());
                }
            }
            @Override public void flush() { }
            @Override public void close() { }
        };
        Logger logger = Logger.getLogger(SeriesLifecycleService.class.getName());
        logger.addHandler(capture);
        try {
            write(proven, G1);
            assertEquals(SeriesStatus.WRONG_OWNER, write(redirected, G1).statusBySeries().get(redirected));
            assertEquals(0L, unconfirmed(), "exclusão provada e redirecionamento não retêm amostras");

            for (int i = 0; i < 3; i++) write(key, G2);
            write(unknown, G1);
            assertEquals(4L, unconfirmed());
            assertEquals(1, warnings.size(), "o limite é do nó, não por série: " + warnings);
            assertTrue(warnings.get(0).contains("série=" + key + " geraçãoPedido=" + G2 + " geraçãoLocal=" + G1
                    + " fase=DELETED resposta=MIGRATING dono=nenhum fonteDono=líder suprimidos=0 ação='"),
                    warnings.toString());
            assertTrue(warnings.get(0).contains("reabra-a na aplicação"), warnings.toString());

            now += SeriesLifecycleService.UNCONFIRMED_LOG_WINDOW_MS - 1;
            write(unknown, G1);
            assertEquals(1, warnings.size(), "ainda na janela: " + warnings);
            now += 1;
            write(newer, G2);
            assertEquals(2, warnings.size(), warnings.toString());
            assertTrue(warnings.get(1).contains("série=" + newer), warnings.toString());
            assertTrue(warnings.get(1).contains("dono=" + SELF + " fonteDono=réplica suprimidos=4"), warnings.toString());

            now += SeriesLifecycleService.UNCONFIRMED_LOG_WINDOW_MS;
            write(unknown, G1);
            assertTrue(warnings.get(2).contains("série=" + unknown + " geraçãoPedido=" + G1
                    + " geraçãoLocal=nenhuma fase=nenhuma resposta=MIGRATING"), warnings.toString());
            assertTrue(warnings.get(2).contains("suprimidos=0"), warnings.toString());

            // Relógio que recua não silencia o aviso.
            now -= 10 * SeriesLifecycleService.UNCONFIRMED_LOG_WINDOW_MS;
            write(newer, G2);
            assertEquals(4, warnings.size(), warnings.toString());
            assertEquals(8L, unconfirmed());

            now += SeriesLifecycleService.UNCONFIRMED_LOG_WINDOW_MS;
            lookup.failure = new IllegalStateException("líder lento");
            String unreachable = "s-sinal-lider-fora";
            purged(unreachable, G1);
            write(unreachable, G2);
            assertTrue(warnings.get(4).contains("dono=desconhecido fonteDono=réplica"), warnings.toString());
        } finally {
            logger.removeHandler(capture);
        }
    }

    private long unconfirmed() {
        return node.lifecycle.metrics().get("seriesDelete.unconfirmed");
    }

    // ------------------------------------------------------------------ helpers

    /** Resposta comum dos comandos do handle. */
    private record Answer(SeriesStatus status, String owner, String message) {
        static Answer of(Object response) {
            if (response instanceof ReadResponse r) return new Answer(r.status(), r.ownerNodeId(), r.message());
            if (response instanceof ReadPresetResponse r) return new Answer(r.status(), r.ownerNodeId(), r.message());
            SeriesStatusResponse r = (SeriesStatusResponse) response;
            return new Answer(r.status(), r.ownerNodeId(), r.message());
        }
    }

    private Answer call(String command, String key, String generation) {
        Object request = switch (command) {
            case Commands.READ -> new ReadRequest(key, "in_bps", HOUR, 300, ConsolidationFunction.AVERAGE, 100, null,
                    generation);
            case Commands.READ_PRESET -> new ReadPresetRequest(key, "daily", null, generation);
            default -> new SeriesCommandRequest(key, generation);
        };
        return Answer.of(node.handler.handle(command, request, SOURCE));
    }

    /** Consultas ao líder feitas pelo handler: leituras fortes e confirmações em lote. */
    private int queries() {
        return lookup.strong.get() + lookup.batches.size();
    }

    /** Vezes em que {@code key} foi perguntada ao líder numa confirmação em lote. */
    private long asked(String key) {
        return lookup.batches.stream().filter(batch -> batch.contains(key)).count();
    }

    /** Cópia de {@code G1} removida daqui, com a réplica local ainda a mostrando neste nó. */
    private void staleReplica(String key) {
        purged(key, G1);
        lookup.local.put(key, placement(SELF, G1));
    }

    /** Espera a primeira resposta do líder sobre {@code key} sair da consulta. */
    private void awaitAnswered(String key) {
        await("resposta do líder sobre " + key, () -> lookup.answered.contains(key));
        // A resposta é guardada logo depois da consulta: a pergunta de outra série só sai com ela já no lugar.
        String next = key + "-seguinte";
        staleReplica(next);
        await("consulta seguinte", () -> {
            write(next, G1);
            return asked(next) > 0;
        });
    }

    private void awaitWriteStatus(String key, String generation, SeriesStatus expected) {
        await(expected + " em " + key,
                () -> write(key, generation).statusBySeries().get(key) == expected);
    }

    /** Roda {@code request} noutra thread e falha se ele esperar o líder, que não vai responder. */
    private static <T> T withoutWaiting(Supplier<T> request) throws Exception {
        return CompletableFuture.supplyAsync(request).get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) fail("não aconteceu a tempo: " + what);
            try {
                Thread.sleep(5L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrompido esperando: " + what);
            }
        }
    }

    private void restart() throws IOException {
        node.committer.flushNow();
        node.close();
        node = null;
        node = new Node();
    }

    private void placeEverywhere(String key, SeriesPlacement placement) {
        leader.put(key, placement);
        lookup.local.put(key, placement);
    }

    /** Série de {@code generation} aberta e em serviço neste nó. */
    private void openAt(String key, String generation) {
        placeEverywhere(key, placement(SELF, generation));
        assertEquals(SeriesStatus.OK, open(key, generation).status(), key);
    }

    /** Lápide de uma exclusão confirmada, como {@code apply}/{@code finish} a gravam. */
    private void tombstone(String key, String generation, Phase phase) {
        node.journal.put(key, new SeriesLifecycleJournal.Entry(generation, HOUR, phase, placement(SELF, generation)
                .withDeletion(new SeriesDeletion("op-" + key, now, List.of(SELF), true), now)));
    }

    /** Entrada deixada pelo {@code PURGE} do reconcile: {@code DELETED} sem placement. */
    private void purged(String key, String generation) {
        node.journal.put(key, new SeriesLifecycleJournal.Entry(generation, HOUR, Phase.DELETED, null));
    }

    private SeriesPlacement placement(String owner, String generation) {
        return new SeriesPlacement(owner, null, PlacementState.ACTIVE, null, now, now, null, false, null, generation,
                null);
    }

    private SeriesStatusResponse open(String key, String generation) {
        SeriesPlacement hint = generation == null ? null : placement(SELF, generation);
        return (SeriesStatusResponse) node.handler.handle(Commands.OPEN,
                new OpenRequest(key, yaml, Map.of(), null, null, hint, null), SOURCE);
    }

    /** Amostra de {@code key}, sempre um passo depois da anterior. */
    private SeriesWrite sample(String key, String generation) {
        nextSampleMs += STEP_MS;
        return new SeriesWrite(key, DS, nextSampleMs, 1d, generation);
    }

    private WriteBatchResponse write(String key, String generation) {
        return writeBatch(sample(key, generation));
    }

    private WriteBatchResponse writeBatch(SeriesWrite... writes) {
        return (WriteBatchResponse) node.handler.handle(Commands.WRITE_BATCH,
                new WriteBatchRequest(new ArrayList<>(List.of(writes))), SOURCE);
    }

    private CatalogView catalog() {
        return (CatalogView) Proxy.newProxyInstance(CatalogView.class.getClassLoader(), new Class<?>[]{CatalogView.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "placementStrong" -> {
                        lifecycleReads.incrementAndGet();
                        if (lookup.failure != null) throw lookup.failure;
                        yield Optional.ofNullable(leader.get(args[0]));
                    }
                    case "placementLocal" -> Optional.ofNullable(lookup.local.get(args[0]));
                    case "placementLock" -> leader;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    /** Um "processo" do storage node sobre os diretórios de {@link #base}. */
    private final class Node {
        final BlobVolumeRegistry volumes;
        final BlobVolume volume;
        final SeriesHandleRegistry registry;
        final SeriesLifecycleJournal journal;
        final SeriesLifecycleService lifecycle;
        final DefinitionStore store;
        final BindingCommitter committer;
        final StorageRequestHandler handler;

        Node() throws IOException {
            volumes = NgrrdBlob.registry().basePath(base.resolve("volume")).volume("ngrrd").build();
            volume = volumes.require("ngrrd");
            registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 2, 10_000, clock);
            journal = new SeriesLifecycleJournal(base.resolve("lifecycle"), 1L);
            lifecycle = new SeriesLifecycleService(journal, volume, catalog(), registry, SELF, "series", clock, HOUR);
            registry.lifecycle(lifecycle);
            store = new DefinitionStore(base.resolve("definitions"), DefinitionStore.Settings.defaults(), clock,
                    registry::cachedYamlByHash);
            committer = new BindingCommitter(journal, Duration.ofHours(1));
            registry.definitions(store, committer, Durability.FSYNC);
            handler = new StorageRequestHandler(new FakeTransport(NodeId.of(SELF)), lookup, registry, volume,
                    "series", NodeId.of(SELF), Durability.FSYNC, OnGeometryChange.FAIL, clock);
        }

        void close() {
            committer.close();
            try {
                registry.close();
            } catch (IllegalStateException ignored) {
                // Sem relevância para o resultado das operações.
            }
            store.close();
            volumes.close();
        }
    }

    /** Réplica local em {@link #local}; o líder é {@link #leader} do teste. Registra cada consulta. */
    private final class LookupFake implements StorageRequestHandler.PlacementLookup {
        final Map<String, SeriesPlacement> local = new ConcurrentHashMap<>();
        final List<List<String>> batches = new CopyOnWriteArrayList<>();
        final AtomicInteger strong = new AtomicInteger();
        volatile boolean leaderKnown = true;
        volatile RuntimeException failure;
        /** Enquanto fechada, o líder não responde às confirmações em lote. */
        volatile CountDownLatch hold;
        /** Séries que já tiveram uma confirmação respondida. */
        final Set<String> answered = ConcurrentHashMap.newKeySet();
        volatile Thread requestThread;
        final List<List<String>> onRequestThread = new CopyOnWriteArrayList<>();

        @Override public Optional<SeriesPlacement> placementLocal(String seriesKey) {
            return Optional.ofNullable(local.get(seriesKey));
        }

        @Override public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            strong.incrementAndGet();
            if (!leaderKnown) throw new IllegalStateException("nenhum líder conhecido");
            if (failure != null) throw failure;
            return Optional.ofNullable(leader.get(seriesKey));
        }

        @Override public Map<String, SeriesPlacement> placementsAtLeader(Collection<String> seriesKeys,
                Duration maxWait) {
            batches.add(List.copyOf(seriesKeys));
            if (Thread.currentThread() == requestThread) onRequestThread.add(List.copyOf(seriesKeys));
            CountDownLatch pending = hold;
            if (pending != null) {
                try {
                    pending.await();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
            RuntimeException failed = failure;
            if (failed != null) throw failed;
            Map<String, SeriesPlacement> found = new LinkedHashMap<>();
            seriesKeys.forEach(key -> {
                SeriesPlacement placement = leader.get(key);
                if (placement != null) found.put(key, placement);
            });
            answered.addAll(seriesKeys);
            return found;
        }

        @Override public boolean leaderKnown() {
            return leaderKnown;
        }
    }

    private static final class FakeTransport implements Transport {
        private final NodeInfo local;

        FakeTransport(NodeId id) {
            this.local = new NodeInfo(id, "127.0.0.1", 0);
        }

        @Override public void start() { }
        @Override public NodeInfo local() { return local; }
        @Override public Collection<NodeInfo> peers() { return List.of(); }
        @Override public void addListener(TransportListener listener) { }
        @Override public void removeListener(TransportListener listener) { }
        @Override public void broadcast(ClusterMessage message) { }
        @Override public void send(ClusterMessage message) { }
        @Override public CompletableFuture<ClusterMessage> sendAndAwait(ClusterMessage message) {
            return new CompletableFuture<>();
        }
        @Override public boolean isConnected(NodeId nodeId) { return false; }
        @Override public boolean isReachable(NodeId nodeId) { return false; }
        @Override public void addPeer(NodeInfo peer) { }
        @Override public void close() { }
    }
}
