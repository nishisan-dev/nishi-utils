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

package dev.nishisan.utils.oss.cluster;

import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.SeriesResult;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.api.ClientMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.api.DeletePrecondition;
import dev.nishisan.utils.oss.cluster.api.DeleteStatus;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.NodeBufferMetrics;
import dev.nishisan.utils.oss.cluster.api.ReleaseOptions;
import dev.nishisan.utils.oss.cluster.api.ReleaseStatus;
import dev.nishisan.utils.oss.cluster.catalog.SeriesDeletion;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.client.WriteDispatcher;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.node.StorageRequestHandler;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code SERIES_DELETED} só com prova positiva, fim a fim: a série recriada noutro nó não perde escritas por passar por
 * um nó que só tem a lápide da geração anterior, e uma série realmente apagada sem prova no nó retém as amostras no
 * cliente (com {@code BLOCK} e o buffer cheio, prende as outras séries do mesmo nó) até a aplicação reabri-la.
 */
@Timeout(value = 240, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class UnconfirmedDeletionClusterTest {

    private static final long START = 1_747_339_200_000L;
    private static final int INCIDENT_SAMPLES = 20;
    private static final int BUFFER_CAPACITY = 4;
    private static final int BATCH_MAX_SAMPLES = 2;
    /** Capacidade e intervalo entre escritas de cada série no teste que mede o tempo até travar. */
    private static final int MEASURED_CAPACITY = 40;
    private static final Duration WRITE_INTERVAL = Duration.ofMillis(50);
    /** Prazo das operações do cliente nos testes de buffer cheio: também o tempo que o {@code flush} leva para falhar. */
    private static final Duration SHORT_RETRY = Duration.ofSeconds(5);
    /** Sem nenhuma admissão por este tempo, com o backoff de retentativa limitado a 200 ms: o buffer travou. */
    private static final Duration STALL_WINDOW = Duration.ofSeconds(2);
    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(30);
    /** Prazo de reabertura no teste do pool: bem acima do tempo de uma reabertura saudável. */
    private static final Duration REOPEN_RETRY = Duration.ofSeconds(12);
    private static final String YAML = """
            apiVersion: ngrrd/v1
            kind: MetricSeriesDefinition
            metadata: {name: unconfirmed-deletion}
            spec:
              time: {baseStepSec: 1}
              identity:
                seriesKeyTemplate: "sensor:{id}"
                tags: [{name: id}]
              dataSources:
                - {name: value, type: GAUGE, heartbeatSec: 10}
              archives:
                rras:
                  - {name: raw, stepSec: 1, rows: 32768, cf: [AVERAGE], xff: 0.5}
              storage:
                backend: blob
                objectNaming: {scheme: deterministic, seriesPrefix: series, schemaPrefix: schema}
            """;

    @TempDir Path base;
    /** Réplica do catálogo vista pelo handler de storage: {@code nodeId → (seriesKey → visão)}. */
    private final Map<String, Map<String, FrozenView>> viewsByNode = new ConcurrentHashMap<>();

    /** Réplica congelada de uma série; {@code onRead} roda a cada consulta. */
    private record FrozenView(Optional<SeriesPlacement> placement, Runnable onRead) {
    }

    @Test
    void escritaDaSerieRecriadaQuePassaPeloNoDaLapideAnteriorEEntregueInteiraENaOrdem() throws Exception {
        try (NgrrdClusterTestHarness harness = NgrrdClusterTestHarness.start(base, 3,
                builder -> builder.rebalanceEnabled(false),
                index -> new MigrationCoordinator.MigrationHooks() { }, this::frozenLookup)) {
            harness.awaitNodeStatuses(3);
            NgrrdClusterClient producer = harness.connectClient(builder -> builder
                    .batchMaxDelay(Duration.ofMillis(20)).retryTimeout(Duration.ofSeconds(30)));
            NgrrdClusterClient operator = harness.connectClient(builder -> builder
                    .retryTimeout(Duration.ofSeconds(30)));
            Map<String, String> tags = Map.of("id", "recriada");
            NgrrdHandle first = producer.open(YAML, tags);
            String key = first.seriesKey();
            first.write("value", new Sample(START, 1d));
            first.checkpoint();
            SeriesPlacement deleted = harness.leaderNode().catalog().placementStrong(key).orElseThrow();
            delete(harness, operator, key, deleted);

            NgrrdHandle recreated = producer.open(YAML, tags);
            NgrrdStorageNode leader = harness.leaderNode();
            SeriesPlacement live = leader.catalog().placementStrong(key).orElseThrow();
            assertNotEquals(deleted.generationId(), live.generationId());
            NgrrdStorageNode owner = node(harness, live.ownerNodeId());
            NgrrdStorageNode tombstoneNode = harness.nodes().stream()
                    .filter(node -> node != owner && node != leader).findFirst().orElseThrow();
            // Um nó sem dados da série é pulado na exclusão e fica sem lápide: grava a que ele teria como participante.
            long now = System.currentTimeMillis();
            tombstoneNode.registry().lifecycle().journal().put(key, new SeriesLifecycleJournal.Entry(
                    deleted.generationId(), now, SeriesLifecycleJournal.Phase.FINISHED, deleted.withDeletion(
                            new SeriesDeletion("op-recriada", now, List.of(tombstoneNode.nodeId()), true), now)));

            // A réplica do dono aponta o nó da lápide até o cliente seguir a dica; a do nó da lápide está vazia.
            AtomicBoolean consulted = new AtomicBoolean();
            view(owner.nodeId()).put(key, new FrozenView(Optional.of(
                    SeriesPlacement.reassigned(live, tombstoneNode.nodeId(), now)), () -> { }));
            view(tombstoneNode.nodeId()).put(key, new FrozenView(Optional.empty(), () -> {
                consulted.set(true);
                view(owner.nodeId()).remove(key);
            }));
            ClientMetricsSnapshot before = producer.metrics();
            for (int i = 1; i <= INCIDENT_SAMPLES; i++) {
                recreated.write("value", new Sample(START + i * 1_000L, i));
            }
            recreated.checkpoint();

            ClientMetricsSnapshot after = producer.metrics();
            assertTrue(consulted.get(), "a escrita deveria ter passado pelo nó da lápide");
            assertEquals(0L, after.samplesFailed() - before.samplesFailed(), after.toString());
            assertEquals(INCIDENT_SAMPLES, after.samplesSent() - before.samplesSent(), after.toString());
            assertSamplesStored(recreated);
        }
    }

    /** O que se tenta antes de reabrir: nada, soltar a série ({@code release}) ou fechar o handle. */
    enum FirstAttempt { NONE, RELEASE, CLOSE_HANDLE }

    @ParameterizedTest
    @EnumSource(FirstAttempt.class)
    void comBlockASerieApagadaSemProvaPrendeAsOutrasDoNoAteAAplicacaoReabrir(FirstAttempt attempt) throws Exception {
        ExecutorService writers = Executors.newFixedThreadPool(2);
        try (NgrrdClusterTestHarness harness = NgrrdClusterTestHarness.start(base, 1,
                builder -> builder.rebalanceEnabled(false));
             DispatcherLog retries = new DispatcherLog()) {
            harness.awaitNodeStatuses(1);
            NgrrdClusterClient producer = harness.connectClient(builder -> builder
                    .bufferFullPolicy(NgrrdClusterConfig.BufferFullPolicy.BLOCK)
                    .maxBufferedSamplesPerNode(BUFFER_CAPACITY)
                    .batchMaxSamples(BATCH_MAX_SAMPLES)
                    .batchMaxDelay(Duration.ofMillis(20))
                    .retryBackoffMin(Duration.ofMillis(50))
                    .retryBackoffMax(Duration.ofMillis(200))
                    .retryTimeout(SHORT_RETRY)
                    .closeTimeout(SHORT_RETRY));
            NgrrdClusterClient operator = harness.connectClient(builder -> builder
                    .retryTimeout(Duration.ofSeconds(30)));
            Map<String, String> goneTags = Map.of("id", "apagada");
            NgrrdHandle gone = producer.open(YAML, goneTags);
            NgrrdHandle healthy = producer.open(YAML, Map.of("id", "sadia"));
            String goneKey = gone.seriesKey();
            for (NgrrdHandle handle : List.of(gone, healthy)) {
                handle.write("value", new Sample(START, 1d));
                handle.checkpoint();
            }
            NgrrdStorageNode node = harness.leaderNode();
            SeriesPlacement deleted = node.catalog().placementStrong(goneKey).orElseThrow();
            delete(harness, operator, goneKey, deleted);
            // Sem a prova neste nó: a entrada fica como a deixada pelo PURGE do reconcile.
            dropProof(node, goneKey, deleted);
            ClientMetricsSnapshot before = producer.metrics();

            AtomicInteger accepted = new AtomicInteger();
            Future<?> goneWriter = writers.submit(() -> {
                try {
                    for (int i = 1; !Thread.currentThread().isInterrupted(); i++) {
                        gone.write("value", new Sample(START + i * 1_000L, i));
                        accepted.incrementAndGet();
                    }
                } catch (NgrrdClusterException e) {
                    // A escrita bloqueada termina quando a geração antiga é encerrada.
                }
            });
            awaitStalled(accepted);
            Future<?> healthyWrite = writers.submit(() -> healthy.write("value", new Sample(START + 1_000L, 2d)));

            // (a) a série sadia do mesmo nó também não consegue escrever.
            assertStillBlocked(healthyWrite);

            // (b) os sinais que já existem.
            assertTrue(node.catalog().placementStrong(goneKey).isEmpty(), "não há migração em curso");
            NgrrdClusterException flushFailure = assertThrows(NgrrdClusterException.class, gone::flush);
            assertEquals(ErrorCode.TIMEOUT, flushFailure.code());
            ClientMetricsSnapshot stuck = producer.metrics();
            assertTrue(retriesMigrating(stuck) > retriesMigrating(before), stuck.toString());
            assertTrue(stuck.bufferedSamples().getOrDefault(node.nodeId(), 0L) >= BUFFER_CAPACITY, stuck.toString());
            NodeBufferMetrics buffer = stuck.bufferByNode().get(node.nodeId());
            assertEquals(BUFFER_CAPACITY, buffer.bufferCapacitySamples());
            assertTrue(buffer.bufferSamples() >= BUFFER_CAPACITY, buffer.toString());
            assertTrue(buffer.bufferBlockedNanos() > 0, buffer.toString());
            assertTrue(retries.messages.stream().anyMatch(message -> message.contains(goneKey)
                    && message.contains("em retry (MIGRATING)")), retries.messages.toString());
            assertTrue(node.metricsSnapshot().errorsByStatus().getOrDefault(SeriesStatus.MIGRATING, 0L) > 0);
            assertTrue(operator.nodeMetrics(node.nodeId()).lifecycleMetrics()
                    .getOrDefault("seriesDelete.unconfirmed", 0L) > 0, "o contador chega ao cliente");
            assertEquals(before.samplesFailed(), stuck.samplesFailed(), "nenhuma amostra foi descartada");

            // (c) soltar a série ou fechar o handle não libera o buffer; reabrir pela aplicação libera.
            if (attempt == FirstAttempt.RELEASE) {
                assertEquals(ReleaseStatus.TIMED_OUT, producer.release(List.of(goneKey),
                                ReleaseOptions.defaults().withTimeout(Duration.ofSeconds(1)))
                        .get(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS).series().get(goneKey).status());
                assertStillBlocked(healthyWrite);
            } else if (attempt == FirstAttempt.CLOSE_HANDLE) {
                try {
                    gone.close();
                } catch (NgrrdClusterException e) {
                    // O fechamento pode falhar por não conseguir esvaziar a série; o que importa é o buffer.
                }
                assertStillBlocked(healthyWrite);
            }

            NgrrdHandle reopened = producer.open(YAML, goneTags);
            healthyWrite.get(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            goneWriter.cancel(true);
            healthy.checkpoint();
            reopened.write("value", new Sample(START + 100_000L, 1d));
            reopened.checkpoint();
            ClientMetricsSnapshot recovered = producer.metrics();
            assertTrue(recovered.samplesFailed() - stuck.samplesFailed() >= BUFFER_CAPACITY,
                    "as amostras da geração apagada contam como falha ao reabrir: " + recovered);
            assertNotEquals(deleted.generationId(),
                    node.catalog().placementStrong(goneKey).orElseThrow().generationId());
        } finally {
            writers.shutdownNow();
        }
    }

    /**
     * A marca de exclusão some do catálogo depois de o participante apagar (troca de líder): o líder volta a mostrar a
     * geração {@code ACTIVE}, sem dado. O nó responde pela lápide, o cliente conta as amostras como falha e lança
     * {@code SERIES_DELETED}, e a recuperação do participante refaz a exclusão no catálogo.
     */
    @Test
    void marcaDeExclusaoPerdidaNoCatalogoFalhaAsAmostrasComErroEASerieVoltaAAbrir() throws Exception {
        try (NgrrdClusterTestHarness harness = NgrrdClusterTestHarness.start(base, 1,
                builder -> builder.rebalanceEnabled(false))) {
            harness.awaitNodeStatuses(1);
            NgrrdClusterClient producer = harness.connectClient(builder -> builder
                    .batchMaxDelay(Duration.ofMillis(20)).retryTimeout(Duration.ofSeconds(30)));
            NgrrdClusterClient operator = harness.connectClient(builder -> builder
                    .retryTimeout(Duration.ofSeconds(30)));
            Map<String, String> tags = Map.of("id", "marca-perdida");
            NgrrdHandle handle = producer.open(YAML, tags);
            String key = handle.seriesKey();
            handle.write("value", new Sample(START, 1d));
            handle.checkpoint();
            NgrrdStorageNode node = harness.leaderNode();
            SeriesPlacement live = node.catalog().placementStrong(key).orElseThrow();
            delete(harness, operator, key, live);
            // O participante aplicou e ainda não recebeu o DELETE_FINISH; o catálogo volta ao placement sem a marca.
            SeriesLifecycleJournal journal = node.registry().lifecycle().journal();
            SeriesLifecycleJournal.Entry applied = journal.get(key);
            node.catalog().putPlacement(key, live);
            journal.put(key, new SeriesLifecycleJournal.Entry(applied.generationId(), applied.receivedThrough(),
                    SeriesLifecycleJournal.Phase.DELETED, applied.placement()));
            long failedBefore = producer.metrics().samplesFailed();

            handle.write("value", new Sample(START + 1_000L, 2d));
            assertEquals(ErrorCode.SERIES_DELETED,
                    assertThrows(NgrrdClusterException.class, handle::checkpoint).code());
            assertEquals(1L, producer.metrics().samplesFailed() - failedBefore, "a perda aparece na métrica");

            long deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
            while (node.catalog().placementStrong(key).isPresent() && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
            assertTrue(node.catalog().placementStrong(key).isEmpty(), "a recuperação refaz a exclusão no catálogo");
            NgrrdHandle recreated = producer.open(YAML, tags);
            recreated.write("value", new Sample(START + 2_000L, 3d));
            recreated.checkpoint();
            assertNotEquals(live.generationId(), node.catalog().placementStrong(key).orElseThrow().generationId());
        }
    }

    /**
     * Mede quanto a série sadia leva para travar depois da primeira resposta retentável da série apagada, com as duas
     * escrevendo na mesma taxa, e confere amostra a amostra que reabrir não perde nada da sadia.
     */
    @Test
    void comBlockMedeOTempoAteTravarEReabrirNaoPerdeAmostraDaSerieSadia() throws Exception {
        ExecutorService writers = Executors.newFixedThreadPool(2);
        try (NgrrdClusterTestHarness harness = NgrrdClusterTestHarness.start(base, 1,
                builder -> builder.rebalanceEnabled(false))) {
            harness.awaitNodeStatuses(1);
            NgrrdClusterClient producer = harness.connectClient(builder -> builder
                    .bufferFullPolicy(NgrrdClusterConfig.BufferFullPolicy.BLOCK)
                    .maxBufferedSamplesPerNode(MEASURED_CAPACITY)
                    .batchMaxSamples(MEASURED_CAPACITY / 4)
                    .batchMaxDelay(Duration.ofMillis(20))
                    .retryBackoffMin(Duration.ofMillis(50))
                    .retryBackoffMax(Duration.ofMillis(200))
                    .retryTimeout(Duration.ofSeconds(30)));
            NgrrdClusterClient operator = harness.connectClient(builder -> builder
                    .retryTimeout(Duration.ofSeconds(30)));
            Map<String, String> goneTags = Map.of("id", "apagada-medida");
            NgrrdHandle gone = producer.open(YAML, goneTags);
            NgrrdHandle healthy = producer.open(YAML, Map.of("id", "sadia-medida"));
            String goneKey = gone.seriesKey();
            for (NgrrdHandle handle : List.of(gone, healthy)) {
                handle.write("value", new Sample(START, 1d));
                handle.checkpoint();
            }
            NgrrdStorageNode node = harness.leaderNode();
            SeriesPlacement deleted = node.catalog().placementStrong(goneKey).orElseThrow();
            delete(harness, operator, goneKey, deleted);
            dropProof(node, goneKey, deleted);
            ClientMetricsSnapshot before = producer.metrics();

            PacedWriter goneWriter = new PacedWriter(gone);
            PacedWriter healthyWriter = new PacedWriter(healthy);
            Future<?> goneTask = writers.submit(goneWriter);
            Future<?> healthyTask = writers.submit(healthyWriter);
            long deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
            while (retriesMigrating(producer.metrics()) == retriesMigrating(before)) {
                assertTrue(System.nanoTime() < deadline, "nenhuma resposta retentável");
                Thread.sleep(5);
            }
            long firstRetained = System.nanoTime();
            while (System.nanoTime() - healthyWriter.lastAcceptedNanos < STALL_WINDOW.toNanos()) {
                assertTrue(System.nanoTime() < deadline, "a série sadia não travou");
                Thread.sleep(20);
            }
            // A última escrita aceita: a seguinte já ficou bloqueada (precisão de um intervalo de escrita).
            long stalledMs = TimeUnit.NANOSECONDS.toMillis(healthyWriter.lastAcceptedNanos - firstRetained);
            int healthyBeforeReopen = healthyWriter.accepted.get();

            long reopenStarted = System.nanoTime();
            NgrrdHandle reopened = producer.open(YAML, goneTags);
            while (healthyWriter.accepted.get() == healthyBeforeReopen) {
                assertTrue(System.nanoTime() - reopenStarted < AWAIT_TIMEOUT.toNanos(), "reabrir não destravou");
                Thread.sleep(5);
            }
            long releasedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - reopenStarted);
            while (healthyWriter.accepted.get() < healthyBeforeReopen + MEASURED_CAPACITY / 2) {
                assertTrue(System.nanoTime() - reopenStarted < AWAIT_TIMEOUT.toNanos(), "a série sadia parou de novo");
                Thread.sleep(5);
            }
            healthyWriter.stopped = true;
            goneWriter.stopped = true;
            healthyTask.get(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            goneTask.get(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            assertNull(healthyWriter.failure, "a série sadia nunca vê erro");
            healthy.checkpoint();
            for (int i = 1; i <= INCIDENT_SAMPLES; i++) {
                reopened.write("value", new Sample(START + i * 1_000L, 1_000d + i));
            }
            reopened.checkpoint();

            int healthyAccepted = healthyWriter.accepted.get();
            int goneAccepted = goneWriter.accepted.get();
            long failed = producer.metrics().samplesFailed() - before.samplesFailed();
            System.out.printf("MEDIDA_BLOCK capacidade=%d amostras taxa=%d amostras/s por série travouEm=%d ms"
                            + " destravouEm=%d ms sadiaAceitas=%d apagadaAceitas=%d falhas=%d%n", MEASURED_CAPACITY,
                    1_000 / WRITE_INTERVAL.toMillis(), stalledMs, releasedMs, healthyAccepted, goneAccepted, failed);

            // A geração apagada perde exatamente o que tinha retido; a sadia e a geração nova não perdem nada.
            assertEquals(goneAccepted, failed, "só as amostras retidas da geração apagada contam como falha");
            assertEquals(IntStream.rangeClosed(1, healthyAccepted).mapToObj(n -> (double) n).toList(),
                    storedSamples(healthy, healthyAccepted));
            assertEquals(IntStream.rangeClosed(1, INCIDENT_SAMPLES).mapToObj(n -> 1_000d + n).toList(),
                    storedSamples(reopened, INCIDENT_SAMPLES), "nada da geração apagada passa para a nova");
        } finally {
            writers.shutdownNow();
        }
    }

    /**
     * Com {@code SPILL}, a série apagada sem prova não prende as outras: tudo vai para o disco, e reabri-la entrega as
     * amostras da sadia na ordem, sem violar o invariante de ordem do spill.
     */
    @Test
    void comSpillASerieApagadaSemProvaNaoPrendeAsOutrasEReabrirMantemAOrdem() throws Exception {
        try (NgrrdClusterTestHarness harness = NgrrdClusterTestHarness.start(base, 1,
                builder -> builder.rebalanceEnabled(false));
             DispatcherLog log = new DispatcherLog()) {
            harness.awaitNodeStatuses(1);
            NgrrdClusterClient producer = harness.connectClient(builder -> builder
                    .bufferFullPolicy(NgrrdClusterConfig.BufferFullPolicy.SPILL)
                    .maxBufferedSamplesPerNode(BUFFER_CAPACITY)
                    .batchMaxSamples(BATCH_MAX_SAMPLES)
                    .batchMaxDelay(Duration.ofMillis(20))
                    .retryBackoffMin(Duration.ofMillis(50))
                    .retryBackoffMax(Duration.ofMillis(200))
                    .retryTimeout(Duration.ofSeconds(30)));
            NgrrdClusterClient operator = harness.connectClient(builder -> builder
                    .retryTimeout(Duration.ofSeconds(30)));
            Map<String, String> goneTags = Map.of("id", "apagada-spill");
            NgrrdHandle gone = producer.open(YAML, goneTags);
            NgrrdHandle healthy = producer.open(YAML, Map.of("id", "sadia-spill"));
            for (NgrrdHandle handle : List.of(gone, healthy)) {
                handle.write("value", new Sample(START, 1d));
                handle.checkpoint();
            }
            NgrrdStorageNode node = harness.leaderNode();
            SeriesPlacement deleted = node.catalog().placementStrong(gone.seriesKey()).orElseThrow();
            delete(harness, operator, gone.seriesKey(), deleted);
            dropProof(node, gone.seriesKey(), deleted);
            long failedBefore = producer.metrics().samplesFailed();

            for (int i = 1; i <= INCIDENT_SAMPLES; i++) {
                gone.write("value", new Sample(START + i * 1_000L, i));
                healthy.write("value", new Sample(START + i * 1_000L, i));
            }
            assertTrue(producer.metrics().bufferByNode().get(node.nodeId()).spillActive(), "o buffer deveria transbordar");
            assertEquals(failedBefore, producer.metrics().samplesFailed(), "nenhuma amostra foi descartada");

            NgrrdHandle reopened = producer.open(YAML, goneTags);
            healthy.checkpoint();
            assertSamplesStored(healthy);
            for (int i = 1; i <= INCIDENT_SAMPLES; i++) {
                reopened.write("value", new Sample(START + i * 1_000L, 1_000d + i));
            }
            reopened.checkpoint();
            assertEquals(IntStream.rangeClosed(1, INCIDENT_SAMPLES).mapToObj(n -> 1_000d + n).toList(),
                    storedSamples(reopened, INCIDENT_SAMPLES), "nada da geração apagada passa para a nova");
            assertEquals(INCIDENT_SAMPLES, producer.metrics().samplesFailed() - failedBefore,
                    "só as amostras da geração apagada contam como falha");
            assertTrue(log.messages.stream().noneMatch(message -> message.startsWith("NGRRD_CLIENT_SPILL_ORDER_VIOLATION")),
                    log.messages.toString());
        }
    }

    /**
     * A cópia saiu do nó por um {@code PURGE} e o catálogo voltou a mostrar a mesma geração {@code ACTIVE} nele: as
     * amostras ficam retidas, e a saída é o operador apagar a série e a aplicação reabri-la.
     */
    @Test
    void copiaRemovidaPeloPurgeComPlacementDeVoltaSaiComExclusaoEReabertura() throws Exception {
        try (NgrrdClusterTestHarness harness = NgrrdClusterTestHarness.start(base, 1,
                builder -> builder.rebalanceEnabled(false))) {
            harness.awaitNodeStatuses(1);
            NgrrdClusterClient producer = harness.connectClient(builder -> builder
                    .batchMaxDelay(Duration.ofMillis(20))
                    .retryBackoffMin(Duration.ofMillis(50))
                    .retryBackoffMax(Duration.ofMillis(200))
                    .retryTimeout(SHORT_RETRY)
                    .closeTimeout(SHORT_RETRY));
            NgrrdClusterClient operator = harness.connectClient(builder -> builder
                    .retryTimeout(Duration.ofSeconds(30)));
            Map<String, String> tags = Map.of("id", "purge");
            NgrrdHandle handle = producer.open(YAML, tags);
            String key = handle.seriesKey();
            handle.write("value", new Sample(START, 1d));
            handle.checkpoint();
            NgrrdStorageNode node = harness.leaderNode();
            SeriesPlacement live = node.catalog().placementStrong(key).orElseThrow();
            delete(harness, operator, key, live);
            dropProof(node, key, live);
            node.catalog().putPlacement(key, live);
            long failedBefore = producer.metrics().samplesFailed();

            handle.write("value", new Sample(START + 1_000L, 2d));
            assertThrows(NgrrdClusterException.class, handle::flush);
            assertRetained(producer, node, failedBefore);
            assertFalse(node.volume().storage().exists("series/" + key + ".ngrr"), "nenhuma série vazia é criada");

            // Só a exclusão não basta: o nó segue sem a lápide confirmada, e as amostras continuam retidas.
            // Outro cliente, como a CLI: o primeiro lembra a geração que apagou e não a pede de novo.
            NgrrdClusterClient secondOperator = harness.connectClient(builder -> builder
                    .retryTimeout(Duration.ofSeconds(30)));
            delete(harness, secondOperator, key, live);
            assertNull(node.registry().lifecycle().journal().get(key).placement());
            assertRetained(producer, node, failedBefore);

            NgrrdHandle recreated = producer.open(YAML, tags);
            assertEquals(1L, producer.metrics().samplesFailed() - failedBefore, "a amostra retida é descartada e contada");
            recreated.write("value", new Sample(START + 2_000L, 3d));
            recreated.checkpoint();
            assertNotEquals(live.generationId(), node.catalog().placementStrong(key).orElseThrow().generationId());
        }
    }

    /**
     * Séries com a cópia removida e o placement de volta não ocupam o pool de reabertura do cliente: com 4 ou mais (o
     * tamanho padrão do pool), a reabertura de uma série sadia de outro nó esperaria o {@code retryTimeout} delas.
     */
    @ParameterizedTest
    @ValueSource(ints = {3, 4, 6})
    void copiasRemovidasNaoAtrasamAReaberturaDeUmaSerieSadiaDeOutroNo(int removedSeries) throws Exception {
        try (NgrrdClusterTestHarness harness = NgrrdClusterTestHarness.start(base, 2,
                builder -> builder.rebalanceEnabled(false))) {
            harness.awaitNodeStatuses(2);
            NgrrdClusterClient producer = harness.connectClient(builder -> builder
                    .batchMaxDelay(Duration.ofMillis(20))
                    .retryBackoffMin(Duration.ofMillis(50))
                    .retryBackoffMax(Duration.ofMillis(200))
                    .retryTimeout(REOPEN_RETRY)
                    .closeTimeout(SHORT_RETRY));
            NgrrdClusterClient operator = harness.connectClient(builder -> builder
                    .retryTimeout(Duration.ofSeconds(30)));
            NgrrdStorageNode purgedNode = harness.leaderNode();
            List<NgrrdHandle> removed = new ArrayList<>();
            NgrrdHandle healthy = null;
            for (int i = 0; i < 100 && (removed.size() < removedSeries || healthy == null); i++) {
                NgrrdHandle handle = producer.open(YAML, Map.of("id", "pool-" + i));
                String owner = purgedNode.catalog().placementStrong(handle.seriesKey()).orElseThrow().ownerNodeId();
                if (!owner.equals(purgedNode.nodeId())) {
                    healthy = handle;
                } else if (removed.size() < removedSeries) {
                    removed.add(handle);
                }
            }
            assertEquals(removedSeries, removed.size());
            for (NgrrdHandle handle : removed) {
                String key = handle.seriesKey();
                handle.write("value", new Sample(START, 1d));
                handle.checkpoint();
                SeriesPlacement live = purgedNode.catalog().placementStrong(key).orElseThrow();
                delete(harness, operator, key, live);
                // Em todos os nós: uma lápide confirmada que sobrasse em qualquer um faria o líder repetir a exclusão.
                for (NgrrdStorageNode node : harness.nodes()) {
                    if (node.registry().lifecycle().journal().get(key) != null) dropProof(node, key, live);
                }
                purgedNode.catalog().putPlacement(key, live);
            }
            // A sadia precisa reabrir: o nó dela só tem o registro de uma geração anterior, sem arquivo.
            String healthyKey = healthy.seriesKey();
            NgrrdStorageNode healthyNode = node(harness, purgedNode.catalog().placementStrong(healthyKey).orElseThrow()
                    .ownerNodeId());
            healthyNode.registry().closeForDeletion(healthyKey);
            healthyNode.volume().storage().delete("series/" + healthyKey + ".ngrr");
            healthyNode.registry().lifecycle().journal().put(healthyKey, new SeriesLifecycleJournal.Entry("anterior", 0L,
                    SeriesLifecycleJournal.Phase.FINISHED, null));
            ClientMetricsSnapshot before = producer.metrics();

            for (NgrrdHandle handle : removed) handle.write("value", new Sample(START + 1_000L, 2d));
            Thread.sleep(1_000L);
            long reopening = reopeningThreads();
            long startedAt = System.nanoTime();
            healthy.write("value", new Sample(START + 1_000L, 1d));
            while (producer.metrics().samplesSent() == before.samplesSent()
                    && System.nanoTime() - startedAt < AWAIT_TIMEOUT.toNanos()) {
                Thread.sleep(10);
            }
            long waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
            String measured = "removidas=" + removedSeries + " threads reabrindo=" + reopening + " espera da sadia="
                    + waitedMs + " ms";

            for (NgrrdHandle handle : removed) {
                assertTrue(purgedNode.catalog().placementStrong(handle.seriesKey()).isPresent(), "o placement ficou");
            }
            assertEquals(1L, producer.metrics().samplesSent() - before.samplesSent(), measured);
            assertTrue(waitedMs < REOPEN_RETRY.toMillis() / 2, measured);
            assertEquals(0L, reopening, measured);
            assertEquals(before.samplesFailed(), producer.metrics().samplesFailed(), "as removidas ficam retidas");
        }
    }

    /** Threads do pool de reabertura do cliente paradas dentro de uma reabertura. */
    private static long reopeningThreads() {
        return Thread.getAllStackTraces().entrySet().stream()
                .filter(entry -> entry.getKey().getName().startsWith("ngrrd-write-reopen-"))
                .filter(entry -> Arrays.stream(entry.getValue()).anyMatch(frame -> frame.getMethodName().equals("reopen")))
                .count();
    }

    // ------------------------------------------------------------------ helpers

    /** Escreve {@code 1, 2, 3...} a cada {@link #WRITE_INTERVAL} até parar ou a escrita lançar. */
    private static final class PacedWriter implements Runnable {
        private final NgrrdHandle handle;
        private final AtomicInteger accepted = new AtomicInteger();
        private volatile long lastAcceptedNanos = System.nanoTime();
        private volatile boolean stopped;
        private volatile NgrrdClusterException failure;

        PacedWriter(NgrrdHandle handle) {
            this.handle = handle;
        }

        @Override
        public void run() {
            try {
                for (int i = 1; !stopped; i++) {
                    handle.write("value", new Sample(START + i * 1_000L, i));
                    accepted.incrementAndGet();
                    lastAcceptedNanos = System.nanoTime();
                    Thread.sleep(WRITE_INTERVAL.toMillis());
                }
            } catch (NgrrdClusterException e) {
                failure = e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Deixa a entrada do nó como a do {@code PURGE} do reconcile: {@code DELETED}, sem a reserva que prova a exclusão. */
    private static void dropProof(NgrrdStorageNode node, String key, SeriesPlacement deleted) {
        SeriesLifecycleJournal journal = node.registry().lifecycle().journal();
        journal.put(key, new SeriesLifecycleJournal.Entry(deleted.generationId(), journal.get(key).receivedThrough(),
                SeriesLifecycleJournal.Phase.DELETED, null));
    }

    /** Depois de {@link #STALL_WINDOW}, a amostra continua no buffer do cliente e não conta como falha. */
    private static void assertRetained(NgrrdClusterClient producer, NgrrdStorageNode node, long failedBefore)
            throws InterruptedException {
        Thread.sleep(STALL_WINDOW.toMillis());
        long deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
        // Durante um envio a amostra está fora da fila: basta vê-la de volta.
        while (producer.metrics().bufferedSamples().getOrDefault(node.nodeId(), 0L) == 0L) {
            assertTrue(System.nanoTime() < deadline, "a amostra saiu do buffer: " + producer.metrics());
            Thread.sleep(5);
        }
        assertEquals(failedBefore, producer.metrics().samplesFailed(), "nenhuma amostra foi descartada");
    }

    private static long retriesMigrating(ClientMetricsSnapshot metrics) {
        return metrics.retriesByStatus().getOrDefault(SeriesStatus.MIGRATING, 0L);
    }

    /** Apaga a série por outro cliente, com o corte logo acima do recebido pelo dono. */
    private static void delete(NgrrdClusterTestHarness harness, NgrrdClusterClient operator, String key,
            SeriesPlacement placement) {
        long cutoff = node(harness, placement.ownerNodeId()).registry().lifecycle().journal().get(key)
                .receivedThrough() + 1;
        assertEquals(DeleteStatus.DELETED, operator.deleteSeries(key, new DeletePrecondition(cutoff)).status());
        assertTrue(harness.leaderNode().catalog().placementStrong(key).isEmpty());
    }

    private static NgrrdStorageNode node(NgrrdClusterTestHarness harness, String nodeId) {
        return harness.nodes().stream().filter(node -> node.nodeId().equals(nodeId)).findFirst().orElseThrow();
    }

    /** Espera o contador passar da capacidade e parar de subir por {@link #STALL_WINDOW}. */
    private static void awaitStalled(AtomicInteger accepted) throws InterruptedException {
        long deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
        int last = -1;
        long since = System.nanoTime();
        while (System.nanoTime() < deadline) {
            int current = accepted.get();
            if (current != last) {
                last = current;
                since = System.nanoTime();
            } else if (current >= BUFFER_CAPACITY && System.nanoTime() - since >= STALL_WINDOW.toNanos()) {
                return;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("o buffer não travou: amostras aceitas=" + accepted.get());
    }

    private static void assertStillBlocked(Future<?> write) {
        assertThrows(TimeoutException.class, () -> write.get(STALL_WINDOW.toMillis(), TimeUnit.MILLISECONDS),
                "a escrita da série sadia deveria continuar bloqueada");
        assertFalse(write.isDone());
    }

    /** As amostras {@code 1..INCIDENT_SAMPLES} estão na série, em ordem (a seguinte fecha o último passo). */
    private static void assertSamplesStored(NgrrdHandle handle) {
        assertEquals(IntStream.rangeClosed(1, INCIDENT_SAMPLES).mapToObj(n -> (double) n).toList(),
                storedSamples(handle, INCIDENT_SAMPLES));
    }

    /** Valores gravados nos {@code count} segundos depois de {@link #START} (escreve a amostra que fecha o último). */
    private static List<Double> storedSamples(NgrrdHandle handle, int count) {
        int last = count + 1;
        handle.write("value", new Sample(START + last * 1_000L, last));
        handle.checkpoint();
        SeriesResult result = handle.read("value", new ViewQuery(Duration.ofSeconds(last + 1), 1,
                ConsolidationFunction.AVERAGE, last + 1), START + (last + 1) * 1_000L);
        return result.points().stream()
                .filter(point -> point.tsEpochMs() >= START + 1_000L
                        && point.tsEpochMs() <= START + count * 1_000L)
                .map(point -> point.value())
                .toList();
    }

    private Map<String, FrozenView> view(String nodeId) {
        return viewsByNode.computeIfAbsent(nodeId, id -> new ConcurrentHashMap<>());
    }

    private UnaryOperator<StorageRequestHandler.PlacementLookup> frozenLookup(int index) {
        Map<String, FrozenView> views = view("storage-" + index);
        return real -> new FrozenReplicaLookup(real, views);
    }

    /** Réplica local congelada para as séries de {@link #views}; com uma congelada, o nó responde por ela sem confirmar. */
    private static final class FrozenReplicaLookup implements StorageRequestHandler.PlacementLookup {
        private final StorageRequestHandler.PlacementLookup real;
        private final Map<String, FrozenView> views;

        FrozenReplicaLookup(StorageRequestHandler.PlacementLookup real, Map<String, FrozenView> views) {
            this.real = real;
            this.views = views;
        }

        @Override
        public Optional<SeriesPlacement> placementLocal(String seriesKey) {
            FrozenView view = views.get(seriesKey);
            if (view == null) {
                return real.placementLocal(seriesKey);
            }
            view.onRead().run();
            return view.placement();
        }

        @Override
        public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            return real.placementStrong(seriesKey);
        }

        @Override
        public Map<String, SeriesPlacement> placementsAtLeader(Collection<String> seriesKeys, Duration maxWait) {
            return real.placementsAtLeader(seriesKeys, maxWait);
        }

        @Override
        public boolean localIsAuthoritative() {
            return !views.isEmpty() || real.localIsAuthoritative();
        }

        @Override
        public boolean leaderKnown() {
            return real.leaderKnown();
        }
    }

    /** WARN e SEVERE do despachante de escritas do cliente. */
    private static final class DispatcherLog extends Handler implements AutoCloseable {
        private static final Logger LOGGER = Logger.getLogger(WriteDispatcher.class.getName());
        private final List<String> messages = new CopyOnWriteArrayList<>();

        DispatcherLog() {
            LOGGER.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getLevel().intValue() >= Level.WARNING.intValue() && record.getMessage() != null) {
                messages.add(record.getMessage());
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            LOGGER.removeHandler(this);
        }
    }
}
