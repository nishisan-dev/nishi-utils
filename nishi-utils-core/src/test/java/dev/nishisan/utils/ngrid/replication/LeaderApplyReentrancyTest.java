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

import dev.nishisan.utils.ngrid.common.OperationStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — {@code apply} que escreve e espera o resultado.
 *
 * <p>O líder aplica as escritas de um tópico uma de cada vez. Esperar, dentro do {@code apply}, uma escrita do mesmo
 * tópico nunca termina, porque ela só é aplicada depois. A espera falha na hora, em vez de parar o tópico até o prazo da
 * operação. A escrita de dentro já foi aceita e é aplicada na vez dela; a de fora falha para quem chamou e fica no log.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class LeaderApplyReentrancyTest {

    private static final String TOPIC = "map:catalog";
    private static final String OTHER = "map:other";
    /** Prazo da operação longe do prazo dos testes: quem espera por ele não passa por falha imediata. */
    private static final Duration LONG = Duration.ofSeconds(30);
    private static final Duration SHORT = Duration.ofSeconds(2);

    @TempDir
    Path data;

    /** Formas de esperar por uma escrita: direta e por futuros derivados dela. */
    enum Wait {
        GET {
            @Override
            void on(CompletableFuture<ReplicationResult> write) throws Exception {
                write.get();
            }
        },
        TIMED_GET {
            @Override
            void on(CompletableFuture<ReplicationResult> write) throws Exception {
                write.get(20, TimeUnit.SECONDS);
            }
        },
        JOIN {
            @Override
            void on(CompletableFuture<ReplicationResult> write) {
                write.join();
            }
        },
        THEN_APPLY {
            @Override
            void on(CompletableFuture<ReplicationResult> write) throws Exception {
                write.thenApply(ReplicationResult::operationId).get();
            }
        },
        CHAINED {
            @Override
            void on(CompletableFuture<ReplicationResult> write) throws Exception {
                write.thenApply(ReplicationResult::operationId).handle((id, error) -> id)
                        .get(20, TimeUnit.SECONDS);
            }
        },
        THEN_COMPOSE {
            @Override
            void on(CompletableFuture<ReplicationResult> write) {
                write.thenCompose(CompletableFuture::completedFuture).join();
            }
        },
        THEN_COMBINE {
            @Override
            void on(CompletableFuture<ReplicationResult> write) {
                write.thenCombine(CompletableFuture.completedFuture(1), (result, one) -> one).join();
            }
        },
        OR_TIMEOUT {
            @Override
            void on(CompletableFuture<ReplicationResult> write) {
                write.orTimeout(20, TimeUnit.SECONDS).join();
            }
        },
        COPY {
            @Override
            void on(CompletableFuture<ReplicationResult> write) {
                write.copy().join();
            }
        };

        abstract void on(CompletableFuture<ReplicationResult> write) throws Exception;
    }

    @ParameterizedTest
    @EnumSource(Wait.class)
    void esperarEscritaDoMesmoTopicoFalhaNaHora(Wait wait) throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC);
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach()) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            AtomicReference<CompletableFuture<ReplicationResult>> inner = new AtomicReference<>();
            handler.during("outer", () -> {
                inner.set(node.write(TOPIC, "inner"));
                wait.on(inner.get());
                return null;
            });

            assertReentrantWait(node.write(TOPIC, "outer"));

            assertEquals(OperationStatus.COMMITTED, inner.get().get(5, TimeUnit.SECONDS).status());
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(List.of("inner", "after"), handler.applied, "a de dentro entra na vez dela, e o tópico anda");
            assertEquals(1, handler.attempts("outer"), "a de fora não é repetida");
            assertEquals(3L, node.frontier(TOPIC));
            assertEquals(0, node.manager.getPendingOperationsCount());
            assertFalse(node.hasTrackedApplies());
            assertTrue(log.contains(Level.SEVERE, "NGRID_LEADER_APPLY_FAILED topic=" + TOPIC + " seq=1"),
                    "o líder ficou sem uma escrita que os seguidores aplicam: o log diz qual");
        }
    }

    /** Uma escrita que espera outra que espera outra: cada nível falha na sua vez e a folha é aplicada. */
    @Test
    void esperasAninhadasFalhamCadaUmaNaSuaVez() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            handler.during("outer", () -> node.write(TOPIC, "middle").get());
            handler.during("middle", () -> node.write(TOPIC, "leaf").get());

            assertReentrantWait(node.write(TOPIC, "outer"));

            TopicHoldTestSupport.awaitCondition(() -> handler.applied.contains("leaf"), 5_000, "a folha deve entrar");
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(List.of("leaf", "after"), handler.applied);
        }
    }

    @Test
    void variasEscritasQueEsperamNaoParamOTopicoEOAvisoSaiUmaVez() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, OTHER);
                TopicHoldTestSupport.LogCapture laneLog = TopicHoldTestSupport.LogCapture.attach(TopicApplyLane.class);
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach()) {
            List<CompletableFuture<ReplicationResult>> outers = new ArrayList<>();
            LeaderApplyTestNode.Gate gate = node.handler(TOPIC).gate("o1");
            for (int i = 1; i <= 4; i++) {
                String leaf = "leaf" + i;
                node.handler(TOPIC).during("o" + i, () -> node.write(TOPIC, leaf).get());
                outers.add(node.write(TOPIC, "o" + i));
            }
            node.handler(OTHER).during("x1", () -> node.write(OTHER, "leaf").get());
            outers.add(node.write(OTHER, "x1"));
            gate.release();

            for (CompletableFuture<ReplicationResult> outer : outers) {
                assertReentrantWait(outer);
            }
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(List.of("leaf1", "leaf2", "leaf3", "leaf4", "after"), node.handler(TOPIC).applied);
            assertEquals(1, laneLog.count(Level.SEVERE, "NGRID_APPLY_REENTRANT_WAIT topic=" + TOPIC + " seq=1"));
            assertEquals(1, laneLog.count(Level.SEVERE, "NGRID_APPLY_REENTRANT_WAIT topic=" + OTHER + " seq=1"));
            assertEquals(2, laneLog.countAny("NGRID_APPLY_REENTRANT_WAIT"), "um aviso por tópico");
            assertEquals(4, log.count(Level.SEVERE, "NGRID_LEADER_APPLY_FAILED topic=" + TOPIC),
                    "cada escrita que o líder não aplicou aparece");
        }
    }

    /** O handler embrulha a recusa como se fosse erro de disco: ainda assim ela não para o tópico nem é repetida. */
    @Test
    void recusaEmbrulhadaEmErroDeDiscoNaoERepetida() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            handler.during("outer", () -> {
                try {
                    return node.write(TOPIC, "inner").get();
                } catch (IllegalStateException e) {
                    throw new UncheckedIOException(new IOException("write failed", e));
                }
            });

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> node.write(TOPIC, "outer").get(5, TimeUnit.SECONDS));

            assertInstanceOf(UncheckedIOException.class, failure.getCause());
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(1, handler.attempts("outer"));
            assertEquals(List.of("inner", "after"), handler.applied);
        }
    }

    /**
     * O handler escreve no próprio tópico e depois falha por disco. Na repetição, a escrita de dentro é recusada porque
     * o tópico está parado, e a recusa traz como causa o erro de disco da parada. Ela não é um erro de disco novo.
     */
    @Test
    void recusaPorTopicoParadoNaoContaComoNovoErroDeDisco() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            IOException diskError = new IOException("disco fora");
            handler.during("outer", () -> {
                node.write(TOPIC, "inner");
                if (handler.attempts("outer") == 1) {
                    throw diskError; // só na primeira vez: depois o disco está bom
                }
                return null;
            });

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> node.write(TOPIC, "outer").get(5, TimeUnit.SECONDS));

            LeaderSyncingException refusal = assertInstanceOf(LeaderSyncingException.class, failure.getCause());
            assertSame(diskError, refusal.getCause());
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(2, handler.attempts("outer"), "a recusa não é repetida");
            assertEquals(List.of("inner", "after"), handler.applied, "o tópico volta a andar");
        }
    }

    /** Escreve e só depois toca o disco, que continua fora: a repetição é recusada e a operação falha. */
    @Test
    void escreveNoProprioTopicoEDepoisFalhaPorDisco() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            handler.during("outer", () -> {
                node.write(TOPIC, "inner");
                throw new IOException("disco fora");
            });

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> node.write(TOPIC, "outer").get(5, TimeUnit.SECONDS));

            assertInstanceOf(LeaderSyncingException.class, failure.getCause());
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(2, handler.attempts("outer"));
            assertEquals(List.of("inner", "after"), handler.applied, "uma cópia só da escrita de dentro");
        }
    }

    /** Toca o disco antes de escrever: a operação é repetida e, quando o disco volta, a escrita de dentro é aceita. */
    @Test
    void falhaPorDiscoAntesDeEscreverNoProprioTopico() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            AtomicBoolean diskBroken = new AtomicBoolean(true);
            handler.during("outer", () -> {
                failIf(diskBroken);
                node.write(TOPIC, "inner-1");
                return node.write(TOPIC, "inner-2");
            });
            LeaderApplyTestNode.Gate gate = handler.gate("outer");
            CompletableFuture<ReplicationResult> outer = node.write(TOPIC, "outer");
            CompletableFuture<ReplicationResult> queued = node.write(TOPIC, "queued");
            gate.release();
            TopicHoldTestSupport.awaitCondition(() -> handler.attempts("outer") >= 4, 10_000, "a operação é repetida");
            assertFalse(outer.isDone(), "enquanto o disco falha, o tópico espera");
            assertThrows(LeaderSyncingException.class, () -> node.write(TOPIC, "outside"), "a de fora é recusada");

            diskBroken.set(false);

            outer.get(10, TimeUnit.SECONDS);
            queued.get(5, TimeUnit.SECONDS);
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(List.of("outer", "queued", "inner-1", "inner-2", "after"), handler.applied,
                    "na ordem do op-log: a que já esperava vem antes das de dentro");
            assertEquals(5, node.streamFrames(TOPIC).size());
        }
    }

    /** A tentativa que enfim escreve no próprio tópico também falha por disco: a seguinte não escreve de novo. */
    @Test
    void escritaAceitaNaRepeticaoNaoSeRepete() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            handler.failNext("outer", new IOException("disco fora"), new IOException("disco fora"));
            handler.during("outer", () -> {
                node.write(TOPIC, "inner");
                throw new IOException("disco fora de novo");
            });

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> node.write(TOPIC, "outer").get(5, TimeUnit.SECONDS));

            assertInstanceOf(LeaderSyncingException.class, failure.getCause());
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(4, handler.attempts("outer"));
            assertEquals(List.of("inner", "after"), handler.applied, "uma cópia só da escrita de dentro");
        }
    }

    /** Aceita durante a repetição, a escrita continua sem poder ser esperada dentro do {@code apply}. */
    @Test
    void esperarAEscritaAceitaNaRepeticaoLancaNaHora() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            handler.failNext("outer", new IOException("disco fora"));
            handler.during("outer", () -> node.write(TOPIC, "inner").get());

            assertReentrantWait(node.write(TOPIC, "outer"));
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(2, handler.attempts("outer"));
            assertEquals(List.of("inner", "after"), handler.applied);
        }
    }

    @Test
    void filaCheiaRecusaAEscritaNoProprioTopicoParado() throws Exception {
        int defaultMaxQueued = TopicApplyLane.maxQueued;
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            TopicApplyLane.maxQueued = 1;
            handler.failNext("outer", new IOException("disco fora"));
            handler.during("outer", () -> {
                node.write(TOPIC, "inner");
                return node.write(TOPIC, "one too many");
            });

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> node.write(TOPIC, "outer").get(5, TimeUnit.SECONDS));

            assertEquals("Leader has too many writes of topic " + TOPIC + " waiting to be applied, write rejected",
                    assertInstanceOf(LeaderSyncingException.class, failure.getCause()).getMessage());
            TopicHoldTestSupport.awaitCondition(() -> handler.applied.equals(List.of("inner")), 5_000,
                    "a que coube na fila é aplicada");
        } finally {
            TopicApplyLane.maxQueued = defaultMaxQueued;
        }
    }

    @Test
    void resultadoProntoVoltaNormal() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            AtomicReference<CompletableFuture<ReplicationResult>> earlier = new AtomicReference<>();
            handler.during("first", () -> {
                earlier.set(node.write(TOPIC, "inner"));
                return null;
            });
            handler.during("second", () -> {
                earlier.get().get();
                earlier.get().get(1, TimeUnit.SECONDS);
                earlier.get().join();
                return earlier.get().thenApply(ReplicationResult::operationId).join();
            });
            node.write(TOPIC, "first").get(5, TimeUnit.SECONDS);
            earlier.get().get(5, TimeUnit.SECONDS);

            node.write(TOPIC, "second").get(5, TimeUnit.SECONDS);
            assertEquals(List.of("first", "inner", "second"), handler.applied);
        }
    }

    /** O op-log recusou a escrita de dentro: o resultado já é conhecido e o handler o recebe como sempre. */
    @Test
    void resultadoProntoComErroVoltaComOProprioErro() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            handler.onEncodedValue = value -> {
                if (value.equals("inner")) {
                    throw new IllegalArgumentException("payload recusado pelo teste");
                }
            };
            AtomicReference<Throwable> seen = new AtomicReference<>();
            handler.during("outer", () -> {
                seen.set(assertThrows(ExecutionException.class, () -> node.write(TOPIC, "inner").get()));
                return null;
            });

            node.write(TOPIC, "outer").get(5, TimeUnit.SECONDS);
            assertTrue(seen.get().getCause().getMessage().contains("op-log append failed"),
                    () -> "o erro deve ser o da escrita: " + seen.get().getCause());
            assertEquals(List.of("outer"), handler.applied);
        }
    }

    /** Quem esperava um pouco e seguia adiante recebe a recusa antes do prazo, e não um {@code TimeoutException}. */
    @Test
    void esperaComPrazoCurtoRecebeARecusaENaoOTimeout() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            AtomicReference<Exception> seen = new AtomicReference<>();
            AtomicLong waitedMs = new AtomicLong();
            handler.during("outer", () -> {
                CompletableFuture<ReplicationResult> inner = node.write(TOPIC, "inner");
                long start = System.nanoTime();
                try {
                    inner.get(1, TimeUnit.SECONDS);
                } catch (Exception e) {
                    seen.set(e);
                }
                waitedMs.set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
                return null;
            });

            node.write(TOPIC, "outer").get(5, TimeUnit.SECONDS);

            assertInstanceOf(IllegalStateException.class, seen.get());
            assertTrue(waitedMs.get() < 500L, () -> "a recusa não espera o prazo: " + waitedMs.get() + " ms");
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(List.of("outer", "inner", "after"), handler.applied, "o handler tratou a recusa: nada falha");
        }
    }

    /** Quem só pergunta não bloqueia, então nada é recusado. */
    @Test
    void perguntarSemEsperarContinuaPermitido() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            handler.during("outer", () -> {
                CompletableFuture<ReplicationResult> inner = node.write(TOPIC, "inner");
                assertFalse(inner.isDone());
                assertEquals(null, inner.getNow(null));
                return assertThrows(TimeoutException.class, () -> inner.get(0, TimeUnit.SECONDS));
            });

            node.write(TOPIC, "outer").get(5, TimeUnit.SECONDS);
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(List.of("outer", "inner", "after"), handler.applied);
        }
    }

    /** A escrita foi feita por outra thread, mas quem espera é o {@code apply}: também nunca terminaria. */
    @Test
    void esperarEscritaFeitaPorOutraThreadTambemFalhaNaHora() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            AtomicReference<CompletableFuture<ReplicationResult>> later = new AtomicReference<>();
            handler.during("outer", () -> later.get().get());
            LeaderApplyTestNode.Gate gate = handler.gate("outer");
            CompletableFuture<ReplicationResult> outer = node.write(TOPIC, "outer");
            later.set(node.write(TOPIC, "later"));
            gate.release();

            assertReentrantWait(outer);
            later.get().get(5, TimeUnit.SECONDS);
            assertEquals(List.of("later"), handler.applied);
        }
    }

    /** Uma continuação do futuro roda na thread que aplicou: esperar ali também pararia o tópico. */
    @Test
    void esperarNaContinuacaoDeOutraEscritaFalhaNaHora() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            LeaderApplyTestNode.Gate gate = handler.gate("first");
            CompletableFuture<ReplicationResult> first = node.write(TOPIC, "first");
            CompletableFuture<ReplicationResult> continuation = first
                    .thenApply(ignored -> node.write(TOPIC, "second").join());
            gate.release();

            assertReentrantWait(continuation);
            first.get(5, TimeUnit.SECONDS);
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(List.of("first", "second", "after"), handler.applied);
        }
    }

    @Test
    void esperarOutroTopicoFunciona() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, OTHER)) {
            List<CompletableFuture<ReplicationResult>> outers = new ArrayList<>();
            for (int i = 1; i <= 4; i++) {
                String leaf = "leaf" + i;
                node.handler(TOPIC).during("o" + i, () -> node.write(OTHER, leaf).get());
                outers.add(node.write(TOPIC, "o" + i));
            }
            for (CompletableFuture<ReplicationResult> outer : outers) {
                outer.get(10, TimeUnit.SECONDS);
            }
            assertEquals(List.of("o1", "o2", "o3", "o4"), node.handler(TOPIC).applied);
            assertEquals(List.of("leaf1", "leaf2", "leaf3", "leaf4"), node.handler(OTHER).applied);
        }
    }

    /** Dois nós no mesmo processo têm filas separadas, mesmo com o mesmo nome de tópico. */
    @Test
    void esperarOMesmoTopicoDeOutroNoFunciona() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data.resolve("a"), LONG, TOPIC);
                LeaderApplyTestNode peer = LeaderApplyTestNode.start(data.resolve("b"), LONG, TOPIC)) {
            node.handler(TOPIC).during("outer", () -> peer.write(TOPIC, "remote").get());

            node.write(TOPIC, "outer").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("outer"), node.handler(TOPIC).applied);
            assertEquals(List.of("remote"), peer.handler(TOPIC).applied);
        }
    }

    /**
     * O que a recusa não alcança: combinadores estáticos e a espera feita por outra thread. O tópico para até o prazo da
     * operação e depois anda.
     */
    @Test
    void esperaIndiretaVaiAteOPrazoEOTopicoAndaDepois() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, SHORT, TOPIC);
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach(TopicApplyLane.class)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            handler.during("allOf", () -> CompletableFuture.allOf(node.write(TOPIC, "in-allOf")).get());
            // Com um futuro só, anyOf devolve uma cópia dele, e a espera seria recusada na hora.
            handler.during("anyOf", () -> CompletableFuture.anyOf(node.write(TOPIC, "in-anyOf"),
                    new CompletableFuture<>()).get());
            handler.during("helper", () -> {
                AtomicReference<Exception> error = new AtomicReference<>();
                Thread helper = new Thread(() -> {
                    try {
                        node.write(TOPIC, "in-helper").get();
                    } catch (Exception e) {
                        error.set(e);
                    }
                }, "apply-helper");
                helper.start();
                helper.join();
                if (error.get() != null) {
                    throw error.get();
                }
                return null;
            });

            for (String value : List.of("allOf", "anyOf", "helper")) {
                long start = System.nanoTime();
                CompletableFuture<ReplicationResult> outer = node.write(TOPIC, value);
                ExecutionException failure = assertThrows(ExecutionException.class,
                        () -> outer.get(30, TimeUnit.SECONDS));
                long waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertTrue(hasCause(failure, TimeoutException.class), () -> "deve falhar pelo prazo: " + failure);
                assertTrue(waitedMs >= SHORT.toMillis() - 100,
                        () -> value + " não esperou o prazo: " + waitedMs + " ms");
                node.write(TOPIC, "after-" + value).get(10, TimeUnit.SECONDS);
            }
            assertEquals(List.of("in-allOf", "after-allOf", "in-anyOf", "after-anyOf", "in-helper", "after-helper"),
                    handler.applied.stream().filter(value -> value.contains("-")).toList(), "o tópico anda depois");
            assertEquals(0, log.countAny("NGRID_APPLY_REENTRANT_WAIT"), "essas esperas não são detectadas");
        }
    }

    /** Ciclo entre dois tópicos: cada um espera o outro, até o prazo, e os dois andam depois. */
    @Test
    void cicloEntreTopicosVaiAteOPrazoEOsDoisAndamDepois() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, SHORT, TOPIC, OTHER)) {
            CountDownLatch bothApplying = new CountDownLatch(2);
            node.handler(TOPIC).during("a", () -> {
                bothApplying.countDown();
                bothApplying.await();
                return node.write(OTHER, "from-a").get();
            });
            node.handler(OTHER).during("b", () -> {
                bothApplying.countDown();
                bothApplying.await();
                return node.write(TOPIC, "from-b").get();
            });
            CompletableFuture<ReplicationResult> a = node.write(TOPIC, "a");
            CompletableFuture<ReplicationResult> b = node.write(OTHER, "b");

            // Os dois falham pelo prazo, ou um deles falha e solta o outro a tempo.
            CompletableFuture.allOf(a, b).handle((ignored, error) -> error).get(30, TimeUnit.SECONDS);
            assertTrue(a.isCompletedExceptionally() || b.isCompletedExceptionally(), "o ciclo não termina sozinho");
            node.write(TOPIC, "after").get(10, TimeUnit.SECONDS);
            node.write(OTHER, "after").get(10, TimeUnit.SECONDS);
            assertTrue(node.handler(TOPIC).applied.containsAll(List.of("from-b", "after")));
            assertTrue(node.handler(OTHER).applied.containsAll(List.of("from-a", "after")));
        }
    }

    /** Sem esperar, a escrita de dentro entra depois da que a fez, na mesma ordem no líder e num seguidor. */
    @Test
    void escritaDeDentroEntraNaMesmaOrdemNoLiderENoSeguidor() throws Exception {
        List<byte[]> frames;
        try (LeaderApplyTestNode leader = LeaderApplyTestNode.start(data.resolve("leader"), LONG, TOPIC)) {
            leader.handler(TOPIC).during("o1", () -> leader.write(TOPIC, "i1"));
            leader.handler(TOPIC).during("o2", () -> leader.write(TOPIC, "i2").get());
            leader.write(TOPIC, "o1").get(5, TimeUnit.SECONDS);
            assertReentrantWait(leader.write(TOPIC, "o2"));
            leader.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(List.of("o1", "i1", "i2", "after"), leader.handler(TOPIC).applied);
            frames = leader.streamFrames(TOPIC);
        }

        try (LeaderApplyTestNode follower = LeaderApplyTestNode.start(data.resolve("follower"), LONG, TOPIC)) {
            follower.demote();
            TopicHoldTestSupport.awaitCondition(() -> {
                follower.deliverRivalStream(TOPIC, frames);
                return follower.frontier(TOPIC) == 5L;
            }, 10_000, "o seguidor deve aplicar o stream");
            assertEquals(List.of("o1", "i1", "o2", "i2", "after"), follower.handler(TOPIC).applied,
                    "o seguidor segue o op-log; a que falhou no líder é a única diferença");
        }
    }

    private static void assertReentrantWait(CompletableFuture<ReplicationResult> outer) {
        ExecutionException failure = assertThrows(ExecutionException.class, () -> outer.get(5, TimeUnit.SECONDS));
        IllegalStateException refusal = assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertTrue(refusal.getMessage().contains("cannot wait for the result of another write of the same topic"),
                refusal::getMessage);
    }

    private static boolean hasCause(Throwable error, Class<? extends Throwable> type) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return true;
            }
        }
        return false;
    }

    private static void failIf(AtomicBoolean diskBroken) throws IOException {
        if (diskBroken.get()) {
            throw new IOException("disco fora");
        }
    }
}
