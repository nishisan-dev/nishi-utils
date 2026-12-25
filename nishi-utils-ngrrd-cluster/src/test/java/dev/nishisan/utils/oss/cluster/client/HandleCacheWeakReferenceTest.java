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
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.cluster.api.DeletePrecondition;
import dev.nishisan.utils.oss.cluster.api.DeleteResult;
import dev.nishisan.utils.oss.cluster.api.DeleteStatus;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.BufferFullPolicy;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.ReleaseOptions;
import dev.nishisan.utils.oss.cluster.api.ReleaseResult;
import dev.nishisan.utils.oss.cluster.api.ReleaseStatus;
import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.CatalogLookupResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.DeleteBatchResponse;
import dev.nishisan.utils.oss.cluster.protocol.PlaceResponse;
import dev.nishisan.utils.oss.cluster.protocol.ReadPresetResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Teto e ociosidade do cache de handles (8.17, §4.4): a entrada ociosa passa a referência fraca, o cache não perde um
 * handle vivo e o uso seguinte a devolve a forte sem RPC. Handles reais sobre um {@link WriteDispatcher} real, com RPC
 * falso e relógio do cache adiantado pelo teste. O recolhimento é simulado por {@code Reference.enqueue()}, que faz o
 * que o coletor faria; só um caso depende do coletor de verdade, com prazo folgado.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class HandleCacheWeakReferenceTest {

    private static final Duration AWAIT = Duration.ofSeconds(20);
    private static final Duration IDLE = Duration.ofMinutes(5);
    private static final String OWNER = "storage-a";
    private static final Ngrrd.OpenOptions READ_ONLY = Ngrrd.OpenOptions.defaults().withCreateIfMissing(false);

    private final AtomicLong nanos = new AtomicLong(1L);
    private final RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
    private final FixedPlacementLookup lookup = new FixedPlacementLookup(OWNER, "g1");
    /** Seguram a resposta do comando enquanto não forem liberados. */
    private final Map<String, CountDownLatch> gates = new ConcurrentHashMap<>();
    private final Map<String, CountDownLatch> reached = new ConcurrentHashMap<>();
    private WriteDispatcher dispatcher;
    private SeriesHandleCache cache;
    private SeriesReleaser releaser;

    @BeforeEach
    void setUp() {
        rpc.respondByTarget((target, command, body) -> {
            CountDownLatch gate = gates.get(command);
            if (gate != null) {
                reached.get(command).countDown();
                await(gate);
            }
            return switch (command) {
                case Commands.WRITE_BATCH -> {
                    Map<String, SeriesStatus> statuses = new HashMap<>();
                    ((WriteBatchRequest) body).writes().forEach(w -> statuses.put(w.seriesKey(), SeriesStatus.OK));
                    yield new WriteBatchResponse(statuses, Map.of(), Map.of());
                }
                case Commands.READ_PRESET -> new ReadPresetResponse(SeriesStatus.OK, OWNER, Map.of(), null);
                default -> new SeriesStatusResponse(SeriesStatus.OK, target.value(), null, Boolean.TRUE);
            };
        });
        dispatcher = new WriteDispatcher(rpc, lookup, retry(), 1, Duration.ofMillis(10), 100_000,
                BufferFullPolicy.BLOCK, Duration.ofSeconds(5), Clock.systemUTC(), null, null,
                WriteFailureReporting.MARKS);
    }

    @AfterEach
    void tearDown() {
        gates.values().forEach(CountDownLatch::countDown);
        if (releaser != null) {
            releaser.close();
        }
        dispatcher.close();
    }

    private static RetryPolicy retry() {
        return new RetryPolicy(Duration.ofSeconds(10), Duration.ofMillis(2), Duration.ofMillis(20));
    }

    private void start(int maxOpen, Duration idleTtl) {
        start(maxOpen, idleTtl, dispatcher::mayHavePendingWrites);
    }

    private void start(int maxOpen, Duration idleTtl, Predicate<String> pendingWrites) {
        cache = new SeriesHandleCache(maxOpen, idleTtl, pendingWrites, nanos::get);
        releaser = new SeriesReleaser(cache, dispatcher, lookup, AWAIT, () -> false);
    }

    private void advance(Duration amount) {
        nanos.addAndGet(amount.toNanos());
    }

    /** Deixa passar a ociosidade e varre: todo handle que pode ficar fraco fica. */
    private void idleAndSweep() {
        advance(IDLE);
        cache.sweep();
    }

    private RemoteSeriesHandle open(String key) {
        return (RemoteSeriesHandle) open(key, Ngrrd.OpenOptions.defaults());
    }

    private NgrrdHandle open(String key, Ngrrd.OpenOptions options) {
        advance(Duration.ofSeconds(1));
        return cache.open(key, options.createIfMissing(), () -> newHandle(key, options, cache::remove));
    }

    private RemoteSeriesHandle newHandle(String key, Ngrrd.OpenOptions options,
            BiConsumer<String, RemoteSeriesHandle> onClose) {
        RemoteSeriesHandle handle = new RemoteSeriesHandle(key, "yaml: fake", "hash-1", Map.of(), options, lookup, rpc,
                dispatcher, retry(), Duration.ofSeconds(5), Duration.ofSeconds(5), Clock.systemUTC(), onClose,
                CapabilityFixtures.advertisingAll(), () -> false);
        handle.open();
        return handle;
    }

    private boolean isStrong(String key) {
        return entry(cache, key).isStrong();
    }

    private static IdleHandleTracker.TrackedHandle entry(SeriesHandleCache cache, String key) {
        return (IdleHandleTracker.TrackedHandle) cache.entry(key);
    }

    private long count(String command) {
        return rpc.calls().stream().filter(call -> call.command().equals(command)).count();
    }

    private void hold(String command) {
        reached.put(command, new CountDownLatch(1));
        gates.put(command, new CountDownLatch(1));
    }

    private void awaitHeld(String command) {
        await(reached.get(command));
    }

    private void letGo(String command) {
        gates.remove(command).countDown();
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(AWAIT.toSeconds(), TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void join(Thread thread) {
        try {
            thread.join(AWAIT.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
        assertFalse(thread.isAlive(), "a thread não terminou");
    }

    // ------------------------------------------------------------ teto e ociosidade

    @Test
    void acimaDoTetoOOciosoUsadoHaMaisTempoFicaFraco() {
        start(2, Duration.ZERO);
        RemoteSeriesHandle a = open("a");
        RemoteSeriesHandle b = open("b");
        advance(Duration.ofSeconds(1));
        a.read("daily");

        RemoteSeriesHandle c = open("c");

        assertTrue(isStrong("a"), "usado depois de b");
        assertFalse(isStrong("b"), "o usado há mais tempo");
        assertTrue(isStrong("c"));
        assertSame(a, cache.get("a"));
        assertSame(b, cache.get("b"), "fraco, mas o mesmo objeto enquanto a aplicação o guarda");
        assertSame(c, cache.get("c"));
        assertEquals(3, cache.size());
        assertEquals(1, cache.weakHandles());
        assertEquals(List.of(a, b, c), cache.snapshot().stream()
                .sorted((x, y) -> x.seriesKey().compareTo(y.seriesKey())).toList(), "o fechamento do cliente vê todos");
    }

    @Test
    void semUsoPelaOciosidadeConfiguradaFicaFraco() {
        start(0, IDLE);
        RemoteSeriesHandle a = open("a");
        advance(IDLE.minusSeconds(1));
        cache.sweep();
        assertTrue(isStrong("a"), "ainda dentro da ociosidade");

        a.read("daily");
        advance(IDLE.minusSeconds(1));
        cache.sweep();
        assertTrue(isStrong("a"), "a leitura recomeça a contagem");

        advance(Duration.ofSeconds(1));
        cache.sweep();
        assertFalse(isStrong("a"));
        assertSame(a, cache.get("a"));
        assertEquals(1, cache.weakHandles());
    }

    @Test
    void semAsDuasChavesOHandleNaoRegistraUsoENuncaFicaFraco() {
        cache = new SeriesHandleCache(0, Duration.ZERO, key -> {
            throw new AssertionError("nenhuma consulta de pendência");
        }, () -> {
            throw new AssertionError("nenhuma leitura do relógio");
        });
        RemoteSeriesHandle a = (RemoteSeriesHandle) cache.open("a", true,
                () -> newHandle("a", Ngrrd.OpenOptions.defaults(), cache::remove));

        a.write("in", new Sample(1L, 1d));
        a.flush();
        cache.sweep();

        assertFalse(cache.entry("a") instanceof IdleHandleTracker.TrackedHandle);
        assertSame(a, cache.get("a"));
        assertEquals(1, cache.size());
        assertEquals(0, cache.weakHandles());
        assertEquals(0L, cache.collectedHandles());
    }

    /** Mais séries ocupadas na frente da fila do que uma passada confere. */
    @Test
    void ocupadosNaFrenteDaFilaNaoImpedemOOciosoDeFicarFraco() {
        AtomicLong queries = new AtomicLong();
        start(1, Duration.ZERO, key -> {
            queries.incrementAndGet();
            return key.startsWith("busy");
        });
        List<RemoteSeriesHandle> busy = new ArrayList<>();
        for (int i = 0; i < 2 * IdleHandleTracker.PROBES_PER_OPERATION; i++) {
            busy.add(open("busy-" + i));
        }
        RemoteSeriesHandle idle = open("idle");

        advance(Duration.ofSeconds(1));
        queries.set(0L);
        cache.sweep();

        assertEquals(busy.size() + 1L, queries.get(), "cada candidato é conferido uma vez por varredura");
        assertFalse(isStrong("idle"));
        assertSame(idle, cache.get("idle"));
        assertEquals(1, cache.weakHandles());
        busy.forEach(handle -> assertTrue(isStrong(handle.seriesKey())));
    }

    /** Abrir e fechar abaixo do teto não acumula candidatos de handles que já saíram. */
    @Test
    void handleFechadoNaoContaParaOTeto() {
        start(2, Duration.ZERO);
        RemoteSeriesHandle a = open("a");
        for (int i = 0; i < 200; i++) {
            open("tmp-" + i).close();
            cache.sweep();
        }
        RemoteSeriesHandle b = open("b");
        assertTrue(cache.idleCandidates() <= 64, "candidatos de handles fechados: " + cache.idleCandidates());

        assertTrue(isStrong("a"));
        assertTrue(isStrong("b"));
        assertSame(a, cache.get("a"));
        assertSame(b, cache.get("b"));
        assertEquals(2, cache.size());
        assertEquals(0, cache.weakHandles());
    }

    // ------------------------------------------------------------ uso devolve a referência forte

    private enum Use {
        WRITE(handle -> handle.write("in", new Sample(1L, 1d))),
        FLUSH(NgrrdHandle::flush),
        CHECKPOINT(NgrrdHandle::checkpoint),
        READ_PRESET(handle -> handle.read("daily")),
        REOPEN(handle -> assertTrue(((RemoteSeriesHandle) handle).reopen())),
        RAISE_EPOCH(handle -> ((RemoteSeriesHandle) handle).raiseWriterEpoch(7L));

        private final Consumer<NgrrdHandle> action;

        Use(Consumer<NgrrdHandle> action) {
            this.action = action;
        }
    }

    @ParameterizedTest
    @EnumSource(Use.class)
    void usoDoHandleFracoVoltaAForteSemMudarDeObjeto(Use use) {
        rpc.respondByTarget((target, command, body) -> switch (command) {
            case Commands.WRITE_BATCH -> new WriteBatchResponse(Map.of("a", SeriesStatus.OK), Map.of(), Map.of());
            case Commands.READ_PRESET -> new ReadPresetResponse(SeriesStatus.OK, OWNER, Map.of(), null);
            default -> new SeriesStatusResponse(SeriesStatus.OK, target.value(), null, Boolean.TRUE, Boolean.TRUE, 7L);
        });
        start(0, IDLE);
        RemoteSeriesHandle a = open("a");
        idleAndSweep();
        assertFalse(isStrong("a"));
        long opens = count(Commands.OPEN);

        use.action.accept(a);

        assertTrue(isStrong("a"));
        assertSame(a, cache.get("a"));
        assertEquals(0, cache.weakHandles());
        if (use != Use.REOPEN && use != Use.RAISE_EPOCH) {
            assertEquals(opens, count(Commands.OPEN), "voltar a forte não custa RPC");
        }
    }

    @Test
    void openReaproveitaOHandleFracoSemRpc() {
        start(0, IDLE);
        RemoteSeriesHandle a = open("a");
        idleAndSweep();
        int calls = rpc.calls().size();

        NgrrdHandle again = open("a");

        assertSame(a, again);
        assertTrue(isStrong("a"));
        assertEquals(calls, rpc.calls().size());

        idleAndSweep();
        assertFalse(isStrong("a"));
        NgrrdHandle view = open("a", READ_ONLY);
        assertTrue(isStrong("a"), "a vista também é uso do handle gravável");
        view.read("daily");
        assertEquals(count(Commands.OPEN), 1L);
    }

    /** Quem volta a forte passa do teto, e o mais ocioso cede o lugar. */
    @Test
    void usoDeUmFracoComOTetoCheioDeixaOutroFraco() {
        start(1, Duration.ZERO);
        RemoteSeriesHandle a = open("a");
        RemoteSeriesHandle b = open("b");
        assertFalse(isStrong("a"));

        advance(Duration.ofSeconds(1));
        a.read("daily");

        assertTrue(isStrong("a"));
        assertFalse(isStrong("b"));
        assertSame(b, cache.get("b"));
        assertEquals(1, cache.weakHandles());
    }

    // ------------------------------------------------------------ em uso, pendente ou terminal não muda

    @Test
    void handleComOperacaoEmCursoNaoFicaFraco() {
        start(1, IDLE);
        RemoteSeriesHandle a = open("a");
        hold(Commands.READ_PRESET);
        Thread reader = Thread.ofPlatform().start(() -> a.read("daily"));
        awaitHeld(Commands.READ_PRESET);

        RemoteSeriesHandle b = open("b");
        assertTrue(isStrong("a"), "leitura em curso, acima do teto");
        idleAndSweep();
        assertTrue(isStrong("a"), "leitura em curso, sem uso novo há mais que a ociosidade");
        assertFalse(isStrong("b"));

        letGo(Commands.READ_PRESET);
        join(reader);
        idleAndSweep();
        assertFalse(isStrong("a"), "a operação terminou");
        assertSame(b, cache.get("b"));
    }

    @Test
    void handleComAmostraPendenteNaoFicaFraco() {
        start(1, IDLE);
        RemoteSeriesHandle a = open("a");
        hold(Commands.WRITE_BATCH);
        a.write("in", new Sample(1L, 1d));
        awaitHeld(Commands.WRITE_BATCH);

        RemoteSeriesHandle b = open("b");
        assertTrue(isStrong("a"), "amostra sem desfecho, acima do teto");
        idleAndSweep();
        assertTrue(isStrong("a"), "amostra sem desfecho, ocioso");

        letGo(Commands.WRITE_BATCH);
        Await.untilTrue("amostra entregue", AWAIT, () -> !dispatcher.hasPendingWrites("a"));
        idleAndSweep();
        assertFalse(isStrong("a"));
        assertSame(b, cache.get("b"));
    }

    /** Uma escrita inteira entre a leitura das pendências e a troca da referência: a conferência ficou velha. */
    @Test
    void usoDuranteAConferenciaMantemOHandleForte() {
        List<RemoteSeriesHandle> used = new ArrayList<>();
        start(0, IDLE, key -> {
            used.forEach(RemoteSeriesHandle::noteUse);
            return false;
        });
        RemoteSeriesHandle a = open("a");
        used.add(a);

        idleAndSweep();
        assertTrue(isStrong("a"));

        used.clear();
        idleAndSweep();
        assertFalse(isStrong("a"));
        assertSame(a, cache.get("a"));
    }

    /** A varredura roda no tick do dispatcher, que não pode esperar uma admissão parada sob o lock da rota. */
    @Test
    void consultaDePendenciaNaoEsperaORotaTravadaPorOutraThread() {
        start(0, IDLE);
        RemoteSeriesHandle a = open("a");
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch unlock = new CountDownLatch(1);
        FakeWriterContext delegate = new FakeWriterContext();
        WriterContext blocking = (WriterContext) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {WriterContext.class}, (proxy, method, args) -> {
                    if (method.getName().equals("admissible")) {
                        locked.countDown();
                        await(unlock);
                    }
                    return switch (method.getName()) {
                        case "equals" -> proxy == args[0];
                        case "hashCode" -> System.identityHashCode(proxy);
                        default -> method.invoke(delegate, args);
                    };
                });
        Thread writer = Thread.ofPlatform().start(() -> dispatcher.enqueue(OWNER,
                new SeriesWrite("a", "in", 1L, 1d, "g1"), blocking));
        await(locked);
        try {
            CompletableFuture<Boolean> answer =
                    CompletableFuture.supplyAsync(() -> dispatcher.mayHavePendingWrites("a"));
            assertTrue(answer.get(AWAIT.toSeconds(), TimeUnit.SECONDS), "rota em uso conta como pendente");
        } catch (Exception e) {
            throw new AssertionError("a consulta esperou o lock da rota", e);
        } finally {
            unlock.countDown();
        }
        join(writer);
        a.flush();
        assertFalse(dispatcher.mayHavePendingWrites("a"));
    }

    @Test
    void consultaDePendenciaAcompanhaODesfechoDasAmostras() {
        assertFalse(dispatcher.mayHavePendingWrites("a"), "sem rota");
        start(0, IDLE);
        RemoteSeriesHandle a = open("a");
        assertFalse(dispatcher.mayHavePendingWrites("a"), "rota sem amostra");
        hold(Commands.WRITE_BATCH);
        a.write("in", new Sample(1L, 1d));
        awaitHeld(Commands.WRITE_BATCH);
        assertTrue(dispatcher.mayHavePendingWrites("a"));
        letGo(Commands.WRITE_BATCH);
        a.flush();
        assertFalse(dispatcher.mayHavePendingWrites("a"));
    }

    @Test
    void handleTerminalAindaNoCacheNaoFicaFraco() {
        start(0, IDLE);
        // onClose que não remove: um handle fechado cuja saída do cache ainda não aconteceu.
        NgrrdHandle closed = cache.open("a", false, () -> newHandle("a", READ_ONLY, (key, handle) -> { }));
        closed.close();

        idleAndSweep();

        assertTrue(isStrong("a"));
        assertSame(closed, cache.get("a"));
    }

    // ------------------------------------------------------------ quem procura o handle pela chave

    @Test
    void releaseEncontraEFechaOHandleFraco() throws Exception {
        start(0, IDLE);
        RemoteSeriesHandle a = open("a");
        idleAndSweep();
        assertFalse(isStrong("a"));

        ReleaseResult result = releaser.release(List.of("a"), ReleaseOptions.defaults())
                .get(AWAIT.toSeconds(), TimeUnit.SECONDS);

        assertEquals(ReleaseStatus.RELEASED, result.series().get("a").status());
        assertFalse(a.isOpen(), "o handle fraco não segue escrevendo depois da entrega");
        assertNull(cache.get("a"));
        assertEquals(0, cache.weakHandles());
    }

    /** O release tira o handle do cache antes do dreno: nada dele volta a contar como forte nem vira fraco. */
    @Test
    void handleEmReleaseSaiDoCacheEContinuaForaDele() throws Exception {
        start(0, IDLE);
        RemoteSeriesHandle a = open("a");
        IdleHandleTracker.TrackedHandle entry = entry(cache, "a");
        hold(Commands.CHECKPOINT);
        CompletableFuture<ReleaseResult> release =
                releaser.release(List.of("a"), ReleaseOptions.defaults().withCheckpoint(true));
        awaitHeld(Commands.CHECKPOINT);

        idleAndSweep();
        a.noteUse();

        assertTrue(entry.isDiscarded());
        assertFalse(entry.isStrong(), "a entrada descartada não volta a segurar o handle");
        assertEquals(0, cache.size());
        assertEquals(0, cache.weakHandles());
        letGo(Commands.CHECKPOINT);
        assertEquals(ReleaseStatus.RELEASED,
                release.get(AWAIT.toSeconds(), TimeUnit.SECONDS).series().get("a").status());
    }

    @Test
    void varreduraDeManutencaoReconheceOHandleFraco() {
        start(0, IDLE);
        MaintenanceInfo info = new MaintenanceInfo(7_000L, "leader", "upgrade");
        ClientMaintenance maintenance = new ClientMaintenance(node -> Optional.of(info), Duration.ofHours(1));
        RemoteSeriesHandle a = open("a");
        maintenance.noteDeferred("a", a, OWNER, info, 1L);
        idleAndSweep();
        assertFalse(isStrong("a"));

        maintenance.sweep(2L, (key, holder) -> cache.get(key) == holder);
        assertEquals(1, maintenance.deferredEpisodes(), "o episódio do handle vivo continua");

        cache.remove("a", a);
        maintenance.sweep(3L, (key, holder) -> cache.get(key) == holder);
        assertEquals(0, maintenance.deferredEpisodes());
    }

    // ------------------------------------------------------------ handle largado pela aplicação

    @Test
    void handleRecolhidoSaiDoCacheSemCloseNoNo() {
        start(0, IDLE);
        RemoteSeriesHandle dropped = open("a");
        idleAndSweep();

        assertTrue(entry(cache, "a").enqueue());
        cache.sweep();

        assertNull(cache.entry("a"));
        assertEquals(0, cache.size());
        assertEquals(1L, cache.collectedHandles());
        assertEquals(0L, count(Commands.CLOSE));
        RemoteSeriesHandle again = open("a");
        assertNotSame(dropped, again);
        assertSame(again, cache.get("a"));
        assertEquals(2L, count(Commands.OPEN));
    }

    /** A referência antiga só chega à fila depois de a chave já ter um handle novo. */
    @Test
    void recolhimentoAtrasadoNaoTiraOHandleNovoDaChave() {
        start(0, IDLE);
        RemoteSeriesHandle dropped = open("a");
        idleAndSweep();
        IdleHandleTracker.TrackedHandle old = entry(cache, "a");
        old.clear();
        assertNull(cache.get("a"));

        RemoteSeriesHandle fresh = open("a");
        assertSame(fresh, cache.get("a"));
        assertEquals(1L, cache.collectedHandles(), "a entrada substituída conta como recolhida");
        assertTrue(old.enqueue());
        cache.sweep();

        assertNotSame(dropped, fresh);
        assertSame(fresh, cache.get("a"));
        assertTrue(isStrong("a"));
        assertEquals(1, cache.size());
        assertEquals(1L, cache.collectedHandles(), "uma vez só");
    }

    /** O coletor de verdade: nada na lib segura o handle largado depois que a rota ociosa sai. */
    @Test
    void handleLargadoERecolhidoPeloColetor() {
        dispatcher.routeLimits(new WriteDispatcher.RouteLimits(Duration.ZERO, 1, Duration.ZERO));
        start(0, IDLE);
        writeAndDrop("a");
        Await.untilTrue("rota ociosa sai", AWAIT, () -> {
            dispatcher.sweepRoutes();
            return !dispatcher.hasRoute("a");
        });
        idleAndSweep();
        assertFalse(isStrong("a"));

        Await.untilTrue("handle recolhido", Duration.ofSeconds(90), () -> {
            System.gc();
            return cache.collectedHandles() == 1L;
        });

        assertNull(cache.get("a"));
        assertEquals(0, cache.size());
    }

    private void writeAndDrop(String key) {
        RemoteSeriesHandle handle = open(key);
        handle.write("in", new Sample(1L, 1d));
        handle.flush();
    }

    // ------------------------------------------------------------ concorrência

    /** Uso, varredura e teto ao mesmo tempo: o cache nunca perde um handle vivo, e a conta de fortes fecha. */
    @Test
    void usoConcorrenteComAVarreduraNuncaPerdeOHandle() {
        start(2, Duration.ofNanos(1));
        List<RemoteSeriesHandle> handles = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            handles.add(open("s" + i));
        }
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch users = new CountDownLatch(4);
        List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < 4; t++) {
            int seed = t;
            threads.add(Thread.ofPlatform().start(() -> {
                await(start);
                try {
                    for (int i = 0; i < 2_000; i++) {
                        RemoteSeriesHandle handle = handles.get((i + seed) % handles.size());
                        nanos.incrementAndGet();
                        handle.noteUse();
                        assertSame(handle, cache.get(handle.seriesKey()));
                    }
                } catch (Throwable e) {
                    failures.add(e);
                } finally {
                    users.countDown();
                }
            }));
        }
        threads.add(Thread.ofPlatform().start(() -> {
            await(start);
            while (users.getCount() > 0) {
                cache.sweep();
            }
        }));
        start.countDown();
        threads.forEach(HandleCacheWeakReferenceTest::join);

        assertEquals(List.of(), failures);
        long strong = handles.stream().filter(handle -> isStrong(handle.seriesKey())).count();
        assertEquals(handles.size() - strong, cache.weakHandles());
        idleAndSweep();
        assertEquals(handles.size(), cache.weakHandles(), "ociosos, todos ficam fracos");
        assertEquals(handles.size(), cache.size());
    }

    // ------------------------------------------------------------ cliente montado como em produção

    /** As chaves da configuração chegam ao cache, o tick varre, e o delete avisa o handle fraco. */
    @Test
    void deleteSeriesBatchAvisaOHandleFracoDoCliente(@TempDir Path dataDir) throws Exception {
        String key = "device:r1/iface:eth0";
        Map<String, String> tags = Map.of("deviceId", "r1", "interfaceId", "eth0");
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"));
        SeriesPlacement placement = new SeriesPlacement(OWNER, null, PlacementState.ACTIVE, null, 1L, 1L, null, false,
                null, "g1", null);
        RecordingClusterRpc network = new RecordingClusterRpc(NodeId.of("client-under-test"));
        network.leader(NodeId.of("leader"));
        network.respondByTarget((target, command, body) -> switch (command) {
            case Commands.CATALOG_LOOKUP -> CatalogLookupResponse.ok(Map.of(key, placement));
            case Commands.PLACE -> new PlaceResponse(SeriesStatus.OK, placement, null, null);
            case Commands.SERIES_DELETE_BATCH ->
                    new DeleteBatchResponse(Map.of(key, DeleteResult.of(DeleteStatus.DELETED, OWNER)));
            default -> new SeriesStatusResponse(SeriesStatus.OK, target.value(), null, Boolean.TRUE);
        });
        NgrrdClusterConfig config = NgrrdClusterConfig.builder().clientId("client-under-test").host("127.0.0.1")
                .port(0).peers("127.0.0.1:1").dataDir(dataDir).batchMaxDelay(Duration.ofMillis(10))
                .handlesIdleTtl(Duration.ofMillis(1)).build();
        NGridNode node = DefaultNgrrdClusterClient.nodeBuilder(config, dataDir).start();
        try (DefaultNgrrdClusterClient client = DefaultNgrrdClusterClient.assemble(config, node, dataDir, false,
                new ClientCatalogView(node), network, CapabilityFixtures.advertisingAll())) {
            NgrrdHandle handle = client.open(yaml, tags);
            Await.untilTrue("a varredura do tick deixa o handle fraco", AWAIT,
                    () -> client.handles().weakHandles() == 1);
            assertSame(handle, client.open(yaml, tags), "o open continua achando o mesmo handle");
            Await.untilTrue("fraco de novo", AWAIT, () -> client.handles().weakHandles() == 1);

            Map<String, DeleteResult> deleted =
                    client.deleteSeriesBatch(Map.of(key, new DeletePrecondition(Long.MAX_VALUE)));

            assertEquals(DeleteStatus.DELETED, deleted.get(key).status());
            assertEquals(ErrorCode.SERIES_DELETED, assertThrows(NgrrdClusterException.class,
                    () -> handle.write("in_octets", new Sample(1L, 1d))).code());
            assertEquals(0, client.handles().size());
        }
    }
}
