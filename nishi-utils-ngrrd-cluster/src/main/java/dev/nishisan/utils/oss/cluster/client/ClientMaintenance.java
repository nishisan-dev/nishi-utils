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

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BiPredicate;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Manutenção no cliente (8.16, T9): a {@link NodeMaintenanceView}, o {@code maintenanceTimeout} configurado e o
 * contador {@code maintenance.extendedOperations}. Cria os prazos ({@link OperationDeadline}) das operações que a
 * manutenção estende ({@code checkpoint}, {@code flush} e {@code open}).
 */
final class ClientMaintenance {

    /** Sem manutenção: nenhum nó é visto em manutenção e nenhum prazo é estendido. */
    static final ClientMaintenance NONE = new ClientMaintenance(NodeMaintenanceView.NONE, Duration.ZERO);

    private final NodeMaintenanceView view;
    private final Duration maintenanceTimeout;
    private final LongAdder extendedOperations = new LongAdder();
    /** Nós em manutenção com uma reabertura estendida em curso (no máximo uma por nó). */
    private final Set<String> reopenSlots = ConcurrentHashMap.newKeySet();
    /**
     * Teto global de reaberturas estendidas: {@code max(0, reopenParallelism − 1)}. Sempre sobra ao menos uma thread do
     * pool de reabertura para os donos saudáveis, quantos donos estiverem em manutenção; com
     * {@code reopenParallelism = 1}, nenhuma reabertura é estendida.
     */
    private final Semaphore extendedReopens;
    /**
     * Modo degradado: episódios de reabertura adiada por manutenção, por série. Um episódio começa no primeiro
     * adiamento (ou tentativa única que falhou) e termina no primeiro sucesso da série ({@link #endDeferredEpisode}),
     * no fechamento do handle ({@link #discardDeferredEpisode}) ou na varredura ({@link #sweep}), quando a manutenção
     * muda ou a série não existe mais.
     */
    private final ConcurrentMap<String, DeferredEpisode> deferredEpisodes = new ConcurrentHashMap<>();
    /** Portão por dono em manutenção da tentativa única de reabertura sem vaga (sonda). */
    private final ConcurrentMap<String, OwnerGate> ownerGates = new ConcurrentHashMap<>();
    /** {@link System#nanoTime()} do último WARNING do modo degradado, por nó. */
    private final ConcurrentMap<String, AtomicLong> lastDegradedWarnNanos = new ConcurrentHashMap<>();

    /** Intervalo mínimo entre dois WARNING de estouro do modo degradado do mesmo nó (os demais vão para FINE). */
    static final long DEGRADED_WARN_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(10);

    /** O WARNING do estouro sai no logger do handle, o mesmo do estouro do caminho estendido. */
    private static final Logger REOPEN_LOGGER = Logger.getLogger(RemoteSeriesHandle.class.getName());

    /**
     * Episódio de reabertura adiada de uma série.
     *
     * @param holder           handle dono do episódio (identidade): o fechamento de um handle antigo não apaga o de um
     *                         handle novo da mesma chave
     * @param nodeId           nó em manutenção
     * @param maintenance      manutenção vista no primeiro adiamento ({@code sinceEpochMs} identifica a marca)
     * @param startedAtMs      instante do primeiro adiamento
     * @param expired          {@code true} depois de reportado o estouro do {@code maintenanceTimeout}
     */
    private record DeferredEpisode(Object holder, String nodeId, MaintenanceInfo maintenance, long startedAtMs,
            boolean expired) { }

    /** Tipo da tentativa de reabertura liberada pelo portão do dono. */
    enum AttemptKind {
        /** Sonda: uma por dono em voo; o desfecho decide as próximas. */
        PROBE,
        /** Dono respondeu à última sonda: a série tenta sozinha (tentativa única, sem exclusividade). */
        NORMAL,
        /** Sonda em voo ou backoff do dono ainda não venceu: adia sem RPC. */
        DENIED
    }

    /**
     * Estado do portão de um dono em manutenção. Ausente = a próxima reabertura sem vaga é uma sonda.
     *
     * @param probing      sonda em voo
     * @param healthy      a última tentativa deu certo: as séries tentam sem sonda
     * @param attempts     falhas seguidas (expoente do backoff)
     * @param nextAllowedMs próxima sonda permitida depois de uma falha
     */
    private record OwnerGate(boolean probing, boolean healthy, int attempts, long nextAllowedMs) { }

    /**
     * Com o {@code reopenParallelism} padrão ({@value NgrrdClusterConfig#DEFAULT_REOPEN_PARALLELISM}).
     *
     * @param view               fonte da manutenção dos nós
     * @param maintenanceTimeout prazo de {@code checkpoint}/{@code flush}/{@code open} com o dono em manutenção
     */
    ClientMaintenance(NodeMaintenanceView view, Duration maintenanceTimeout) {
        this(view, maintenanceTimeout, NgrrdClusterConfig.DEFAULT_REOPEN_PARALLELISM);
    }

    /**
     * @param view               fonte da manutenção dos nós
     * @param maintenanceTimeout prazo de {@code checkpoint}/{@code flush}/{@code open} com o dono em manutenção
     * @param reopenParallelism  threads do pool de reabertura do dispatcher; o teto global de reaberturas estendidas
     *                           é {@code max(0, reopenParallelism − 1)}
     */
    ClientMaintenance(NodeMaintenanceView view, Duration maintenanceTimeout, int reopenParallelism) {
        if (reopenParallelism < 1) {
            throw new IllegalArgumentException("reopenParallelism deve ser >= 1: " + reopenParallelism);
        }
        this.extendedReopens = new Semaphore(Math.max(0, reopenParallelism - 1));
        this.view = FailSafeMaintenanceView.of(Objects.requireNonNull(view, "view"));
        this.maintenanceTimeout = Objects.requireNonNull(maintenanceTimeout, "maintenanceTimeout");
        if (maintenanceTimeout.isNegative()) {
            throw new IllegalArgumentException("maintenanceTimeout deve ser >= 0: " + maintenanceTimeout);
        }
    }

    NodeMaintenanceView view() {
        return view;
    }

    Duration maintenanceTimeout() {
        return maintenanceTimeout;
    }

    /**
     * Prazo de uma operação que começa agora: {@code início + baseTimeout}, estendido para
     * {@code início + max(baseTimeout, maintenanceTimeout)} quando a operação observar o nó em manutenção.
     */
    OperationDeadline extendable(Clock clock, Duration baseTimeout) {
        long startedAtMs = clock.millis();
        return new OperationDeadline(clock, startedAtMs, startedAtMs + baseTimeout.toMillis(), this, false);
    }

    /**
     * Como {@link #extendable}, para a reabertura pedida pelo dispatcher: a extensão exige a vaga de reabertura do nó
     * em manutenção ({@link #tryAcquireReopenSlot}), de modo que no máximo uma thread do pool espera cada dono em
     * manutenção, e no total no máximo {@code reopenParallelism − 1}: os donos saudáveis sempre têm uma thread. Quem
     * recebe o prazo devolve a vaga com {@link OperationDeadline#releaseReopenSlot()}.
     */
    OperationDeadline extendableReopen(Clock clock, Duration baseTimeout, Duration requestTimeout) {
        long startedAtMs = clock.millis();
        return new OperationDeadline(clock, startedAtMs, startedAtMs + baseTimeout.toMillis(), this, true,
                requestTimeout.toMillis());
    }

    /**
     * Portão por dono da reabertura sem vaga para estender. No máximo uma sonda por dono em voo e, depois de uma
     * falha, no máximo uma a cada intervalo de backoff; enquanto isso as outras séries do dono são adiadas sem RPC
     * ({@link AttemptKind#DENIED}). Depois de uma sonda que abriu, as séries do dono tentam pelo caminho normal
     * ({@link AttemptKind#NORMAL}) até a próxima falha.
     */
    AttemptKind tryAcquireAttempt(String nodeId, long nowMs) {
        AttemptKind[] granted = {AttemptKind.DENIED};
        ownerGates.compute(nodeId, (node, gate) -> {
            if (gate == null) {
                granted[0] = AttemptKind.PROBE;
                return new OwnerGate(true, false, 0, 0L);
            }
            if (gate.healthy()) {
                granted[0] = AttemptKind.NORMAL;
                return gate;
            }
            if (gate.probing() || nowMs < gate.nextAllowedMs()) {
                return gate;
            }
            granted[0] = AttemptKind.PROBE;
            return new OwnerGate(true, false, gate.attempts(), gate.nextAllowedMs());
        });
        return granted[0];
    }

    /**
     * Desfecho de uma tentativa liberada por {@link #tryAcquireAttempt}: sucesso deixa o dono livre para as próximas
     * séries; falha volta ao modo de sonda e avança o backoff do dono.
     */
    void finishAttempt(String nodeId, AttemptKind kind, boolean ok, long nowMs, RetryPolicy retryPolicy) {
        ownerGates.compute(nodeId, (node, gate) -> {
            int attempts = gate == null ? 0 : gate.attempts();
            if (ok) {
                return new OwnerGate(false, true, 0, 0L);
            }
            int next = attempts + 1;
            return new OwnerGate(false, false, next, nowMs + retryPolicy.backoffFor(next).toMillis());
        });
    }

    /**
     * Tenta ocupar a vaga de reabertura de {@code nodeId} e uma do teto global; {@code false} se outra reabertura já
     * ocupa a do nó ou se o teto global está cheio (nesse caso a vaga do nó não fica presa).
     */
    boolean tryAcquireReopenSlot(String nodeId) {
        if (!reopenSlots.add(nodeId)) {
            return false;
        }
        if (!extendedReopens.tryAcquire()) {
            reopenSlots.remove(nodeId);
            return false;
        }
        return true;
    }

    /** Devolve a vaga de {@code nodeId} e a do teto global; só quem a obteve chama. */
    void releaseReopenSlot(String nodeId) {
        if (reopenSlots.remove(nodeId)) {
            extendedReopens.release();
        }
    }

    /**
     * Modo degradado: a reabertura de {@code seriesKey} foi adiada (ou a tentativa única falhou) porque
     * {@code nodeId} está em manutenção e não havia vaga para estendê-la (vaga do nó ocupada, {@code reopenParallelism
     * = 1} ou teto global ocupado). Registra o primeiro adiamento do episódio; o estouro do {@code maintenanceTimeout}
     * desde ele é emitido aqui ou na varredura ({@link #sweep}), uma vez por episódio. Uma marca de manutenção nova
     * (outro {@code sinceEpochMs} ou outro nó) ou outro handle começa outro episódio.
     */
    void noteDeferred(String seriesKey, Object holder, String nodeId, MaintenanceInfo info, long nowMs) {
        deferredEpisodes.compute(seriesKey, (key, current) -> {
            if (current == null || current.holder() != holder || !current.nodeId().equals(nodeId)
                    || current.maintenance().sinceEpochMs() != info.sinceEpochMs()) {
                return new DeferredEpisode(holder, nodeId, info, nowMs, false);
            }
            return current;
        });
        expireIfDue(seriesKey, nowMs);
    }

    /**
     * Varredura periódica (tick do dispatcher): emite o estouro dos episódios vencidos sem depender de outro adiamento
     * (o nó pode ter caído depois do {@code NOT_OPEN}, e daí só há falha de transporte), e descarta os episódios cuja
     * manutenção sumiu ou mudou e os de séries que não existem mais ({@code alive} falso para a chave e o handle).
     * Também esquece o portão dos donos que saíram de manutenção.
     */
    void sweep(long nowMs, BiPredicate<String, Object> alive) {
        for (Map.Entry<String, DeferredEpisode> entry : deferredEpisodes.entrySet()) {
            DeferredEpisode episode = entry.getValue();
            Optional<MaintenanceInfo> current = view.maintenance(episode.nodeId());
            boolean gone = current.isEmpty()
                    || current.get().sinceEpochMs() != episode.maintenance().sinceEpochMs()
                    || !alive.test(entry.getKey(), episode.holder());
            if (gone) {
                deferredEpisodes.remove(entry.getKey(), episode);
            } else {
                expireIfDue(entry.getKey(), nowMs);
            }
        }
        ownerGates.keySet().removeIf(nodeId -> view.maintenance(nodeId).isEmpty());
    }

    /**
     * Estouro do episódio, uma vez: passado o {@code maintenanceTimeout} desde o primeiro adiamento, conta em
     * {@code maintenance.extendedOperations} e loga o mesmo {@code TIMEOUT} D12 do caminho estendido, em WARNING (no
     * máximo um por nó a cada {@link #DEGRADED_WARN_INTERVAL_NANOS}; os demais em FINE).
     */
    private void expireIfDue(String seriesKey, long nowMs) {
        DeferredEpisode episode = deferredEpisodes.get(seriesKey);
        if (episode == null || episode.expired() || nowMs - episode.startedAtMs() < maintenanceTimeout.toMillis()) {
            return;
        }
        DeferredEpisode expired = new DeferredEpisode(episode.holder(), episode.nodeId(), episode.maintenance(),
                episode.startedAtMs(), true);
        if (!deferredEpisodes.replace(seriesKey, episode, expired)) {
            return;
        }
        recordExtended();
        NgrrdClusterException timeout = timeoutException(episode.nodeId(), episode.maintenance(), null);
        REOPEN_LOGGER.log(allowDegradedWarning(episode.nodeId()) ? Level.WARNING : Level.FINE,
                "Falha ao reabrir a série " + seriesKey, timeout);
    }

    /** Fim do episódio de reabertura adiada da série (primeiro sucesso). Barato quando não há episódio. */
    void endDeferredEpisode(String seriesKey) {
        if (!deferredEpisodes.isEmpty()) {
            deferredEpisodes.remove(seriesKey);
        }
    }

    /** Descarta o episódio da série se ele pertence a {@code holder} (fechamento ou descarte do handle). */
    void discardDeferredEpisode(String seriesKey, Object holder) {
        if (!deferredEpisodes.isEmpty()) {
            deferredEpisodes.computeIfPresent(seriesKey, (key, episode) -> episode.holder() == holder ? null : episode);
        }
    }

    /** Episódios de reabertura adiada em aberto agora (visível para testes). */
    int deferredEpisodes() {
        return deferredEpisodes.size();
    }

    /**
     * {@code true} se o WARNING do estouro do modo degradado de {@code nodeId} pode sair agora: no máximo um por nó a
     * cada {@link #DEGRADED_WARN_INTERVAL_NANOS}; os demais vão para FINE (a métrica conta todos).
     */
    boolean allowDegradedWarning(String nodeId) {
        AtomicLong last = lastDegradedWarnNanos.computeIfAbsent(nodeId, ignored -> new AtomicLong());
        long now = System.nanoTime();
        long previous = last.get();
        return (previous == 0L || now - previous >= DEGRADED_WARN_INTERVAL_NANOS)
                && last.compareAndSet(previous, now == 0L ? 1L : now);
    }

    /** {@code TIMEOUT} da D12: nó, início da manutenção e o {@code maintenanceTimeout}. */
    NgrrdClusterException timeoutException(String nodeId, MaintenanceInfo info, Throwable cause) {
        String message = "nó " + nodeId + " em manutenção desde " + Instant.ofEpochMilli(info.sinceEpochMs())
                + "; maintenanceTimeout=" + maintenanceTimeout + " esgotado";
        return cause == null ? new NgrrdClusterException(ErrorCode.TIMEOUT, message)
                : new NgrrdClusterException(ErrorCode.TIMEOUT, message, cause);
    }

    /** Operações cujo prazo foi estendido por manutenção, desde a conexão ({@code maintenance.extendedOperations}). */
    long extendedOperations() {
        return extendedOperations.sum();
    }

    void recordExtended() {
        extendedOperations.increment();
    }
}
