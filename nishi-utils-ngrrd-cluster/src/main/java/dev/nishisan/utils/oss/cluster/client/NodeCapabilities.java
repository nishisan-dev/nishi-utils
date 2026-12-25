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
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;

import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongFunction;

/**
 * Confere se um storage node anuncia uma capacidade de protocolo ({@link StorageCapabilities}) antes de
 * o cliente lhe enviar uma operação que depende dela.
 *
 * <p>Lê primeiro o status do nó na réplica local de {@code ngrrd.nodes}; se ele anunciar a
 * capacidade, segue sem nenhum RPC. Em qualquer outro caso (status local ausente, ou presente sem a
 * capacidade — a réplica pode estar atrasada logo depois de uma atualização do nó) confirma com uma
 * leitura forte no líder, custo que só existe no caminho de falha:</p>
 * <ul>
 *   <li>status no líder com a capacidade: segue;</li>
 *   <li>status no líder sem a capacidade (inclusive o de um nó de versão anterior, que publica o status
 *       sem capacidades): {@link ErrorCode#UNSUPPORTED_BY_NODE} ("&lt;nó&gt; não anuncia &lt;capacidade&gt;")
 *       na hora;</li>
 *   <li>nenhum status nem no líder (ex.: cluster subindo, nó que ainda não publicou) ou falha da leitura
 *       forte (sem líder, falha de transporte — o {@code DistributedMap} não distingue as duas): relê com
 *       backoff curto dentro do prazo restante da operação. No fim do prazo, status ainda ausente vira
 *       {@link ErrorCode#UNSUPPORTED_BY_NODE} ("status de &lt;nó&gt; indisponível"); uma leitura forte que
 *       só falhou vira {@link ErrorCode#TIMEOUT} com a última causa — nunca confundida com falta de
 *       capacidade.</li>
 *   <li>só com um limite de recusa explícito ({@link #require(String, String, Duration, Duration)}, usado pelo
 *       {@code reconcile} administrativo): leitura forte que só falha por uma exceção que não é do cluster (o
 *       "Not the leader" do {@code DistributedMap}: o líder adotado por este nó recusa a leitura) por
 *       {@code refusingLeaderLimit} seguidos vira {@link ErrorCode#NO_LEADER} na hora, com a orientação de trocar
 *       a semente, em vez de esperar o prazo inteiro. O critério é o tempo de recusa contínua, não o texto da
 *       mensagem do core; uma leitura que responde, ou uma falha de transporte, reinicia a contagem. Sem o limite
 *       (o padrão, de todos os outros chamadores), a recusa é relida até o fim do prazo, como qualquer falha
 *       da leitura forte: uma troca de liderança longa não derruba open, find ou delete antes do prazo.</li>
 * </ul>
 *
 * <p>Usado por {@link CatalogLookupClient} ({@code catalog.lookup} no líder, antes de
 * {@code exists}/{@code find}/resolução de séries existentes) e por {@link RemoteSeriesHandle}
 * ({@code open.createIfMissing} no dono, antes de todo {@code OPEN} de handle somente leitura), e
 * reutilizável por qualquer outra operação que exija uma capacidade.</p>
 */
public final class NodeCapabilities {

    /** Primeira espera entre releituras do status ausente; dobra até {@link #MAX_BACKOFF}. */
    private static final Duration INITIAL_BACKOFF = Duration.ofMillis(10);
    private static final Duration MAX_BACKOFF = Duration.ofMillis(200);
    private static final long NOT_REFUSING = Long.MIN_VALUE;

    private final Function<String, Optional<StorageNodeStatus>> localStatus;
    private final Function<String, Optional<StorageNodeStatus>> strongStatus;
    private final Clock clock;
    private final Consumer<Duration> sleeper;
    /** Suspensões locais de capacidade por nó: o {@code reportedAtEpochMs} visto quando o nó não a honrou. */
    private final ConcurrentHashMap<SuspensionKey, Long> suspendedLocally = new ConcurrentHashMap<>();

    /**
     * @param localStatus  status do nó na réplica local (leitura eventual, sem RPC)
     * @param strongStatus status do nó confirmado no líder — só consultado quando o local não basta
     */
    public NodeCapabilities(Function<String, Optional<StorageNodeStatus>> localStatus,
            Function<String, Optional<StorageNodeStatus>> strongStatus) {
        this(localStatus, strongStatus, Clock.systemUTC(), LeaderCalls::sleepQuietly);
    }

    /** Variante com relógio e espera injetáveis, para testar o prazo sem dormir de verdade. */
    NodeCapabilities(Function<String, Optional<StorageNodeStatus>> localStatus,
            Function<String, Optional<StorageNodeStatus>> strongStatus, Clock clock, Consumer<Duration> sleeper) {
        this.localStatus = Objects.requireNonNull(localStatus, "localStatus");
        this.strongStatus = Objects.requireNonNull(strongStatus, "strongStatus");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
    }

    /** Capacidades lidas de {@code ngrrd.nodes} pela visão do cliente. */
    static NodeCapabilities from(ClientCatalogView catalog) {
        Objects.requireNonNull(catalog, "catalog");
        return new NodeCapabilities(catalog::nodeStatusLocal, catalog::nodeStatusStrong);
    }

    /**
     * {@link #require(String, String, Duration, Duration)} e depois {@code action} com a sobra do mesmo prazo: o
     * tempo gasto conferindo a capacidade sai de {@code maxWait}, e a operação inteira nunca passa dele.
     *
     * @param refusingLeaderLimit limite de recusa contínua do líder adotado, ou {@code null} para nenhum
     * @param action              recebe o prazo restante (positivo) da operação, em milissegundos
     * @throws NgrrdClusterException as de {@link #require(String, String, Duration, Duration)}, ou
     *         {@link ErrorCode#TIMEOUT} se o prazo acabou na conferência
     */
    <R> R requireThen(String nodeId, String capability, Duration maxWait, Duration refusingLeaderLimit,
            LongFunction<R> action) {
        Objects.requireNonNull(action, "action");
        long deadline = clock.millis() + Math.max(0L, maxWait.toMillis());
        require(nodeId, capability, maxWait, refusingLeaderLimit);
        long remainingMs = deadline - clock.millis();
        if (remainingMs <= 0) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "prazo esgotado conferindo " + capability
                    + " de " + nodeId);
        }
        return action.apply(remainingMs);
    }

    /**
     * Exige que {@code nodeId} anuncie {@code capability}, esperando no máximo {@code maxWait} por um
     * status que ainda não foi publicado.
     *
     * @throws NgrrdClusterException com {@link ErrorCode#UNSUPPORTED_BY_NODE} se o líder confirmar que o
     *         nó não anuncia a capacidade, ou se não houver status do nó até o fim do prazo; com
     *         {@link ErrorCode#TIMEOUT} se a leitura forte só falhou até o fim do prazo (inclusive a recusa do
     *         líder adotado: sem limite de recusa, ela é relida até o fim do prazo)
     */
    public void require(String nodeId, String capability, Duration maxWait) {
        require(nodeId, capability, maxWait, null);
    }

    /**
     * Como {@link #require(String, String, Duration)}, com um limite para a recusa contínua do líder adotado.
     *
     * @param refusingLeaderLimit recusa contínua da leitura forte que encerra a espera com
     *                            {@link ErrorCode#NO_LEADER} antes do fim do prazo; positivo, ou {@code null}
     *                            para nenhum limite (o comportamento de {@link #require(String, String, Duration)})
     * @throws NgrrdClusterException as de {@link #require(String, String, Duration)}, e
     *         {@link ErrorCode#NO_LEADER} se o líder adotado recusou a leitura forte por {@code refusingLeaderLimit}
     *         seguidos
     */
    void require(String nodeId, String capability, Duration maxWait, Duration refusingLeaderLimit) {
        Evaluation evaluation = evaluate(nodeId, capability, maxWait, refusingLeaderLimit);
        switch (evaluation.support()) {
            case ADVERTISED -> { }
            case REFUSED -> throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE,
                    nodeId + " não anuncia " + capability);
            case UNKNOWN -> {
                if (evaluation.lastFailure() != null) {
                    throw new NgrrdClusterException(ErrorCode.TIMEOUT, "não foi possível ler no líder o status de "
                            + nodeId + " para conferir " + capability + " dentro do prazo", evaluation.lastFailure());
                }
                throw new StatusUnavailableException("status de " + nodeId
                        + " indisponível (nenhum status publicado dentro do prazo); não foi possível confirmar "
                        + capability);
            }
        }
    }

    /**
     * Nenhum status do nó apareceu dentro do prazo da conferência. Tem o mesmo {@link ErrorCode#UNSUPPORTED_BY_NODE} da
     * recusa confirmada, mas é transitória (nó que acabou de subir ou de virar líder): quem ainda tem prazo pode
     * conferir de novo.
     */
    static final class StatusUnavailableException extends NgrrdClusterException {
        private static final long serialVersionUID = 1L;

        private StatusUnavailableException(String message) {
            super(ErrorCode.UNSUPPORTED_BY_NODE, message);
        }
    }

    /** Resultado de uma conferência sem lançar: anunciada, recusada pelo status no líder, ou desconhecida. */
    enum Support {
        /** O status (local ou no líder) anuncia a capacidade. */
        ADVERTISED,
        /** O status no líder confirma que o nó não anuncia a capacidade. */
        REFUSED,
        /** Nenhum status nem no líder, ou a leitura forte só falhou, até o fim do prazo: nada confirmado. */
        UNKNOWN
    }

    /**
     * Como {@link #require(String, String, Duration)}, sem lançar pela falta de status: distingue a recusa confirmada
     * ({@link Support#REFUSED}, status no líder sem a capacidade) do status indisponível ({@link Support#UNKNOWN}).
     * Usado onde "desconhecido" não pode virar recusa (a cerca por escritor no redirecionamento e na reabertura em
     * dono novo, §3.3.4 item 7).
     */
    Support probe(String nodeId, String capability, Duration maxWait) {
        return evaluate(nodeId, capability, maxWait, null).support();
    }

    /**
     * Consulta só local, sem RPC nem espera (D26 da 8.17): {@code reportedAtEpochMs} do status de {@code nodeId} na
     * réplica local quando ele anuncia {@code capability}; {@code -1} quando não anuncia ou quando não há status
     * local. Feita para o caminho de envio do lote, onde nenhuma leitura forte pode acontecer.
     */
    long localAdvertisedAt(String nodeId, String capability) {
        return localStatus.apply(nodeId)
                .filter(status -> status.advertises(capability))
                .map(StorageNodeStatus::reportedAtEpochMs)
                .orElse(-1L);
    }

    /**
     * {@link #localAdvertisedAt} respeitando a suspensão de {@link #suspendLocally}: enquanto o status local de
     * {@code nodeId} for o mesmo (ou anterior) ao visto na suspensão, devolve {@code -1}; um status mais novo
     * encerra a suspensão. Local, sem RPC nem espera.
     */
    long localAdvertisedAtUnlessSuspended(String nodeId, String capability) {
        long reportedAt = localAdvertisedAt(nodeId, capability);
        if (reportedAt < 0) {
            return -1L;
        }
        SuspensionKey key = new SuspensionKey(nodeId, capability);
        Long suspendedAt = suspendedLocally.get(key);
        if (suspendedAt == null) {
            return reportedAt;
        }
        if (reportedAt <= suspendedAt) {
            return -1L;
        }
        suspendedLocally.remove(key, suspendedAt);
        return reportedAt;
    }

    /**
     * Suspende o uso local de {@code capability} em {@code nodeId} até o status local dele passar de
     * {@code seenReportedAt}: o nó respondeu como quem não a honra apesar do status (ex.: voltou para a versão
     * anterior e o status ainda não foi republicado, §6.4). Só cresce: uma suspensão nunca recua.
     */
    void suspendLocally(String nodeId, String capability, long seenReportedAt) {
        suspendedLocally.merge(new SuspensionKey(nodeId, capability), seenReportedAt, Math::max);
    }

    private record SuspensionKey(String nodeId, String capability) { }

    private record Evaluation(Support support, RuntimeException lastFailure) { }

    private Evaluation evaluate(String nodeId, String capability, Duration maxWait, Duration refusingLeaderLimit) {
        if (refusingLeaderLimit != null && (refusingLeaderLimit.isNegative() || refusingLeaderLimit.isZero())) {
            throw new IllegalArgumentException("refusingLeaderLimit deve ser > 0");
        }
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(capability, "capability");
        Objects.requireNonNull(maxWait, "maxWait");
        if (localStatus.apply(nodeId).map(status -> status.advertises(capability)).orElse(false)) {
            return new Evaluation(Support.ADVERTISED, null);
        }
        long deadline = clock.millis() + Math.max(0L, maxWait.toMillis());
        Duration backoff = INITIAL_BACKOFF;
        RuntimeException lastFailure;
        long refusingSince = NOT_REFUSING;
        for (;;) {
            lastFailure = null;
            StorageNodeStatus strong = null;
            long attemptStartedAt = clock.millis();
            try {
                strong = strongStatus.apply(nodeId).orElse(null);
                refusingSince = NOT_REFUSING;
            } catch (RuntimeException e) {
                if (e instanceof NgrrdClusterException clusterFailure) {
                    if (!TransportRetry.isTransportFailure(clusterFailure)) {
                        throw clusterFailure;
                    }
                    refusingSince = NOT_REFUSING;
                } else if (refusingSince == NOT_REFUSING) {
                    // Conta desde o início da leitura recusada: o tempo dentro dela também é de recusa.
                    refusingSince = attemptStartedAt;
                }
                lastFailure = e;
            }
            if (strong != null) {
                return new Evaluation(strong.advertises(capability) ? Support.ADVERTISED : Support.REFUSED, null);
            }
            if (refusingLeaderLimit != null && refusingSince != NOT_REFUSING
                    && clock.millis() - refusingSince >= refusingLeaderLimit.toMillis()) {
                throw new NgrrdClusterException(ErrorCode.NO_LEADER, "o líder adotado por este nó recusa a leitura"
                        + " forte do status de " + nodeId + " há " + (clock.millis() - refusingSince) + " ms (limite "
                        + refusingLeaderLimit.toMillis() + " ms) ao conferir " + capability + ": a semente usada pode"
                        + " ainda não reconhecer o líder do cluster; conecte de novo com outra --seed (um storage já"
                        + " estável) ou aguarde a eleição terminar", lastFailure);
            }
            long remainingMs = deadline - clock.millis();
            if (remainingMs <= 0) {
                return new Evaluation(Support.UNKNOWN, lastFailure);
            }
            sleeper.accept(backoff.toMillis() > remainingMs ? Duration.ofMillis(remainingMs) : backoff);
            backoff = backoff.multipliedBy(2).compareTo(MAX_BACKOFF) > 0 ? MAX_BACKOFF : backoff.multipliedBy(2);
        }
    }
}
