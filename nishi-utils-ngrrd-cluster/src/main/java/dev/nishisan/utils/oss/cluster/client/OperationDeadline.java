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
import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;

import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Prazo único de uma operação síncrona do handle, compartilhado pela espera das escritas ({@code awaitBarriers} de
 * {@link WriteDispatcher#flushGenerationSync}) e pelos RPCs dela ({@code OperationRetry} de
 * {@link RemoteSeriesHandle}).
 *
 * <p>Um prazo <em>fixo</em> nunca muda. Um prazo <em>estensível</em> ({@link ClientMaintenance#extendable}) confere,
 * a cada consulta, se o nó em questão está em manutenção; na primeira vez que estiver, o prazo passa a ser
 * {@code início + max(retryTimeout, maintenanceTimeout)} e fica assim até o fim da operação (pegajoso): um
 * {@code checkpoint} que esperou a manutenção não estoura {@code TIMEOUT} logo depois do {@code maintenance --off}.
 * O estouro de um prazo estendido é {@code TIMEOUT} com a mensagem de manutenção (D12).</p>
 *
 * <p>Um prazo de <em>reabertura</em> ({@link ClientMaintenance#extendableReopen}) só se estende se conseguir a vaga
 * de reabertura do nó em manutenção ({@link ClientMaintenance#tryAcquireReopenSlot}). Sem a vaga, a reabertura vira
 * uma <em>tentativa única</em> ({@link #singleAttempt()}) se o portão do dono a liberar
 * ({@link ClientMaintenance#tryAcquireAttempt}): um OPEN sem extensão e sem laço de retentativa, limitado a
 * {@code requestTimeout}. Sem vaga e sem tentativa liberada, a consulta lança {@link ReopenDeferredException} antes de
 * qualquer RPC, e o dispatcher adia a série com as escritas retidas. A vaga e a tentativa são devolvidas por
 * {@link #releaseReopenSlot()} e {@link #finishAttempt} no fim da reabertura.</p>
 *
 * <p>Não é thread-safe: pertence à thread que executa a operação.</p>
 */
final class OperationDeadline {

    private final Clock clock;
    private final long startedAtMs;
    private final long baseDeadlineMs;
    /** {@code null} num prazo fixo. */
    private final ClientMaintenance maintenance;
    /** Prazo de reabertura: só estende com a vaga do nó em manutenção. */
    private final boolean reopenSlotGated;
    /** Nó cuja vaga de reabertura este prazo segura; {@code null} sem vaga. */
    private String reopenSlotNode;
    /** Teto da tentativa única de reabertura sem vaga ({@code requestTimeout}). */
    private final long singleAttemptBudgetMs;
    /** Nó da tentativa única liberada pelo portão; {@code null} fora desse modo. */
    private String attemptNode;
    private MaintenanceInfo attemptInfo;
    private ClientMaintenance.AttemptKind attemptKind;
    /** Prazo da tentativa única: {@code min(prazo base, decisão + requestTimeout)}. */
    private long attemptDeadlineMs;
    /** Nó em manutenção que estendeu o prazo; {@code null} enquanto não estendido. */
    private String maintenanceNode;
    private MaintenanceInfo maintenanceInfo;
    private long extendedDeadlineMs;

    OperationDeadline(Clock clock, long startedAtMs, long baseDeadlineMs, ClientMaintenance maintenance,
            boolean reopenSlotGated) {
        this(clock, startedAtMs, baseDeadlineMs, maintenance, reopenSlotGated, 0L);
    }

    OperationDeadline(Clock clock, long startedAtMs, long baseDeadlineMs, ClientMaintenance maintenance,
            boolean reopenSlotGated, long singleAttemptBudgetMs) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.startedAtMs = startedAtMs;
        this.baseDeadlineMs = baseDeadlineMs;
        this.maintenance = maintenance;
        this.reopenSlotGated = reopenSlotGated;
        this.singleAttemptBudgetMs = singleAttemptBudgetMs;
    }

    /** Prazo fixo em {@code deadlineMs} (no relógio {@code clock}), nunca estendido. */
    static OperationDeadline fixed(Clock clock, long deadlineMs) {
        return new OperationDeadline(clock, clock.millis(), deadlineMs, null, false);
    }

    /**
     * Instante-limite da operação, no relógio dela, depois de conferir se {@code nodeId} está em manutenção
     * ({@code null} não confere nada).
     *
     * @throws ReopenDeferredException num prazo de reabertura, se {@code nodeId} está em manutenção, não há vaga para
     *                                 estender e o portão do dono não libera tentativa agora
     */
    long deadlineMs(String nodeId) {
        if (attemptNode != null) {
            return attemptDeadlineMs;
        }
        if (maintenance != null && maintenanceNode == null && nodeId != null) {
            Optional<MaintenanceInfo> info = maintenance.view().maintenance(nodeId);
            if (info.isPresent()) {
                if (reopenSlotGated) {
                    if (!maintenance.tryAcquireReopenSlot(nodeId)) {
                        ClientMaintenance.AttemptKind kind = maintenance.tryAcquireAttempt(nodeId, clock.millis());
                        if (kind == ClientMaintenance.AttemptKind.DENIED) {
                            throw new ReopenDeferredException(nodeId, info.get());
                        }
                        attemptNode = nodeId;
                        attemptInfo = info.get();
                        attemptKind = kind;
                        attemptDeadlineMs = Math.min(baseDeadlineMs, clock.millis() + singleAttemptBudgetMs);
                        return attemptDeadlineMs;
                    }
                    reopenSlotNode = nodeId;
                }
                maintenanceNode = nodeId;
                maintenanceInfo = info.get();
                extendedDeadlineMs = startedAtMs + Math.max(baseDeadlineMs - startedAtMs,
                        maintenance.maintenanceTimeout().toMillis());
                maintenance.recordExtended();
            }
        }
        return maintenanceNode != null ? extendedDeadlineMs : baseDeadlineMs;
    }

    /** Milissegundos até {@link #deadlineMs(String)}; zero ou negativo = esgotado. */
    long remainingMs(String nodeId) {
        return deadlineMs(nodeId) - clock.millis();
    }

    /** {@code true} depois que a operação observou um nó em manutenção (pegajoso). */
    boolean extended() {
        return maintenanceNode != null;
    }

    /**
     * {@code true} se esta reabertura é a tentativa única sem vaga: um OPEN, sem extensão e sem laço de retentativa,
     * até {@code requestTimeout}.
     */
    boolean singleAttempt() {
        return attemptNode != null;
    }

    /** Nó da tentativa única ({@code null} fora desse modo). */
    String attemptNode() {
        return attemptNode;
    }

    /** Manutenção vista na decisão da tentativa única. */
    MaintenanceInfo attemptMaintenance() {
        return attemptInfo;
    }

    /**
     * Devolve ao portão do dono a tentativa única com o desfecho dela ({@code ok}): sucesso libera as próximas
     * reaberturas do dono; falha avança o backoff dele por {@code retryPolicy}. Idempotente.
     */
    void finishAttempt(boolean ok, RetryPolicy retryPolicy) {
        if (attemptNode != null && attemptKind != null) {
            maintenance.finishAttempt(attemptNode, attemptKind, ok, clock.millis(), retryPolicy);
            attemptKind = null;
        }
    }

    /** Devolve a vaga de reabertura, se este prazo segura uma. Idempotente. */
    void releaseReopenSlot() {
        if (reopenSlotNode != null) {
            maintenance.releaseReopenSlot(reopenSlotNode);
            reopenSlotNode = null;
        }
    }

    /**
     * Vista da espera das escritas ({@link WriteBuffer#flushGenerationSync(String, String, String,
     * WriteBuffer.BarrierDeadline)}) medida em base monotônica: na primeira consulta ela ancora o restante do prazo
     * (no relógio da operação) em {@link System#nanoTime()}, e a partir daí conta pelo relógio monotônico. Uma extensão
     * por manutenção durante a espera soma ao restante a diferença entre o prazo novo e o da âncora.
     */
    WriteBuffer.BarrierDeadline barrier() {
        return new WriteBuffer.BarrierDeadline() {
            private boolean anchored;
            private long anchorNanos;
            private long anchorDeadlineMs;
            private long anchorRemainingMs;

            @Override
            public long remainingNanos(String routeOwner) {
                long deadline = deadlineMs(routeOwner);
                if (!anchored) {
                    anchored = true;
                    anchorNanos = System.nanoTime();
                    anchorDeadlineMs = deadline;
                    anchorRemainingMs = deadline - clock.millis();
                    return TimeUnit.MILLISECONDS.toNanos(anchorRemainingMs);
                }
                long budgetMs = anchorRemainingMs + (deadline - anchorDeadlineMs);
                return TimeUnit.MILLISECONDS.toNanos(budgetMs) - (System.nanoTime() - anchorNanos);
            }

            @Override
            public NgrrdClusterException expired() {
                return barrierTimeout();
            }
        };
    }

    /**
     * Reabertura adiada: o nó está em manutenção e outra reabertura já espera por ele. Não é falha da série; o
     * dispatcher mantém as escritas e tenta de novo depois.
     */
    static final class ReopenDeferredException extends NgrrdClusterException {
        private static final long serialVersionUID = 1L;

        private final String nodeId;
        private final transient MaintenanceInfo maintenance;

        ReopenDeferredException(String nodeId, MaintenanceInfo maintenance) {
            super(ErrorCode.TIMEOUT, "reabertura adiada: o nó " + nodeId + " está em manutenção e não há vaga para"
                    + " estender a reabertura");
            this.nodeId = nodeId;
            this.maintenance = maintenance;
        }

        /** Nó em manutenção que adiou a reabertura. */
        String nodeId() {
            return nodeId;
        }

        /** Manutenção vista no adiamento. */
        MaintenanceInfo maintenance() {
            return maintenance;
        }
    }

    /** Estouro de um prazo estendido (D12): {@code TIMEOUT} com o nó, o início da manutenção e o prazo. */
    NgrrdClusterException maintenanceTimeout(Throwable cause) {
        return maintenance.timeoutException(maintenanceNode, maintenanceInfo, cause);
    }

    /** Estouro da espera das escritas: a mensagem de manutenção se estendido, senão o prazo original. */
    NgrrdClusterException barrierTimeout() {
        if (extended()) {
            return maintenanceTimeout(null);
        }
        return new NgrrdClusterException(ErrorCode.TIMEOUT, "escritas anteriores ao flush não confirmadas dentro de "
                + Duration.ofMillis(Math.max(0L, baseDeadlineMs - startedAtMs)));
    }
}
