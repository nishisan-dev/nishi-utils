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

import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;

import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.LongAdder;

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
    OperationDeadline extendableReopen(Clock clock, Duration baseTimeout) {
        long startedAtMs = clock.millis();
        return new OperationDeadline(clock, startedAtMs, startedAtMs + baseTimeout.toMillis(), this, true);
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

    /** Operações cujo prazo foi estendido por manutenção, desde a conexão ({@code maintenance.extendedOperations}). */
    long extendedOperations() {
        return extendedOperations.sum();
    }

    void recordExtended() {
        extendedOperations.increment();
    }
}
