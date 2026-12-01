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

import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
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

    /**
     * @param view               fonte da manutenção dos nós
     * @param maintenanceTimeout prazo de {@code checkpoint}/{@code flush}/{@code open} com o dono em manutenção
     */
    ClientMaintenance(NodeMaintenanceView view, Duration maintenanceTimeout) {
        this.view = Objects.requireNonNull(view, "view");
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
        return new OperationDeadline(clock, startedAtMs, startedAtMs + baseTimeout.toMillis(), this);
    }

    /** Operações cujo prazo foi estendido por manutenção, desde a conexão ({@code maintenance.extendedOperations}). */
    long extendedOperations() {
        return extendedOperations.sum();
    }

    void recordExtended() {
        extendedOperations.increment();
    }
}
