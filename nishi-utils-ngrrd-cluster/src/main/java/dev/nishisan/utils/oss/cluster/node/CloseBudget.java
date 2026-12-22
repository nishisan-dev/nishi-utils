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

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * Prazo comum das esperas de fechamento dos componentes de um nó cujas threads gravam em disco e por isso não são
 * interrompidas ({@link StagedClose}). Cada componente espera no máximo o próprio limite e o que resta daqui; só o tempo
 * gasto nessas esperas é descontado, não o das outras etapas do fechamento. Assim, muitos componentes presos ao mesmo tempo
 * não somam os limites de todos. Usado por uma thread só, a do fechamento.
 */
public final class CloseBudget {
    private long remainingNanos;

    public CloseBudget(Duration total) {
        this.remainingNanos = Objects.requireNonNull(total, "total").toNanos();
    }

    /**
     * Espera {@code executor}, já encerrado com {@code shutdown()}, terminar o que está em curso. Vencido o prazo, deixa um
     * WARNING e volta: as threads seguem sem interrupção. Prazo esgotado ainda confere se o executor já terminou. Uma
     * interrupção de quem espera não encurta a espera, que protege uma gravação em curso; a flag volta ligada na saída.
     *
     * @param limit teto deste componente
     * @param what  o que não parou, para o log
     */
    public void await(ExecutorService executor, Duration limit, Logger logger, String what) {
        long startedAt = System.nanoTime();
        long allowed = Math.min(limit.toNanos(), remainingNanos);
        boolean interrupted = false;
        try {
            boolean terminated;
            while (true) {
                try {
                    terminated = executor.awaitTermination(allowed - (System.nanoTime() - startedAt),
                            TimeUnit.NANOSECONDS);
                    break;
                } catch (InterruptedException e) {
                    if (!interrupted) {
                        logger.warning(what + ": espera do fechamento interrompida; segue até o prazo");
                    }
                    interrupted = true;
                }
            }
            if (!terminated) {
                String waited = allowed > 0L ? "não parou em " + TimeUnit.NANOSECONDS.toMillis(allowed)
                        + " ms de fechamento" : "ainda em curso, com o prazo comum do fechamento já esgotado pelos anteriores";
                logger.warning(what + ": " + waited
                        + "; segue sem interrupção: a etapa em curso termina e a próxima checagem a encerra");
            }
        } finally {
            remainingNanos = Math.max(0L, remainingNanos - (System.nanoTime() - startedAt));
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
