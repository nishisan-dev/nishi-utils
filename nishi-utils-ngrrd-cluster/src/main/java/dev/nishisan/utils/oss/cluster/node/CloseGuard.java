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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;

/**
 * Garante um único fechamento por vez de um nó. A segunda chamada, vinda de outra thread, espera a primeira terminar: se
 * seguisse em frente, fecharia journal, volume e rede enquanto a primeira ainda espera quem grava neles. A chamada feita de
 * dentro do próprio fechamento, na mesma thread, volta na hora.
 *
 * <p>A espera tem limite por causa de quem chama {@code close()} de um callback que segura um lock de que o fechamento
 * precisa, como o de troca de liderança do NGrid: sem limite, as duas threads travariam uma na outra. Vencido o limite, a
 * segunda chamada volta sem fechar nada e <strong>o nó pode ainda estar aberto</strong>; sai um log {@code SEVERE}, sem
 * exceção. Isso também pode acontecer sem trava nenhuma: o limite passa da soma nominal das etapas, cerca de 80 s, mas ela
 * não inclui o fechamento das séries (uma com o {@code force} preso pode custar 40 s, e elas fecham em sequência) nem o do
 * NGrid.</p>
 *
 * <p>A interrupção da thread que fecha é guardada, com aviso, antes de cada etapa e só devolvida no fim. A que chega no meio
 * de uma etapa não encurta as esperas por prazo comum ({@link CloseBudget}), pela publicação de status nem pelo último
 * commit de vínculos, mas ainda pode encurtar as do serviço de geometria, do checkpoint local, do rebalanceador, do
 * repositório de definições, do pool de force e do NGrid, e falhar uma gravação feita na própria thread que fecha.</p>
 */
final class CloseGuard {
    private static final Logger LOGGER = Logger.getLogger(CloseGuard.class.getName());
    /** Acima da soma nominal das etapas de um nó com tudo preso (cerca de 80 s), mas não de todo fechamento: ver a classe. */
    private static final Duration CONCURRENT_WAIT = Duration.ofMinutes(2);

    private final ReentrantLock lock = new ReentrantLock();
    private final Duration concurrentWait;
    /** Só sob o lock. */
    private boolean finished;
    /** Se a thread que fecha foi interrompida antes ou durante o fechamento. Só sob o lock. */
    private boolean interrupted;

    CloseGuard() {
        this(CONCURRENT_WAIT);
    }

    CloseGuard(Duration concurrentWait) {
        this.concurrentWait = Objects.requireNonNull(concurrentWait, "concurrentWait");
    }

    /**
     * Roda {@code shutdown} se nenhum fechamento terminou antes. Um que saiu com exceção não conta como terminado: a
     * chamada seguinte tenta de novo. O do nó não propaga a falha de uma etapa, então conta como terminado e a etapa não é
     * refeita.
     */
    void run(Runnable shutdown) {
        if (lock.isHeldByCurrentThread()) {
            return;
        }
        if (!acquire()) {
            LOGGER.severe("Fechamento iniciado por outra thread não terminou em " + concurrentWait.toSeconds()
                    + " s; esta chamada volta sem fechar nada, e o nó pode ainda estar aberto e gravando em disco");
            return;
        }
        try {
            if (!finished) {
                holdInterrupt();
                shutdown.run();
                finished = true;
            }
        } finally {
            boolean restore = interrupted;
            interrupted = false;
            lock.unlock();
            if (restore) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Guarda e limpa a interrupção pendente da thread que fecha, para a próxima etapa não herdá-la; {@link #run} a devolve
     * na saída, qualquer que seja. Só de dentro do fechamento.
     */
    void holdInterrupt() {
        if (Thread.interrupted()) {
            if (!interrupted) {
                LOGGER.warning("Thread do fechamento interrompida: o fechamento segue dentro dos próprios prazos e a "
                        + "interrupção é devolvida no fim");
            }
            interrupted = true;
        }
    }

    /** Espera a vez até o limite. Uma interrupção não encurta a espera; a flag volta ligada na saída. */
    private boolean acquire() {
        long deadline = System.nanoTime() + concurrentWait.toNanos();
        boolean restore = false;
        try {
            while (true) {
                try {
                    return lock.tryLock(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    restore = true;
                }
            }
        } finally {
            if (restore) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
