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
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.logging.Logger;

/**
 * Avisa, no log do líder, que a criação de séries está parada no cluster (8.16.0): o mapa {@code ngrrd.nodes} dele está
 * vazio e a trava de catch-up está fechada, ou seja, outro nó tem registros que ele não tem. Sem candidato a dono,
 * nenhuma série é criada, e os relatórios que encheriam o mapa são recusados pela mesma trava.
 *
 * <p>Com a trava fechada e o mapa preenchido nada é avisado aqui: a criação pode seguir, e as recusas já saem com o
 * mesmo marcador em {@link AdminRequestHandler}. Com o mapa vazio e a trava aberta (cluster novo), o primeiro relatório
 * resolve.</p>
 *
 * <p>Consultado a cada tick do {@link NodeStatusReporter}, sem depender de um pedido chegar. Não é thread-safe: só a
 * thread do tick o usa.</p>
 */
final class EmptyNodesMapWarning {

    /** Marcador comum às recusas por catch-up e a este aviso. */
    static final String MARKER = "NGRRD_NODES_CATCHUP_PENDING";
    /**
     * Tolerância antes do primeiro aviso, contada da primeira verificação que vê o problema. Cobre a subida (janela de
     * descoberta de 3 s), a eleição, o dreno do relay e a cessão de um líder recém-eleito a um nó à frente, que levam
     * alguns segundos; é o mesmo prazo com que o NGrid passa a tratar uma sincronização como parada.
     */
    static final Duration TOLERANCE = Duration.ofSeconds(15);
    static final Duration LOG_INTERVAL = Duration.ofSeconds(60);

    private static final Logger LOGGER = Logger.getLogger(EmptyNodesMapWarning.class.getName());

    private final String nodeId;
    private final BooleanSupplier leader;
    private final BooleanSupplier nodesCaughtUp;
    private final BooleanSupplier nodesMapEmpty;
    private final LongSupplier nanoTime;
    private boolean blocked;
    private long blockedSinceNanos;
    /** Se este episódio já foi avisado; só então a volta ao normal é registrada. */
    private boolean warned;
    private boolean everWarned;
    private long lastWarningNanos;

    EmptyNodesMapWarning(String nodeId, BooleanSupplier leader, BooleanSupplier nodesCaughtUp,
            BooleanSupplier nodesMapEmpty, LongSupplier nanoTime) {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.leader = Objects.requireNonNull(leader, "leader");
        this.nodesCaughtUp = Objects.requireNonNull(nodesCaughtUp, "nodesCaughtUp");
        this.nodesMapEmpty = Objects.requireNonNull(nodesMapEmpty, "nodesMapEmpty");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
    }

    void check() {
        long now = nanoTime.getAsLong();
        String recovery = !leader.getAsBoolean() ? "nao-lider"
                : !nodesMapEmpty.getAsBoolean() ? "mapa-preenchido"
                : nodesCaughtUp.getAsBoolean() ? "em-dia" : null;
        if (recovery != null) {
            if (warned) {
                LOGGER.info(MARKER + " fim=" + recovery + " nodeId=" + nodeId + " paradoMs=" + blockedMs(now));
            }
            blocked = false;
            warned = false;
            return;
        }
        if (!blocked) {
            blocked = true;
            blockedSinceNanos = now;
        }
        if (now - blockedSinceNanos < TOLERANCE.toNanos()
                || (everWarned && now - lastWarningNanos < LOG_INTERVAL.toNanos())) {
            return;
        }
        warned = true;
        everWarned = true;
        lastWarningNanos = now;
        LOGGER.warning(MARKER + " criacao=parada lider=" + nodeId + " paradoMs=" + blockedMs(now)
                + ": a criação de séries está parada em todo o cluster, porque o mapa ngrrd.nodes deste líder está vazio"
                + " e atrás do de outro nó. Se não normalizar sozinho, pare este líder de forma graciosa (SIGTERM), para"
                + " um nó com o mapa assumir, e suba-o de novo depois. Antes, siga as conferências de \"Limitações e"
                + " acompanhamentos conhecidos\" no guia de operação");
    }

    private long blockedMs(long now) {
        return TimeUnit.NANOSECONDS.toMillis(now - blockedSinceNanos);
    }
}
