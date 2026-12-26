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
package dev.nishisan.utils.ngrid.replication;

import dev.nishisan.utils.ngrid.common.NodeId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** O que vale como reporte de um seguidor sobre as escritas deste nó. */
class OwnWriteLedgerTest {

    private static final String TOPIC = "map:orders";
    private static final NodeId FOLLOWER = NodeId.of("follower");
    private static final NodeId OTHER = NodeId.of("other");

    private final OwnWriteLedger ledger = new OwnWriteLedger();

    @BeforeEach
    void produceTen() {
        for (long sequence = 1; sequence <= 10; sequence++) {
            ledger.produced(TOPIC, sequence);
        }
    }

    @Test
    void loteServidoSemNovoPedidoNaoProvaNada() {
        ledger.batchServed(FOLLOWER, TOPIC, 1, 10);

        assertAtRisk("1..10", -1L);
    }

    @Test
    void pedidoNoMeioDoLoteProvaSoOComeco() {
        ledger.batchServed(FOLLOWER, TOPIC, 1, 10);
        ledger.fetchReceived(FOLLOWER, TOPIC, 5);

        assertAtRisk("5..10", 4L);
    }

    /** Cursor acima do servido é de outra linhagem, que pode ter reocupado as mesmas sequências. */
    @Test
    void cursorAlemDoServidoNaoProvaNada() {
        ledger.batchServed(FOLLOWER, TOPIC, 1, 6);
        ledger.fetchReceived(FOLLOWER, TOPIC, 9);

        assertAtRisk("1..10", -1L);
    }

    /** O host do seguidor caiu e perdeu a cauda do relay: ele volta pedindo de novo o que já tinha dito ter. */
    @Test
    void seguidorQueVoltaAtrasTemOReporteCortado() {
        ledger.batchServed(FOLLOWER, TOPIC, 1, 10);
        ledger.fetchReceived(FOLLOWER, TOPIC, 11);
        ledger.fetchReceived(FOLLOWER, TOPIC, 7);

        assertAtRisk("7..10", 6L);
    }

    @Test
    void reporteDeOutroNoNaoValePelaOrigemDaCopia() {
        ledger.batchServed(OTHER, TOPIC, 1, 10);
        ledger.fetchReceived(OTHER, TOPIC, 11);

        assertAtRisk("1..10", -1L);
    }

    private void assertAtRisk(String sequences, long reportedUpTo) {
        OwnWriteLedger.AtRisk atRisk = ledger.replacedBySnapshotOf(FOLLOWER, TOPIC);
        assertEquals(sequences, atRisk.sequences().toString());
        assertEquals(reportedUpTo, atRisk.sourceReportedUpTo());
        assertEquals("", ledger.replacedBySnapshotOf(FOLLOWER, TOPIC).sequences().toString(), "conta uma vez só");
    }
}
