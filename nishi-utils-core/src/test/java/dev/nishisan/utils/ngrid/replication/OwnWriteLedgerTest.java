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
import static org.junit.jupiter.api.Assertions.assertTrue;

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

    /** A conferência de divergência pede de novo a última operação, com um lote normal ainda sem retorno. */
    @Test
    void pedidoDeConferenciaNaoDesfazOReporteNemOLotePendente() {
        ledger.batchServed(FOLLOWER, TOPIC, 1, 6);
        ledger.fetchReceived(FOLLOWER, TOPIC, 7);
        ledger.batchServed(FOLLOWER, TOPIC, 7, 9);
        ledger.fetchReceived(FOLLOWER, TOPIC, 4);
        ledger.fetchReceived(FOLLOWER, TOPIC, 10);

        assertAtRisk("10..10", 9L);
    }

    @Test
    void reporteDeOutroNoNaoValePelaOrigemDaCopia() {
        ledger.batchServed(OTHER, TOPIC, 1, 10);
        ledger.fetchReceived(OTHER, TOPIC, 11);

        assertAtRisk("1..10", -1L);
    }

    /** O seguidor já tinha pedido a partir de 5: o que havia abaixo pode ter vindo de outro líder. */
    @Test
    void confirmacaoNaoAlcancaOQueFoiProduzidoAntesDoLoteServido() {
        ledger.batchServed(FOLLOWER, TOPIC, 5, 10);
        ledger.fetchReceived(FOLLOWER, TOPIC, 11);

        assertAtRisk("1..4", 10L);
    }

    @Test
    void copiaServidaSoEConfirmadaPeloPedidoLogoDepoisDoRotulo() {
        ledger.snapshotServed(FOLLOWER, TOPIC, 6);
        ledger.fetchReceived(FOLLOWER, TOPIC, 3);

        assertAtRisk("1..10", -1L);
    }

    @Test
    void rotuloDeCopiaNaoAtravessaOMandato() {
        ledger.snapshotServed(FOLLOWER, TOPIC, 6);
        ledger.termStarted();
        ledger.fetchReceived(FOLLOWER, TOPIC, 7);

        assertAtRisk("1..10", -1L);
    }

    /** Com faixas demais o teto junta as mais antigas: conta a mais, mas não esquece nenhuma. */
    @Test
    void excessoDeFaixasNaoTiraEscritaDoTeto() {
        for (long sequence = 12; sequence <= 612; sequence += 2) {
            ledger.produced(TOPIC, sequence);
        }

        SequenceRanges sequences = ledger.replacedBySnapshotOf(FOLLOWER, TOPIC).sequences();

        assertTrue(sequences.count() >= 10 + 301, () -> "faltou escrita no teto: " + sequences.count());
        assertTrue(sequences.toString().startsWith("1.."), sequences::toString);
        assertEquals(612L, sequences.last());
    }

    /** O cursor coincide, mas o seguidor pode ter avançado com outro líder enquanto não falava com este nó. */
    @Test
    void seguidorInterrompidoNaoConfirmaOLotePendente() {
        ledger.batchServed(FOLLOWER, TOPIC, 1, 6);
        ledger.fetchReceived(FOLLOWER, TOPIC, 7);
        ledger.batchServed(FOLLOWER, TOPIC, 7, 10);
        ledger.followerInterrupted(OTHER);
        ledger.followerInterrupted(FOLLOWER);
        ledger.fetchReceived(FOLLOWER, TOPIC, 11);

        assertAtRisk("7..10", 6L);
    }

    @Test
    void interrupcaoDeOutroSeguidorNaoApagaOPendente() {
        ledger.batchServed(FOLLOWER, TOPIC, 1, 10);
        ledger.followerInterrupted(OTHER);
        ledger.fetchReceived(FOLLOWER, TOPIC, 11);

        assertAtRisk("", 10L);
    }

    @Test
    void devolucaoSoEsqueceAteACopiaEntregue() {
        ledger.batchServed(FOLLOWER, TOPIC, 1, 10);
        ledger.fetchReceived(FOLLOWER, TOPIC, 11);
        ledger.handedOver(TOPIC, 8);

        assertAtRisk("9..10", 8L);
    }

    private void assertAtRisk(String sequences, long reportedUpTo) {
        OwnWriteLedger.AtRisk atRisk = ledger.replacedBySnapshotOf(FOLLOWER, TOPIC);
        assertEquals(sequences, atRisk.sequences().toString());
        assertEquals(reportedUpTo, atRisk.sourceReportedUpTo());
        assertEquals("", ledger.replacedBySnapshotOf(FOLLOWER, TOPIC).sequences().toString(), "conta uma vez só");
    }
}
