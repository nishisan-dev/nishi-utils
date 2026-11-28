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

import dev.nishisan.utils.oss.cluster.protocol.WriterEpochConfig;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochLineage;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReadRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochRegister;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply.Outcome;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochResetRequest;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.accept;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.config;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.form;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.lineage;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.members;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.prepare;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.promise;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.read;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.reset;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.sync;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tabela de regras do nó (8.16.0, desenho T14 rev. 2.2, §3) como especificação executável: um teste por linha
 * (R1–R7) e por recusa, na ordem da tabela. Cada recusa também confere que o registrador não mudou.
 */
class WriterEpochStateTest {

    private static final WriterEpochLineage L1 = lineage(100);
    private static final WriterEpochLineage L2 = lineage(200);

    private final WriterEpochNodes nodes = new WriterEpochNodes();

    /** Três nós formados em {@code L1} (slot 1 comprometido, teto 100). */
    private WriterEpochState[] formed() {
        WriterEpochState a = nodes.blank("A", 0);
        WriterEpochState b = nodes.blank("B", 0);
        WriterEpochState c = nodes.blank("C", 0);
        form(L1, a, b, c);
        return new WriterEpochState[] {a, b, c};
    }

    /** Aplica {@code reply} e confere a recusa {@code expected} sem mudança de estado. */
    private static void assertRefused(Outcome expected, WriterEpochState node, java.util.function.Supplier<WriterEpochReply> call) {
        WriterEpochRegister before = node.register();
        WriterEpochReply reply = call.get();
        assertEquals(expected, reply.outcome(), String.valueOf(reply));
        assertSame(before, node.register(), "recusa não muda o registrador");
        if (expected != Outcome.FAILED) {
            assertEquals(before, reply.register(), "recusa leva o registrador inteiro");
        }
    }

    // ------------------------------------------------------------------------------------------------ R1

    @Nested
    class R1Read {
        @Test
        void outraLinhagemDaForeign() {
            WriterEpochState a = formed()[0];
            assertRefused(Outcome.FOREIGN, a, () -> read(a, L2, 1));
        }

        @Test
        void slotPosteriorDaNewer() {
            WriterEpochState a = formed()[0];
            assertRefused(Outcome.NEWER, a, () -> read(a, L1, 0));
            assertRefused(Outcome.NEWER, a, () -> a.read(WriterEpochReadRequest.ANY));
        }

        @Test
        void mesmaLinhagemESlotDaOkENoBlankNuncaDaForeign() {
            WriterEpochState a = formed()[0];
            assertRefused(Outcome.OK, a, () -> read(a, L1, 1));
            WriterEpochState blank = nodes.blank("Z", 7);
            assertRefused(Outcome.OK, blank, () -> read(blank, L2, 3));
            assertRefused(Outcome.OK, blank, () -> blank.read(WriterEpochReadRequest.ANY));
        }
    }

    // ------------------------------------------------------------------------------------------------ R2

    @Nested
    class R2Promise {
        @Test
        void aceitaEmUsableComInicioAcimaDoTetoEGravaOFim() {
            WriterEpochState a = formed()[0];
            WriterEpochReply reply = promise(a, L1, 1, 101, 105);
            assertEquals(Outcome.ACCEPTED, reply.outcome());
            assertEquals(105, reply.ceiling());
            assertEquals(105, a.ceiling());
        }

        @Test
        void outraLinhagemDaForeign() {
            WriterEpochState a = formed()[0];
            assertRefused(Outcome.FOREIGN, a, () -> promise(a, L2, 1, 500, 501));
        }

        @Test
        void slotAnteriorAoDoNoDaNewer() {
            WriterEpochState[] n = formed();
            WriterEpochConfig c2 = bump(n, members("A", inc(n[0]), "B", inc(n[1])), 150);
            sync(n[0], c2, 150);
            assertRefused(Outcome.NEWER, n[0], () -> promise(n[0], L1, 1, 500, 501));
        }

        @Test
        void naoComprometidoOuSlotMenorDaStale() {
            WriterEpochState[] n = formed();
            // B aceitou o slot 2 (não comprometido): não é utilizável em 2 nem em 1.
            WriterEpochConfig c2 = config(L1, 2, 150, members("A", inc(n[0]), "B", inc(n[1])),
                    n[0].register().voters());
            assertEquals(Outcome.PROMISED, prepare(n[1], L1, 2, 150, 0).outcome());
            assertEquals(Outcome.ACCEPTED, accept(n[1], c2).outcome());
            assertRefused(Outcome.STALE, n[1], () -> promise(n[1], L1, 2, 500, 501));
            // A comprometido em 1 recebe PROMISE do slot 2: slot do nó menor.
            assertRefused(Outcome.STALE, n[0], () -> promise(n[0], L1, 2, 500, 501));
            // Nó blank: nunca utilizável.
            WriterEpochState blank = nodes.blank("Z", 0);
            assertRefused(Outcome.STALE, blank, () -> promise(blank, L1, 1, 500, 501));
        }

        @Test
        void inicioIgualAoTetoDaRejected() {
            WriterEpochState a = formed()[0];
            assertRefused(Outcome.REJECTED, a, () -> promise(a, L1, 1, 100, 120));
            assertEquals(100, promise(formed()[1], L1, 1, 100, 120).ceiling());
        }

        @Test
        void falhaDeGravacaoDaFailedPegajoso() {
            WriterEpochState[] n = formed();
            AtomicInteger writes = new AtomicInteger();
            WriterEpochState failing = new WriterEpochState("A", n[0].register(), register -> {
                writes.incrementAndGet();
                throw new IOException("disco");
            }, () -> 99L, null, false);
            assertEquals(Outcome.FAILED, promise(failing, L1, 1, 101, 101).outcome());
            assertTrue(failing.failed());
            assertEquals(Outcome.FAILED, read(failing, L1, 1).outcome(), "FAILED continua até reiniciar");
            assertEquals(Outcome.FAILED, promise(failing, L1, 1, 200, 200).outcome());
            assertEquals(1, writes.get(), "depois da falha, nenhuma gravação nova");
            assertEquals(100, failing.ceiling(), "o registrador publicado não muda sem fsync");
        }
    }

    // ------------------------------------------------------------------------------------------------ R3

    @Nested
    class R3Prepare {
        @Test
        void aceitaSemValorAceitoESobeOTeto() {
            WriterEpochState[] n = formed();
            WriterEpochReply reply = prepare(n[0], L1, 2, 150, 0);
            assertEquals(Outcome.PROMISED, reply.outcome());
            assertEquals(150, n[0].ceiling());
            assertEquals(1, reply.register().mv(), "sem valor aceito no slot 2");
        }

        @Test
        void aceitaComValorAceitoEODevolve() {
            WriterEpochState[] n = formed();
            WriterEpochConfig c2 = config(L1, 2, 150, members("A", inc(n[0]), "B", inc(n[1])),
                    n[0].register().voters());
            prepare(n[0], L1, 2, 150, 0);
            accept(n[0], c2);
            WriterEpochReply reply = prepare(n[0], L1, 2, 160, 0);
            assertEquals(Outcome.PROMISED, reply.outcome());
            assertEquals(2, reply.register().mv());
            assertEquals(150, reply.register().ballot());
            assertEquals(c2.voters(), reply.register().voters(), "PROMISED traz o valor aceito do slot");
            assertEquals(160, n[0].ceiling());
        }

        @Test
        void outraLinhagemDaForeign() {
            WriterEpochState a = formed()[0];
            assertRefused(Outcome.FOREIGN, a, () -> prepare(a, L2, 2, 500, 0));
        }

        @Test
        void slotPosteriorOuMesmoSlotComprometidoDaNewer() {
            WriterEpochState[] n = formed();
            assertRefused(Outcome.NEWER, n[0], () -> prepare(n[0], L1, 1, 500, inc(n[0])));
            WriterEpochConfig c2 = bump(n, members("A", inc(n[0]), "B", inc(n[1])), 150);
            sync(n[0], c2, 150);
            assertRefused(Outcome.NEWER, n[0], () -> prepare(n[0], L1, 2, 500, 0));
            assertRefused(Outcome.NEWER, n[0], () -> prepare(n[0], L1, 1, 500, inc(n[0])));
        }

        @Test
        void naoAceitadorDaStale() {
            WriterEpochState[] n = formed();
            // Slot 3 num nó comprometido em 1: nem mv = 2 comprometido nem mv = 3 pendente.
            assertRefused(Outcome.STALE, n[0], () -> prepare(n[0], L1, 3, 500, 0));
            // Slot 2 num nó blank.
            WriterEpochState blank = nodes.blank("Z", 0);
            assertRefused(Outcome.STALE, blank, () -> prepare(blank, L1, 2, 500, 0));
        }

        @Test
        void ballotIgualAoTetoDaRejected() {
            WriterEpochState a = formed()[0];
            assertRefused(Outcome.REJECTED, a, () -> prepare(a, L1, 2, 100, 0));
            WriterEpochState blank = nodes.blank("Z", 40);
            assertRefused(Outcome.REJECTED, blank, () -> prepare(blank, L1, 1, 40, inc(blank)));
        }

        @Test
        void slotUmGravaACercaEOTetoNumaSoGravacao() {
            List<WriterEpochRegister> written = new ArrayList<>();
            WriterEpochState z = new WriterEpochState("Z", WriterEpochRegister.blank(7L, 5L, false), written::add,
                    () -> 8L, null, false);
            assertEquals(Outcome.PROMISED, prepare(z, L1, 1, 100, 7L).outcome());
            assertEquals(1, written.size(), "teto e cerca no mesmo fsync");
            assertEquals(100, written.get(0).ceiling());
            assertEquals(L1, written.get(0).fenceLineage());
            assertEquals(0, written.get(0).mv());
        }

        @Test
        void slotUmDeBallotMaiorTrocaACerca() {
            WriterEpochState z = nodes.blank("Z", 0);
            assertEquals(Outcome.PROMISED, prepare(z, L1, 1, 100, inc(z)).outcome());
            assertEquals(Outcome.PROMISED, prepare(z, L2, 1, 200, inc(z)).outcome());
            assertEquals(L2, z.register().fenceLineage());
            assertEquals(200, z.ceiling());
        }

        @Test
        void slotUmComEncarnacaoAlvoDiferenteDaStale() {
            WriterEpochState z = nodes.blank("Z", 0);
            assertRefused(Outcome.STALE, z, () -> prepare(z, L2, 1, 500, inc(z) + 1));
        }
    }

    // ------------------------------------------------------------------------------------------------ R4

    @Nested
    class R4AcceptSlot {
        @Test
        void aceitaComBallotIgualOuMaiorQueOTeto() {
            WriterEpochState[] n = formed();
            WriterEpochConfig c2 = config(L1, 2, 150, members("A", inc(n[0]), "B", inc(n[1])),
                    n[0].register().voters());
            prepare(n[0], L1, 2, 150, 0);
            assertEquals(Outcome.ACCEPTED, accept(n[0], c2).outcome(), "b == ceiling");
            assertEquals(2, n[0].register().mv());
            assertFalse(n[0].register().committed());
            assertEquals(c2.voters(), n[0].register().voters());
            assertEquals(c2.priorVoters(), n[0].register().priorVoters());
            // b > ceiling num aceitador sem PREPARE prévio (Paxos admite).
            assertEquals(Outcome.ACCEPTED, accept(n[1], c2).outcome(), "b > ceiling");
            assertEquals(150, n[1].ceiling());
        }

        @Test
        void outraLinhagemDaForeign() {
            WriterEpochState[] n = formed();
            WriterEpochConfig foreign = config(L2, 2, 500, members("A", inc(n[0])), n[0].register().voters());
            assertRefused(Outcome.FOREIGN, n[0], () -> accept(n[0], foreign));
        }

        @Test
        void slotPosteriorDaNewer() {
            WriterEpochState[] n = formed();
            WriterEpochConfig c2 = bump(n, members("A", inc(n[0]), "B", inc(n[1])), 150);
            sync(n[0], c2, 150);
            WriterEpochConfig late = config(L1, 2, 160, members("A", inc(n[0])), n[0].register().priorVoters());
            assertRefused(Outcome.NEWER, n[0], () -> accept(n[0], late));
        }

        @Test
        void priorDivergenteOuNaoAceitadorDaStale() {
            WriterEpochState[] n = formed();
            WriterEpochConfig wrongPrior = config(L1, 2, 150, members("A", inc(n[0])), members("A", inc(n[0])));
            assertRefused(Outcome.STALE, n[0], () -> accept(n[0], wrongPrior));
            WriterEpochConfig slot3 = config(L1, 3, 150, members("A", inc(n[0])), n[0].register().voters());
            assertRefused(Outcome.STALE, n[0], () -> accept(n[0], slot3));
        }

        @Test
        void ballotAbaixoDoTetoDaRejected() {
            WriterEpochState[] n = formed();
            prepare(n[0], L1, 2, 150, 0);
            WriterEpochConfig c2 = config(L1, 2, 140, members("A", inc(n[0])), n[0].register().voters());
            assertRefused(Outcome.REJECTED, n[0], () -> accept(n[0], c2));
        }
    }

    // ------------------------------------------------------------------------------------------------ R5

    @Nested
    class R5AcceptSlotOne {
        private WriterEpochConfig fenceAndConfig(WriterEpochState z, WriterEpochLineage lin) {
            assertEquals(Outcome.PROMISED, prepare(z, lin, 1, lin.ballot(), inc(z)).outcome());
            return config(lin, 1, lin.ballot(), members(z.self(), inc(z)), members(z.self(), inc(z)));
        }

        @Test
        void aceitaDentroDoInitQueCercou() {
            WriterEpochState z = nodes.blank("Z", 0);
            WriterEpochConfig cfg = fenceAndConfig(z, L1);
            assertEquals(Outcome.ACCEPTED, accept(z, cfg).outcome());
            assertEquals(1, z.register().mv());
            assertFalse(z.register().committed());
        }

        @Test
        void ballotMenorQueOTetoDaStale() {
            WriterEpochState z = nodes.blank("Z", 0);
            fenceAndConfig(z, L1);
            prepare(z, L1, 1, 130, inc(z));
            WriterEpochConfig cfg = config(L1, 1, 100, members("Z", inc(z)), members("Z", inc(z)));
            assertRefused(Outcome.STALE, z, () -> accept(z, cfg));
        }

        @Test
        void ballotMaiorQueOTetoSemOPrepareDoInitDaStale() {
            WriterEpochState z = nodes.blank("Z", 0);
            WriterEpochConfig cfg = config(L1, 1, 100, members("Z", inc(z)), members("Z", inc(z)));
            assertRefused(Outcome.STALE, z, () -> accept(z, cfg));
        }

        @Test
        void encarnacaoAusenteOuDiferenteDaStale() {
            WriterEpochState z = nodes.blank("Z", 0);
            prepare(z, L1, 1, 100, inc(z));
            WriterEpochConfig absent = config(L1, 1, 100, members("Y", 5L), members("Y", 5L));
            assertRefused(Outcome.STALE, z, () -> accept(z, absent));
            WriterEpochConfig other = config(L1, 1, 100, members("Z", inc(z) + 1), members("Z", inc(z) + 1));
            assertRefused(Outcome.STALE, z, () -> accept(z, other));
        }

        @Test
        void acceptUmReentregueDepoisDePromiseSyncEResetNaoTemEfeito() {
            WriterEpochState z = nodes.blank("Z", 0);
            WriterEpochConfig cfg = fenceAndConfig(z, L1);
            assertEquals(Outcome.ACCEPTED, accept(z, cfg).outcome());
            assertEquals(Outcome.OK, sync(z, cfg, 100).outcome());
            // Depois do SYNC: NEWER (slot comprometido).
            assertRefused(Outcome.NEWER, z, () -> accept(z, cfg));
            assertEquals(Outcome.ACCEPTED, promise(z, L1, 1, 101, 110).outcome());
            assertRefused(Outcome.NEWER, z, () -> accept(z, cfg));
            // Depois do reset: encarnação nova e teto acima do ballot.
            assertEquals(Outcome.OK, reset(z, z.register()).outcome());
            assertRefused(Outcome.STALE, z, () -> accept(z, cfg));
        }

        @Test
        void outraLinhagemComMvUmDaForeign() {
            WriterEpochState z = nodes.blank("Z", 0);
            accept(z, fenceAndConfig(z, L1));
            WriterEpochConfig other = config(L2, 1, 200, members("Z", inc(z)), members("Z", inc(z)));
            assertRefused(Outcome.FOREIGN, z, () -> accept(z, other));
        }

        @Test
        void noCercadoPorOutraLinhagemDaFenced() {
            WriterEpochState z = nodes.blank("Z", 0);
            fenceAndConfig(z, L2);
            WriterEpochConfig other = config(L1, 1, 200, members("Z", inc(z)), members("Z", inc(z)));
            assertRefused(Outcome.FENCED, z, () -> accept(z, other));
        }
    }

    // ------------------------------------------------------------------------------------------------ R6

    @Nested
    class R6Sync {
        @Test
        void instalaDeSlotMenorEDoMesmoSlotNaoComprometido() {
            WriterEpochState[] n = formed();
            WriterEpochConfig c2 = config(L1, 2, 150, members("A", inc(n[0]), "B", inc(n[1])),
                    n[0].register().voters());
            // A: mv = 1 < 2.
            WriterEpochReply a = sync(n[0], c2, 170);
            assertEquals(Outcome.OK, a.outcome());
            assertTrue(n[0].register().committed());
            assertEquals(2, n[0].register().mv());
            assertEquals(170, n[0].ceiling(), "teto = max(teto, piso, ballot)");
            // B: aceitou o slot 2 (pendente) e recebe o SYNC.
            prepare(n[1], L1, 2, 150, 0);
            accept(n[1], c2);
            assertEquals(Outcome.OK, sync(n[1], c2, 0).outcome());
            assertTrue(n[1].register().committed());
            assertEquals(150, n[1].ceiling());
        }

        @Test
        void mesmoSlotComprometidoSoSobeOTeto() {
            WriterEpochState a = formed()[0];
            WriterEpochConfig c1 = a.register().config();
            assertEquals(Outcome.OK, sync(a, c1, 50).outcome());
            assertEquals(100, a.ceiling());
            assertEquals(Outcome.OK, sync(a, c1, 300).outcome());
            assertEquals(300, a.ceiling());
            assertTrue(a.register().committed());
        }

        @Test
        void slotPosteriorDaNewer() {
            WriterEpochState[] n = formed();
            WriterEpochConfig c2 = bump(n, members("A", inc(n[0]), "B", inc(n[1])), 150);
            sync(n[0], c2, 150);
            WriterEpochConfig c1 = config(L1, 1, 100, n[1].register().voters(), n[1].register().priorVoters());
            assertRefused(Outcome.NEWER, n[0], () -> sync(n[0], c1, 0));
        }

        @Test
        void naoMembroOuOutraEncarnacaoDaNotMember() {
            WriterEpochState[] n = formed();
            WriterEpochConfig without = config(L1, 2, 150, members("B", inc(n[1])), n[0].register().voters());
            assertRefused(Outcome.NOT_MEMBER, n[0], () -> sync(n[0], without, 150));
            WriterEpochConfig otherInc = config(L1, 2, 150, members("A", inc(n[0]) + 9), n[0].register().voters());
            assertRefused(Outcome.NOT_MEMBER, n[0], () -> sync(n[0], otherInc, 150));
        }

        @Test
        void outraLinhagemDaForeign() {
            WriterEpochState a = formed()[0];
            WriterEpochConfig foreign = config(L2, 1, 200, members("A", inc(a)), members("A", inc(a)));
            assertRefused(Outcome.FOREIGN, a, () -> sync(a, foreign, 200));
        }

        @Test
        void blankCercadoPorOutraLinhagemDaFencedInclusiveDeBallotMenor() {
            WriterEpochState z = nodes.blank("Z", 0);
            prepare(z, L2, 1, 200, inc(z));
            WriterEpochConfig older = config(L1, 2, 150, members("Z", inc(z)), members("A", 1L));
            assertRefused(Outcome.FENCED, z, () -> sync(z, older, 150));
            WriterEpochLineage newer = lineage(300);
            WriterEpochConfig higher = config(newer, 2, 310, members("Z", inc(z)), members("A", 1L));
            assertRefused(Outcome.FENCED, z, () -> sync(z, higher, 310));
        }
    }

    // ------------------------------------------------------------------------------------------------ R7

    @Nested
    class R7Reset {
        @Test
        void apagaComTetoPreservadoEncarnacaoNovaESemCerca() {
            WriterEpochState z = nodes.blank("Z", 0);
            prepare(z, L1, 1, 100, inc(z));
            long before = inc(z);
            WriterEpochReply reply = reset(z, z.register());
            assertEquals(Outcome.OK, reply.outcome());
            WriterEpochRegister after = z.register();
            assertEquals(100, after.ceiling());
            assertNotEquals(before, after.incarnation());
            assertEquals(WriterEpochLineage.NONE, after.fenceLineage());
            assertEquals(WriterEpochLineage.NONE, after.lineage());
            assertEquals(0, after.mv());
            assertTrue(after.voters().isEmpty() && after.priorVoters().isEmpty());
            assertFalse(after.committed() || after.corruptOrigin());
        }

        @Test
        void resetApagaCorruptOrigin() {
            WriterEpochState z = nodes.with("Z", WriterEpochRegister.blank(5L, 0L, true));
            assertEquals(Outcome.OK, reset(z, z.register()).outcome());
            assertFalse(z.register().corruptOrigin());
        }

        @Test
        void cadaCampoDivergenteDoEstadoEsperadoDaStale() {
            WriterEpochState a = formed()[0];
            WriterEpochRegister g = a.register();
            String id = "t";
            assertRefused(Outcome.STALE, a, () -> a.reset(new WriterEpochResetRequest(id, g.incarnation() + 1,
                    g.lineage(), g.mv(), g.committed(), g.ceiling())));
            assertRefused(Outcome.STALE, a, () -> a.reset(new WriterEpochResetRequest(id, g.incarnation(), L2,
                    g.mv(), g.committed(), g.ceiling())));
            assertRefused(Outcome.STALE, a, () -> a.reset(new WriterEpochResetRequest(id, g.incarnation(),
                    g.lineage(), g.mv() + 1, g.committed(), g.ceiling())));
            assertRefused(Outcome.STALE, a, () -> a.reset(new WriterEpochResetRequest(id, g.incarnation(),
                    g.lineage(), g.mv(), !g.committed(), g.ceiling())));
            assertRefused(Outcome.STALE, a, () -> a.reset(new WriterEpochResetRequest(id, g.incarnation(),
                    g.lineage(), g.mv(), g.committed(), g.ceiling() - 1)));
        }
    }

    // ------------------------------------------------------------------------------------------------ apoio

    private static long inc(WriterEpochState node) {
        return node.register().incarnation();
    }

    /**
     * Decide o slot 2 de {@code L1} com {@code voters} por {@code n[0..1]} (maioria de três) e o devolve, sem
     * instalá-lo.
     */
    private static WriterEpochConfig bump(WriterEpochState[] n, Map<String, Long> voters, long ballot) {
        WriterEpochConfig c2 = config(L1, 2, ballot, voters, n[0].register().voters());
        for (WriterEpochState node : new WriterEpochState[] {n[0], n[1]}) {
            assertEquals(Outcome.PROMISED, prepare(node, L1, 2, ballot, 0).outcome());
            assertEquals(Outcome.ACCEPTED, accept(node, c2).outcome());
        }
        return c2;
    }
}
