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
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Regras da conferência com o líder, sem nó: quando pergunta, de quem é a resposta e quando desiste. */
class LeaderDivergenceCheckTest {

    private static final String TOPIC = "map:orders";
    private static final NodeId LEADER = NodeId.of("leader");
    private static final NodeId OTHER = NodeId.of("other");
    private static final long LAST = 10L;

    private final FakeFollower follower = new FakeFollower();
    private final LeaderDivergenceCheck check = new LeaderDivergenceCheck(NodeId.of("local"), 0L, follower);
    private final List<LogRecord> logs = new ArrayList<>();
    private final Handler handler = new Handler() {
        @Override
        public void publish(LogRecord record) {
            logs.add(record);
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    };
    private final Logger logger = Logger.getLogger(ReplicationManager.class.getName());
    private long previousNotice;

    @BeforeEach
    void setUp() {
        previousNotice = LeaderDivergenceCheck.PENDING_NOTICE_MS;
        logger.addHandler(handler);
    }

    @AfterEach
    void tearDown() {
        logger.removeHandler(handler);
        LeaderDivergenceCheck.PENDING_NOTICE_MS = previousNotice;
    }

    @Test
    void soPerguntaQuandoOLiderJaTemASequencia() {
        check.beforeFetch(TOPIC, LEADER, LAST);
        check.observed(LEADER, position(-1L, 1L));
        check.observed(LEADER, position(LAST - 1L, 1L));
        check.observed(OTHER, position(LAST, 1L));
        assertEquals(List.of(), follower.asked);

        check.observed(LEADER, position(LAST, 1L));

        assertEquals(List.of(LEADER + ":" + LAST), follower.asked);
    }

    @Test
    void liderAtrasadoAvisaUmaVezQueNaoConferiuESegueEsperando() {
        LeaderDivergenceCheck.PENDING_NOTICE_MS = 0L;
        check.beforeFetch(TOPIC, LEADER, LAST);
        check.observed(LEADER, position(LAST - 1L, 1L));
        check.observed(LEADER, position(LAST - 1L, 1L));
        assertUnverified("leaderBehind");

        check.observed(LEADER, position(LAST, 1L));
        assertTrue(check.consumes(LEADER, answer(LAST, "leader")));

        assertEquals(1L, check.divergences());
        check.leaderChanged(null);
        assertUnverified("leaderBehind");
    }

    @Test
    void fimDoMandatoDizOQueFicouSemConferir() {
        check.beforeFetch(TOPIC, LEADER, LAST);
        check.observed(LEADER, position(LAST - 1L, 1L));

        check.leaderChanged(null);
        check.leaderChanged(null);

        assertUnverified("leaderBehind");
        assertEquals(0L, check.divergences());
    }

    /** O laço de busca enxerga o líder novo antes de a troca ser avisada aqui. */
    @Test
    void conferenciaAbertaComOLiderNovoSobreviveAoAvisoDaTroca() {
        ask();

        check.leaderChanged(LEADER);

        assertEquals(List.of(), logs);
        assertTrue(check.consumes(LEADER, answer(LAST, "leader")));
        assertEquals(1L, check.divergences());
    }

    @Test
    void semRespostaDesisteDepoisDoLimite() {
        check.beforeFetch(TOPIC, LEADER, LAST);
        for (int i = 0; i < LeaderDivergenceCheck.MAX_ATTEMPTS + 5; i++) {
            check.observed(LEADER, position(LAST, 1L));
        }

        assertEquals(LeaderDivergenceCheck.MAX_ATTEMPTS, follower.asked.size());
        assertUnverified("noAnswer");
    }

    @Test
    void liderQueJaPodouNaoEConferivelENaoEPerguntado() {
        check.beforeFetch(TOPIC, LEADER, LAST);
        check.observed(LEADER, position(LAST + 5L, LAST + 1L));
        check.observed(LEADER, position(LAST + 5L, LAST + 1L));

        assertEquals(List.of(), follower.asked);
        assertUnverified("leaderPruned");
    }

    @Test
    void liderComLogVazioNaoEConferivel() {
        check.beforeFetch(TOPIC, LEADER, LAST);
        check.observed(LEADER, position(LAST, -1L));

        assertUnverified("leaderPruned");
    }

    /** O líder podou entre dizer até onde tinha e responder. */
    @Test
    void pedidoDeCopiaNaRespostaNaoChegaAoCaminhoNormal() {
        ask();

        assertTrue(check.consumes(LEADER, needSnapshot()));

        assertEquals(0, follower.refetches);
        assertUnverified("leaderHasNoRecord");
    }

    @Test
    void respostaNormalNaoEConsumida() {
        ask();

        assertFalse(check.consumes(LEADER, answer(LAST + 1L, "leader")), "outra sequência");
        assertFalse(check.consumes(OTHER, answer(LAST, "leader")), "outro nó");
        assertFalse(check.consumes(LEADER, new RelayStreamBatchPayload(TOPIC, LAST,
                List.of(frame(LAST, "leader"), frame(LAST + 1L, "leader")), LAST + 1L, 1L, false)),
                "mais do que foi pedido: é da busca normal");
        assertTrue(check.consumes(LEADER, answer(LAST, "leader")));
        assertFalse(check.consumes(LEADER, answer(LAST, "leader")), "cada pedido casa com uma resposta");
    }

    @Test
    void respostaAtrasadaDeLiderReadotadoAindaEReconhecida() {
        ask();
        check.leaderChanged(null);
        check.beforeFetch(TOPIC, OTHER, LAST);
        check.leaderChanged(null);
        check.beforeFetch(TOPIC, LEADER, LAST + 3L);

        assertTrue(check.consumes(LEADER, needSnapshot()));

        assertEquals(0L, check.divergences());
    }

    /** A resposta do primeiro mandato vale para a sequência de então, não para a que se confere agora. */
    @Test
    void respostaAtrasadaDeOutraSequenciaNaoDecideAConferenciaNova() {
        ask();
        check.leaderChanged(null);
        assertUnverified("noAnswer");
        check.beforeFetch(TOPIC, LEADER, LAST + 3L);

        assertTrue(check.consumes(LEADER, answer(LAST, "leader")));
        check.observed(LEADER, position(LAST + 3L, 1L));

        assertEquals(0L, check.divergences());
        assertUnverified("noAnswer");
        assertEquals(List.of(LEADER + ":" + LAST, LEADER + ":" + (LAST + 3L)), follower.asked);
    }

    /** O líder que recusa a liderança não disse nada sobre a operação: a pergunta continua valendo. */
    @Test
    void recusaDoLiderNaoEncerraAConferencia() {
        ask();

        assertTrue(check.consumes(LEADER, new RelayStreamBatchPayload(TOPIC, LAST, List.of(), -1L, -1L, false, true)));

        assertEquals(List.of(), logs);
        check.observed(LEADER, position(LAST, 1L));
        assertEquals(2, follower.asked.size());
        assertTrue(check.consumes(LEADER, answer(LAST, "leader")));
        assertEquals(1L, check.divergences());
    }

    @Test
    void logDoLiderQueComecaExatamenteNaSequenciaEConferivel() {
        check.beforeFetch(TOPIC, LEADER, LAST);

        check.observed(LEADER, position(LAST + 5L, LAST));

        assertEquals(List.of(LEADER + ":" + LAST), follower.asked);
        assertEquals(List.of(), logs);
    }

    @Test
    void mesmoLiderReadotadoEConferidoDeNovo() {
        ask();
        assertTrue(check.consumes(LEADER, answer(LAST, "local")));
        check.leaderChanged(null);
        check.beforeFetch(TOPIC, LEADER, LAST);
        check.observed(LEADER, position(LAST, 1L));
        assertEquals(2, follower.asked.size());

        assertTrue(check.consumes(LEADER, answer(LAST, "leader")));

        assertEquals(1L, check.divergences());
    }

    /** O lote chegou antes do primeiro pedido deste mandato: compara o que o nó tinha antes dele. */
    @Test
    void loteAntesDoPrimeiroPedidoFixaASequenciaAnteriorAoLote() {
        check.beforeIngest(TOPIC, LEADER, LAST);
        check.beforeIngest(TOPIC, LEADER, LAST + 10L);
        check.beforeFetch(TOPIC, LEADER, LAST + 20L);

        check.observed(LEADER, position(LAST + 20L, 1L));

        assertEquals(List.of(LEADER + ":" + LAST), follower.asked);
        assertEquals(List.of(), logs);
    }

    /** O stream pode ver o líder novo antes do aviso da troca; o que estava pendente não some calado. */
    @Test
    void conferenciaPendenteTrocadaPelaDoLiderNovoDizQueNaoConferiu() {
        check.beforeFetch(TOPIC, OTHER, LAST);
        check.observed(OTHER, position(LAST - 1L, 1L));

        check.beforeIngest(TOPIC, LEADER, LAST);

        assertUnverified("leaderBehind");
        check.leaderChanged(LEADER);
        assertUnverified("leaderBehind");
    }

    /** O cursor caiu para antes da sequência conferida, e a busca normal pediu a mesma. */
    @Test
    void colisaoComABuscaNormalRefazABuscaNoMaximoUmaVezPorPedido() {
        ask();
        check.observed(LEADER, position(LAST, 1L));
        check.beforeFetch(TOPIC, LEADER, LAST - 1L);
        assertUnverified("localRewound");
        follower.normalFrom = LAST;

        int consumed = 0;
        while (check.consumes(LEADER, needSnapshot())) {
            consumed++;
        }

        assertEquals(2, consumed, "uma por pedido sem resposta; a seguinte é da busca normal");
        assertEquals(2, follower.refetches);
        check.observed(LEADER, position(LAST, 1L));
        assertEquals(2, follower.asked.size(), "a conferência acabou: nada volta a alimentar o laço");
    }

    @Test
    void colisaoComQuadroDeixaABuscaNormalReceber() {
        ask();
        check.beforeFetch(TOPIC, LEADER, LAST - 1L);
        follower.normalFrom = LAST;

        assertFalse(check.consumes(LEADER, answer(LAST, "leader")));

        assertEquals(0, follower.refetches);
        assertEquals(0L, check.divergences());
    }

    @Test
    void registroLocalQueSumiuNaoEDiferenca() {
        follower.local = null;
        ask();
        assertTrue(check.consumes(LEADER, answer(LAST, "leader")));
        assertEquals(0L, check.divergences());
        LeaderDivergenceCheck.PENDING_NOTICE_MS = 0L;

        check.observed(LEADER, position(LAST, 1L));

        assertUnverified("noLocalRecord");
        assertEquals(0L, check.divergences());
    }

    @Test
    void registroLocalQueDemoraASerAplicadoEConferidoDepois() {
        RelayEntry applied = follower.local;
        follower.local = null;
        ask();
        assertTrue(check.consumes(LEADER, answer(LAST, "leader")));
        follower.local = applied;

        check.observed(LEADER, position(LAST, 1L));

        assertEquals(1L, check.divergences());
    }

    @Test
    void copiaInstaladaDuranteALeituraDoLogCancelaAComparacao() {
        ask();
        follower.whileReading = () -> check.replacedByCopyOf(TOPIC, LEADER, LAST + 20L);

        assertTrue(check.consumes(LEADER, answer(LAST, "leader")));

        assertEquals(0L, check.divergences());
        assertEquals(List.of(), logs);
    }

    @Test
    void falhaAoLerOLogLocalNaoEscapaNemViraDiferenca() {
        ask();
        follower.whileReading = () -> {
            throw new IllegalStateException("log fechado");
        };

        assertTrue(check.consumes(LEADER, answer(LAST, "leader")));

        assertEquals(0L, check.divergences());
    }

    @Test
    void depoisDeConferidoNaoRepeteAteTrocarDeLider() {
        ask();
        assertTrue(check.consumes(LEADER, answer(LAST, "local")));
        check.beforeFetch(TOPIC, LEADER, LAST + 1L);
        check.observed(LEADER, position(LAST + 1L, 1L));
        assertEquals(1, follower.asked.size());

        check.leaderChanged(null);
        check.beforeFetch(TOPIC, OTHER, LAST + 1L);
        check.observed(OTHER, position(LAST + 1L, 1L));

        assertEquals(List.of(LEADER + ":" + LAST, OTHER + ":" + (LAST + 1L)), follower.asked);
        assertEquals(List.of(), logs);
    }

    private void ask() {
        check.beforeFetch(TOPIC, LEADER, LAST);
        check.observed(LEADER, position(LAST, 1L));
        assertEquals(1, follower.asked.size());
    }

    private void assertUnverified(String reason) {
        assertEquals(1, logs.stream().filter(record -> record.getLevel().equals(Level.INFO)
                && record.getMessage().startsWith("NGRID_LEADER_DIVERGENCE_UNVERIFIED ")
                && record.getMessage().contains(" reason=" + reason + ":")).count(),
                () -> logs.stream().map(LogRecord::getMessage).toList().toString());
        assertEquals(1, logs.stream().filter(record -> record.getMessage().contains("_UNVERIFIED")).count());
    }

    private static RelayStreamBatchPayload position(long leaderHwm, long oldest) {
        return new RelayStreamBatchPayload(TOPIC, LAST + 1L, List.of(), leaderHwm, oldest, false);
    }

    private static RelayStreamBatchPayload needSnapshot() {
        return new RelayStreamBatchPayload(TOPIC, LAST, List.of(), LAST + 5L, LAST + 1L, true);
    }

    private static RelayStreamBatchPayload answer(long sequence, String producer) {
        return new RelayStreamBatchPayload(TOPIC, sequence, List.of(frame(sequence, producer)), sequence, 1L, false);
    }

    private static byte[] frame(long sequence, String producer) {
        return RelayEntryCodec.encode(entry(sequence, producer));
    }

    private static RelayEntry entry(long sequence, String producer) {
        return new RelayEntry(3L, sequence, TOPIC, UUID.nameUUIDFromBytes((producer + sequence).getBytes()),
                new byte[0]);
    }

    private static final class FakeFollower implements LeaderDivergenceCheck.Follower {
        final List<String> asked = new ArrayList<>();
        RelayEntry local = entry(LAST, "local");
        Runnable whileReading = () -> { };
        long normalFrom = LAST + 1L;
        int refetches;

        @Override
        public RelayEntry localOperation(String topic, long sequence) {
            whileReading.run();
            return local;
        }

        @Override
        public void requestOne(NodeId leader, String topic, long sequence) {
            asked.add(leader + ":" + sequence);
        }

        @Override
        public boolean awaitsStreamFrom(String topic, long sequence) {
            return sequence == normalFrom;
        }

        @Override
        public void refetch(String topic) {
            refetches++;
        }
    }
}
