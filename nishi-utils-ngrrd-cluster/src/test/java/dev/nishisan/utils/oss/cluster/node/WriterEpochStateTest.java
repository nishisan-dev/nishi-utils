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

import dev.nishisan.utils.oss.cluster.protocol.WriterEpochVote;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochVote.Outcome;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Teto de época do storage node (8.16.0, §3.3.6, §12.1 "Época (nó)"). */
class WriterEpochStateTest {

    @Test
    void arquivoAusenteDeixaONoForaAteOBootstrap(@TempDir Path dir) throws IOException {
        WriterEpochState state = WriterEpochState.open(dir);

        assertEquals(WriterEpochState.Kind.ABSENT, state.kind());
        assertEquals(Outcome.ABSENT, state.promise(1, 1).outcome());
        assertEquals(Outcome.ABSENT, state.read().outcome());
        assertEquals(Outcome.ABSENT, state.sync(10).outcome());
        assertFalse(Files.exists(dir.resolve(WriterEpochState.FILE_NAME)), "fora do bootstrap o nó nunca grava");

        assertTrue(state.bootstrap(42));
        assertTrue(state.isReady());
        assertEquals(42, state.ceiling());
        assertEquals(42, WriterEpochState.open(dir).ceiling(), "o bootstrap fica durável");
    }

    @Test
    void promiseAceitaSoComInicioAcimaDoTetoEGravaOFimAntesDeResponder(@TempDir Path dir) throws IOException {
        List<Long> writes = new ArrayList<>();
        WriterEpochState state = new WriterEpochState(WriterEpochState.Kind.READY, 1000,
                ceiling -> writes.add(ceiling));

        WriterEpochVote accepted = state.promise(1001, 1005);
        assertEquals(new WriterEpochVote(Outcome.ACCEPTED, 1005), accepted);
        assertEquals(List.of(1005L), writes, "a gravação acontece antes da resposta ACCEPTED");

        // O topo do intervalo acima do teto não basta: o início precisa estar acima.
        assertEquals(new WriterEpochVote(Outcome.REJECTED, 1005), state.promise(1005, 1010));
        assertEquals(new WriterEpochVote(Outcome.REJECTED, 1005), state.promise(1, 2));
        assertEquals(List.of(1005L), writes, "recusa não grava");
        assertEquals(1005, state.ceiling());

        WriterEpochState durable = WriterEpochState.open(dir);
        durable.bootstrap(0);
        durable.promise(1, 7);
        assertEquals(7, WriterEpochState.open(dir).ceiling(), "o teto aceito sobrevive ao restart");
    }

    @Test
    void cenarioDaRevisaoExterna1001Contra1001A1002ERecusado() {
        WriterEpochState voter = WriterEpochFixtures.memoryState(WriterEpochState.Kind.READY, 1000);
        // Líder 1 devolve 1001 depois da maioria aceitar [1001].
        assertEquals(Outcome.ACCEPTED, voter.promise(1001, 1001).outcome());
        // Líder 2, com commit em grupo, propõe [1001, 1002] sobre o teto 1001: recusado.
        WriterEpochVote second = voter.promise(1001, 1002);
        assertEquals(Outcome.REJECTED, second.outcome());
        assertEquals(1001, second.ceiling());
        assertEquals(Outcome.ACCEPTED, voter.promise(1002, 1003).outcome());
    }

    @Test
    void syncEIdempotenteEAceitaValorIgualOuMenor() {
        List<Long> writes = new ArrayList<>();
        WriterEpochState state = new WriterEpochState(WriterEpochState.Kind.READY, 50, writes::add);

        assertEquals(new WriterEpochVote(Outcome.OK, 50), state.sync(50));
        assertEquals(new WriterEpochVote(Outcome.OK, 50), state.sync(10));
        assertEquals(List.of(), writes, "valor igual ou menor não grava");
        assertEquals(new WriterEpochVote(Outcome.OK, 80), state.sync(80));
        assertEquals(new WriterEpochVote(Outcome.OK, 80), state.sync(80));
        assertEquals(List.of(80L), writes);
        assertEquals(new WriterEpochVote(Outcome.OK, 80), state.read());
    }

    @Test
    void arquivoCorrompidoNaoVoltaAZeroEFicaForaAteOReparo(@TempDir Path dir) throws IOException {
        WriterEpochState original = WriterEpochState.open(dir);
        original.bootstrap(0);
        original.promise(1, 9_000);
        Path file = dir.resolve(WriterEpochState.FILE_NAME);
        byte[] bytes = Files.readAllBytes(file);
        bytes[6] ^= 0x5A;
        Files.write(file, bytes);

        WriterEpochState corrupt = WriterEpochState.open(dir);
        assertEquals(WriterEpochState.Kind.CORRUPT, corrupt.kind());
        assertEquals(0, corrupt.ceiling(), "nenhum teto é anunciado");
        assertEquals(Outcome.CORRUPT, corrupt.read().outcome());
        assertEquals(Outcome.CORRUPT, corrupt.promise(1, 1).outcome(), "não aceita intervalo abaixo do teto perdido");
        assertEquals(Outcome.CORRUPT, corrupt.sync(1).outcome());
        assertEquals(WriterEpochState.Kind.CORRUPT, WriterEpochState.open(dir).kind(),
                "nada foi regravado: continua corrompido no próximo restart");

        assertTrue(corrupt.bootstrap(9_000));
        assertEquals(9_000, WriterEpochState.open(dir).ceiling(), "o bootstrap repara o arquivo");
    }

    @Test
    void versaoOuTamanhoDesconhecidosSaoArquivoCorrompido(@TempDir Path dir) throws IOException {
        Path file = dir.resolve(WriterEpochState.FILE_NAME);
        byte[] encoded = WriterEpochState.encode(77);
        encoded[3] = 9;
        Files.write(file, encoded);
        assertEquals(WriterEpochState.Kind.CORRUPT, WriterEpochState.open(dir).kind());

        Files.write(file, new byte[] {1, 2, 3});
        assertEquals(WriterEpochState.Kind.CORRUPT, WriterEpochState.open(dir).kind());

        Files.write(file, WriterEpochState.encode(77));
        assertEquals(77, WriterEpochState.open(dir).ceiling());
    }

    @Test
    void falhaDeGravacaoNaoContaEMantemOTetoSubidoEmMemoria() {
        AtomicBoolean failing = new AtomicBoolean(true);
        WriterEpochState state = new WriterEpochState(WriterEpochState.Kind.READY, 10, ceiling -> {
            if (failing.get()) {
                throw new IOException("disco cheio");
            }
        });

        assertEquals(new WriterEpochVote(Outcome.FAILED, 20), state.promise(11, 20));
        failing.set(false);
        // O intervalo [11, 20] pode ter ficado durável: nunca é reaceito.
        assertEquals(new WriterEpochVote(Outcome.REJECTED, 20), state.promise(15, 25));
        assertEquals(Outcome.ACCEPTED, state.promise(21, 21).outcome());
    }

    @Test
    void intervaloInvalidoERecusado() {
        WriterEpochState state = WriterEpochFixtures.memoryState(WriterEpochState.Kind.READY, 0);
        assertThrows(IllegalArgumentException.class, () -> state.promise(0, 1));
        assertThrows(IllegalArgumentException.class, () -> state.promise(5, 4));
        assertThrows(IllegalArgumentException.class, () -> state.sync(-1));
    }
}
