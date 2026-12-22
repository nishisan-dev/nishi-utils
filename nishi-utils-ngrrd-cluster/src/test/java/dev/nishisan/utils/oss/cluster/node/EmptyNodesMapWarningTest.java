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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Aviso, no log do líder, de que a criação de séries está parada, com relógio manual. */
class EmptyNodesMapWarningTest {

    private static final Duration ONE_SECOND = Duration.ofSeconds(1);

    private final List<LogRecord> records = new ArrayList<>();
    private final Logger logger = Logger.getLogger(EmptyNodesMapWarning.class.getName());
    private final Handler capture = new Handler() {
        @Override
        public void publish(LogRecord record) {
            records.add(record);
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    };
    /** Perto do estouro do {@code long}: as contas têm de usar diferenças, como pede {@code System.nanoTime}. */
    private long now = Long.MAX_VALUE - Duration.ofSeconds(5).toNanos();
    private boolean leader = true;
    private boolean nodesCaughtUp;
    private boolean nodesMapEmpty = true;
    private EmptyNodesMapWarning warning;

    @BeforeEach
    void setUp() {
        logger.addHandler(capture);
        warning = new EmptyNodesMapWarning("storage-a", () -> leader, () -> nodesCaughtUp, () -> nodesMapEmpty,
                () -> now);
    }

    @AfterEach
    void tearDown() {
        logger.removeHandler(capture);
    }

    private void checkAfter(Duration elapsed) {
        now += elapsed.toNanos();
        warning.check();
    }

    @Test
    void avisaSemPedidoDepoisDaToleranciaNoMaximoUmaVezPorMinuto() {
        warning.check();
        checkAfter(EmptyNodesMapWarning.TOLERANCE.minus(ONE_SECOND));
        assertTrue(records.isEmpty(), "dentro da tolerância é troca de líder normal");

        checkAfter(ONE_SECOND);
        checkAfter(Duration.ofSeconds(59));
        assertEquals(1, records.size(), "no máximo um aviso por minuto");
        checkAfter(ONE_SECOND);

        assertEquals(2, records.size());
        String message = records.getFirst().getMessage();
        assertEquals(Level.WARNING, records.getFirst().getLevel());
        assertTrue(message.startsWith("NGRRD_NODES_CATCHUP_PENDING criacao=parada lider=storage-a paradoMs=15000"),
                message);
        assertTrue(message.contains("ngrrd.nodes deste líder está vazio"), "a causa: " + message);
        assertTrue(message.contains("pare este líder de forma graciosa"), "a saída: " + message);
        assertTrue(records.getLast().getMessage().contains("paradoMs=75000"), records.getLast().getMessage());
    }

    @Test
    void naoDizQueACriacaoParouComOMapaPreenchido() {
        nodesMapEmpty = false;
        warning.check();
        checkAfter(Duration.ofMinutes(10));
        assertTrue(records.isEmpty(), "líder atrás, mas com candidatos: a criação pode seguir");
    }

    @Test
    void naoAvisaNoSeguidorNemNoClusterNovo() {
        leader = false;
        warning.check();
        checkAfter(Duration.ofMinutes(10));
        leader = true;
        nodesCaughtUp = true;
        warning.check();
        checkAfter(Duration.ofMinutes(10));
        assertTrue(records.isEmpty());
    }

    @Test
    void registraAVoltaUmaVezComOMotivo() {
        warning.check();
        checkAfter(EmptyNodesMapWarning.TOLERANCE);
        nodesMapEmpty = false;
        checkAfter(ONE_SECOND);
        checkAfter(ONE_SECOND);
        assertEquals(2, records.size(), "uma linha só na volta");
        assertEquals(Level.INFO, records.getLast().getLevel());
        assertEquals("NGRRD_NODES_CATCHUP_PENDING fim=mapa-preenchido nodeId=storage-a paradoMs=16000",
                records.getLast().getMessage());
    }

    @Test
    void perderALiderancaEncerraOEpisodioEAToleranciaRecomeca() {
        warning.check();
        checkAfter(EmptyNodesMapWarning.TOLERANCE);
        leader = false;
        checkAfter(ONE_SECOND);
        assertTrue(records.getLast().getMessage().contains("fim=nao-lider"), records.getLast().getMessage());

        leader = true;
        checkAfter(Duration.ofMinutes(5));
        checkAfter(EmptyNodesMapWarning.TOLERANCE.minus(ONE_SECOND));
        assertEquals(2, records.size(), "a tolerância conta do novo episódio");
        checkAfter(ONE_SECOND);
        assertEquals(3, records.size());
        nodesCaughtUp = true;
        checkAfter(ONE_SECOND);
        assertTrue(records.getLast().getMessage().contains("fim=em-dia"), records.getLast().getMessage());
    }

    @Test
    void episodioCurtoNaoRegistraNemAvisoNemVolta() {
        warning.check();
        checkAfter(Duration.ofSeconds(5));
        nodesCaughtUp = true;
        checkAfter(ONE_SECOND);
        assertTrue(records.isEmpty());
    }
}
