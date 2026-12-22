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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Aviso de relatório de status parado, com relógio manual. */
class StatusReportStallLogTest {

    private static final Duration INTERVAL = Duration.ofSeconds(10);
    private static final IllegalStateException NO_LEADER = new IllegalStateException("sem líder conhecido");

    private final List<LogRecord> records = new ArrayList<>();
    private final Logger logger = Logger.getLogger(StatusReportStallLog.class.getName());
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
    private StatusReportStallLog stallLog;

    @BeforeEach
    void setUp() {
        logger.addHandler(capture);
        stallLog = new StatusReportStallLog("storage-a", INTERVAL, () -> now);
    }

    @AfterEach
    void tearDown() {
        logger.removeHandler(capture);
    }

    private void advance(Duration elapsed) {
        now += elapsed.toNanos();
    }

    @Test
    void falhaCurtaNaoAvisaNemNaVolta() {
        advance(INTERVAL.multipliedBy(3));
        stallLog.failed(NO_LEADER);
        stallLog.accepted();
        assertTrue(records.isEmpty(), "até 3 intervalos é transitório");
        assertTrue(stallLog.everAccepted());
    }

    @Test
    void falhaLongaAvisaComOMotivoNoMaximoUmaVezPorMinutoEUmaLinhaNaVolta() {
        assertFalse(stallLog.everAccepted());
        advance(Duration.ofSeconds(31));
        stallLog.failed(NO_LEADER);
        advance(Duration.ofSeconds(59));
        stallLog.failed(NO_LEADER);
        assertEquals(1, records.size(), "no máximo um aviso por minuto");
        advance(Duration.ofSeconds(1));
        stallLog.failed(new IllegalStateException("líder ainda sincronizando ngrrd.nodes"));
        assertEquals(2, records.size());
        assertEquals(Level.WARNING, records.get(0).getLevel());
        assertEquals("NGRRD_STATUS_REPORT_STALLED nodeId=storage-a paradoMs=31000 registrado=false motivo=" + NO_LEADER,
                records.get(0).getMessage());
        assertTrue(records.get(1).getMessage().contains("paradoMs=91000"), records.get(1).getMessage());
        assertTrue(records.get(1).getMessage().contains("sincronizando"), "o motivo é o da última falha");

        advance(Duration.ofSeconds(2));
        stallLog.accepted();
        stallLog.accepted();
        assertEquals(3, records.size(), "uma linha só na volta");
        assertEquals(Level.INFO, records.get(2).getLevel());
        assertEquals("NGRRD_STATUS_REPORT_RESUMED nodeId=storage-a paradoMs=93000", records.get(2).getMessage());
    }

    @Test
    void prazoContaDoUltimoRelatorioAceito() {
        advance(Duration.ofSeconds(25));
        stallLog.accepted();
        advance(Duration.ofSeconds(30));
        stallLog.failed(NO_LEADER);
        assertTrue(records.isEmpty());
        advance(Duration.ofSeconds(1));
        stallLog.failed(NO_LEADER);
        assertEquals(1, records.size());
        assertTrue(records.getFirst().getMessage().contains("registrado=true"), records.getFirst().getMessage());
    }
}
