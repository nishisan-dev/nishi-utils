package dev.nishisan.utils.oss.cluster.node;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

/** Q2 (8.16.0): detecção, só com contagem e aviso, de chaves de série com barra na borda. */
class SeriesKeyAuditTest {

    @Test
    void classificaABordaComBarra() {
        assertEquals("leading", SeriesKeyAudit.slashEdge("/a/b"));
        assertEquals("trailing", SeriesKeyAudit.slashEdge("a/b/"));
        assertEquals("emptySegment", SeriesKeyAudit.slashEdge("a//b"));
        assertNull(SeriesKeyAudit.slashEdge("device:1/iface:2"));
        assertNull(SeriesKeyAudit.slashEdge("plain"));
        assertNull(SeriesKeyAudit.slashEdge(""));
        assertNull(SeriesKeyAudit.slashEdge(null));
    }

    @Test
    void contaTodaOcorrenciaEAvisaNoMaximoUmaVezPorMinuto() {
        long[] now = {1_000_000L};
        Clock clock = new Clock() {
            @Override public ZoneId getZone() { return ZoneId.of("UTC"); }
            @Override public Clock withZone(ZoneId zone) { return this; }
            @Override public Instant instant() { return Instant.ofEpochMilli(now[0]); }
        };
        SeriesKeyAudit audit = new SeriesKeyAudit(clock);
        List<String> warnings = new CopyOnWriteArrayList<>();
        Logger logger = Logger.getLogger(SeriesKeyAudit.class.getName());
        Handler capture = new Handler() {
            @Override public void publish(LogRecord record) { warnings.add(record.getMessage()); }
            @Override public void flush() { }
            @Override public void close() { }
        };
        logger.addHandler(capture);
        try {
            audit.check("/a", "OPEN");
            audit.check("b/", "PLACE");
            audit.check("ok", "OPEN");
            assertEquals(2L, audit.count());
            assertEquals(2L, audit.metrics().get("seriesKey.slashEdge"));
            assertEquals(1, warnings.size(), warnings.toString());
            assertTrue(warnings.get(0).startsWith("NGRRD_SERIES_KEY_SLASH série=/a comando=OPEN motivo=leading"));
            now[0] += 60_000L;
            audit.check("c//d", "PLACE");
            assertEquals(2, warnings.size());
            assertTrue(warnings.get(1).contains("comando=PLACE motivo=emptySegment total=3"), warnings.get(1));
        } finally {
            logger.removeHandler(capture);
        }
    }

    @Test
    void enderecamentoNaoMuda() {
        // Só detecção nesta versão: a chave física continua a de sempre.
        assertEquals("series//a.ngrr", SeriesObjectKeys.objectKey("series", "/a"));
        assertEquals("series/a/.ngrr", SeriesObjectKeys.objectKey("series", "a/"));
    }
}
