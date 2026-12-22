/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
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

import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import dev.nishisan.utils.ngrid.common.SyncResponsePayload;

import java.io.IOException;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.fail;

/**
 * Apoio dos testes da 8.16.0 que protegem um tópico local contra o snapshot de rótulo 0 (F1, F7) e do
 * replay reduzido do incidente: handler com estado em lista, captura de log, quadros de relay e espera.
 */
final class TopicHoldTestSupport {

    private TopicHoldTestSupport() {
    }

    /** Quadros de relay {@code first..last} do tópico, com payload {@code prefix + seq}. */
    static List<byte[]> frames(String topic, long epoch, NodeId origin, int first, int last, String prefix) {
        List<byte[]> out = new ArrayList<>();
        for (int seq = first; seq <= last; seq++) {
            out.add(RelayEntryCodec.encode(new RelayEntry(epoch, seq, topic, UUID.nameUUIDFromBytes(
                    (origin + ":" + topic + ":" + seq).getBytes(StandardCharsets.UTF_8)),
                    (prefix + seq).getBytes(StandardCharsets.UTF_8))));
        }
        return out;
    }

    /** Payloads {@code prefix + first .. prefix + last}, como o handler os guarda. */
    static List<String> payloads(int first, int last, String prefix) {
        List<String> out = new ArrayList<>();
        for (int seq = first; seq <= last; seq++) {
            out.add(prefix + seq);
        }
        return out;
    }

    /** Grava {@code sequence-state.dat} com a fronteira aplicada de cada tópico. */
    static void writeSequenceState(Path dataDir, Map<String, Long> appliedByTopic) throws IOException {
        Map<String, Long> persisted = new HashMap<>();
        long global = 0L;
        for (Map.Entry<String, Long> e : appliedByTopic.entrySet()) {
            persisted.put(e.getKey(), e.getValue() + 1L);
            persisted.put("_topic:" + e.getKey(), e.getValue());
            global = Math.max(global, e.getValue());
        }
        persisted.put("_global", global);
        try (ObjectOutputStream out = new ObjectOutputStream(Files.newOutputStream(dataDir.resolve("sequence-state.dat")))) {
            out.writeObject(persisted);
        }
    }

    /** Fronteira aplicada do tópico ({@code nextExpected - 1}). */
    static long frontier(ReplicationManager manager, String topic) {
        return status(manager, topic).nextExpectedSequence() - 1L;
    }

    static ReplicationManager.TopicReplicationStatus status(ReplicationManager manager, String topic) {
        return manager.getTopicReplicationStatuses().get(topic);
    }

    /** {@code SYNC_REQUEST} enviados para o tópico (chunk 0). */
    static int syncRequests(ScriptedTransport transport, String topic) {
        int count = 0;
        for (ClusterMessage m : transport.sentOfType(MessageType.SYNC_REQUEST)) {
            SyncRequestPayload p = m.payload(SyncRequestPayload.class);
            if (p.topic().equals(topic) && p.chunkIndex() == 0) {
                count++;
            }
        }
        return count;
    }

    /** Espera o {@code n}-ésimo {@code SYNC_REQUEST} do tópico e o responde com o rótulo e os dados dados. */
    static void serveSyncRequest(ScriptedTransport transport, NodeId leader, String topic, int n, long label,
                                 Object data) throws InterruptedException {
        awaitCondition(() -> syncRequests(transport, topic) >= n, 10_000,
                "o nó deve enviar o " + n + "º SYNC_REQUEST de " + topic);
        transport.deliver(ScriptedTransport.syncResponse(transport.sentOfType(MessageType.SYNC_REQUEST), leader,
                new SyncResponsePayload(topic, label, data)));
    }

    /**
     * Espera o cutover do snapshot terminar. O desarme do bootstrap é o começo dele: a autorização do operador, a
     * fronteira, o op-log e o cursor só mudam depois. A cadeia de sync só é liberada no fim, então as duas condições,
     * nesta ordem, garantem que tudo já foi reancorado.
     */
    static void awaitSnapshotInstalled(ReplicationManager manager, String topic, long timeoutMs, String message)
            throws InterruptedException {
        awaitCondition(() -> !status(manager, topic).relayPendingBootstrap() && !status(manager, topic).syncing(),
                timeoutMs, message);
    }

    static void awaitCondition(BooleanSupplier condition, long timeoutMs, String message) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20);
        }
        fail(message);
    }

    /**
     * Handler com estado em lista: aplica payloads em texto, serve e instala snapshot como {@code List<String>}
     * e registra cada {@code resetState}.
     */
    static final class ListHandler implements ReplicationHandler {
        final List<String> entries = new CopyOnWriteArrayList<>();
        final AtomicInteger resets = new AtomicInteger();
        final AtomicBoolean failApply = new AtomicBoolean();
        final AtomicBoolean failNextInstall = new AtomicBoolean();
        volatile boolean restoredState = true;

        @Override
        public boolean hasRestoredState() {
            return restoredState;
        }

        @Override
        public void apply(UUID operationId, Object payload) {
            if (failApply.get()) {
                throw new IllegalStateException("apply bloqueado pelo teste");
            }
            entries.add(new String((byte[]) payload, StandardCharsets.UTF_8));
        }

        @Override
        public Object getSnapshot() {
            return List.copyOf(entries);
        }

        /** Chamado no início de cada {@code resetState}, antes de limpar o estado. */
        volatile Runnable beforeReset;

        @Override
        public void resetState() {
            Runnable hook = beforeReset;
            if (hook != null) {
                hook.run();
            }
            resets.incrementAndGet();
            if (transactional) {
                preReset = List.copyOf(entries);
            }
            entries.clear();
        }

        /** Instalação transacional, como a de um mapa: o reset guarda a imagem e o abort a devolve. */
        volatile boolean transactional;
        private volatile List<String> preReset;

        @Override
        public boolean usesTransactionalSnapshotInstallation() {
            return transactional;
        }

        @Override
        public boolean onSnapshotAborted() {
            if (!transactional) {
                return false;
            }
            List<String> image = preReset;
            if (image != null) {
                entries.clear();
                entries.addAll(image);
                preReset = null;
            }
            return true;
        }

        @Override
        public void onSnapshotCommitted() {
            preReset = null;
        }

        /** Chamado no checkpoint final da instalação ({@code onSnapshotInstalled}); o teste pode segurá-lo. */
        volatile Runnable onInstalled;

        @Override
        public void onSnapshotInstalled() {
            Runnable hook = onInstalled;
            if (hook != null) {
                hook.run();
            }
        }

        @Override
        public void installSnapshot(Object snapshot) {
            if (failNextInstall.getAndSet(false)) {
                throw new IllegalStateException("instalação interrompida pelo teste");
            }
            if (snapshot instanceof List<?> list) {
                for (Object o : list) {
                    entries.add(String.valueOf(o));
                }
            }
        }
    }

    /** Captura os registros de log do {@link ReplicationManager}. */
    static final class LogCapture extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(ReplicationManager.class.getName());
        private final List<LogRecord> records = new CopyOnWriteArrayList<>();

        static LogCapture attach() {
            LogCapture capture = new LogCapture();
            capture.logger.addHandler(capture);
            return capture;
        }

        /** Registros no nível dado cuja mensagem contém o texto. */
        int count(Level level, String text) {
            int n = 0;
            for (LogRecord record : records) {
                if (record.getLevel().equals(level) && record.getMessage() != null
                        && record.getMessage().contains(text)) {
                    n++;
                }
            }
            return n;
        }

        boolean contains(Level level, String text) {
            return count(level, text) > 0;
        }

        /** Registros de qualquer nível cuja mensagem contém o texto. */
        int countAny(String text) {
            int n = 0;
            for (LogRecord record : records) {
                if (record.getMessage() != null && record.getMessage().contains(text)) {
                    n++;
                }
            }
            return n;
        }

        @Override
        public void publish(LogRecord record) {
            records.add(record);
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }
}
