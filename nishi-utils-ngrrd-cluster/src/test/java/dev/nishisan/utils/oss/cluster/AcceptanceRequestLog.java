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

package dev.nishisan.utils.oss.cluster;

import dev.nishisan.utils.ngrid.structures.NGridNode;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Registro dos pedidos do transporte que demoram: destino, início, fim, erro, quem pediu e o pedido seguinte da mesma
 * thread. Troca o mapa de pendentes do transporte por um que repassa tudo ao original, sem mudar a produção. Não é uma
 * classe de teste, e só usa o que já existia na v8.15.0.
 */
final class AcceptanceRequestLog {

    /** Propriedade de sistema que liga o registro; o caso de teste a pede com {@code requests=true}. */
    static final String PROPERTY = "acceptance.requests";
    private static final long SLOW_MS = 1_000L;
    private static final int CALLERS = 9;

    private final PrintWriter out;
    /** Último pedido demorado de cada thread, para ligar a tentativa seguinte a ele. */
    private final Map<Long, String> stuckByThread = new ConcurrentHashMap<>();

    private AcceptanceRequestLog(Path file) throws IOException {
        this.out = new PrintWriter(Files.newBufferedWriter(file, StandardCharsets.UTF_8), true);
    }

    /** Liga o registro no transporte do nó, se a propriedade pedir. */
    static void attach(NGridNode node, Path file) {
        if (!Boolean.getBoolean(PROPERTY)) {
            return;
        }
        try {
            Field pending = node.transport().getClass().getDeclaredField("pendingResponses");
            pending.setAccessible(true);
            @SuppressWarnings("unchecked")
            Map<Object, Object> original = (Map<Object, Object>) pending.get(node.transport());
            pending.set(node.transport(), new AcceptanceRequestLog(file).new Recording(original));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private void started(Object id, Object pending) {
        long startedAt = System.currentTimeMillis();
        long thread = Thread.currentThread().threadId();
        String previous = stuckByThread.remove(thread);
        String callers = StackWalker.getInstance().walk(frames -> frames
                .filter(frame -> frame.getClassName().startsWith("dev.nishisan")
                        && !frame.getClassName().contains("AcceptanceRequestLog") && !frame.getClassName().contains("TcpTransport"))
                .limit(CALLERS)
                .map(frame -> frame.getClassName().substring(frame.getClassName().lastIndexOf('.') + 1) + "."
                        + frame.getMethodName() + ":" + frame.getLineNumber())
                .collect(Collectors.joining("<")));
        String destination = String.valueOf(value(pending, "destination"));
        String origin = destination + "\t" + thread + "\t" + callers;
        if (previous != null) {
            out.println("SEGUE\t" + startedAt + "\t" + id + "\t" + origin + "\tapós " + previous);
        }
        ((CompletableFuture<?>) value(pending, "future")).whenComplete((response, error) -> {
            long endedAt = System.currentTimeMillis();
            if (endedAt - startedAt < SLOW_MS) {
                return;
            }
            stuckByThread.put(thread, id + " " + destination);
            out.println("LENTO\t" + startedAt + "\t" + id + "\t" + origin + "\t" + endedAt + "\t" + (endedAt - startedAt) + "\tvia "
                    + value(pending, "via") + "\t" + (error == null ? "ok" : String.valueOf(error).replaceAll("\\s+", " ")));
        });
    }

    private static Object value(Object holder, String name) {
        try {
            Field field = holder.getClass().getDeclaredField(name);
            field.setAccessible(true);
            return field.get(holder);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    /** O mapa original, com o aviso de cada pedido novo. */
    private final class Recording extends AbstractMap<Object, Object> {
        private final Map<Object, Object> original;

        private Recording(Map<Object, Object> original) {
            this.original = original;
        }

        @Override
        public Object put(Object id, Object pending) {
            started(id, pending);
            return original.put(id, pending);
        }

        @Override
        public Object get(Object id) {
            return original.get(id);
        }

        @Override
        public boolean containsKey(Object id) {
            return original.containsKey(id);
        }

        @Override
        public Object remove(Object id) {
            return original.remove(id);
        }

        @Override
        public boolean remove(Object id, Object pending) {
            return original.remove(id, pending);
        }

        @Override
        public int size() {
            return original.size();
        }

        @Override
        public void clear() {
            original.clear();
        }

        @Override
        public Set<Entry<Object, Object>> entrySet() {
            return original.entrySet();
        }
    }
}
