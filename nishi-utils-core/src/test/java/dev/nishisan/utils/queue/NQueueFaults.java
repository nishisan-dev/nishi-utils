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
package dev.nishisan.utils.queue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.stream.Stream;

/** Falhas e quedas simuladas nos passos de disco da {@link NQueue}. */
public final class NQueueFaults {

    private NQueueFaults() {
    }

    /** Falha as {@code times} primeiras passagens pelo passo; {@code completed} diz se ele já chegou ao disco. */
    static QueueIoProbe.Hook fail(QueueIoProbe.Step target, boolean completed, int times) {
        AtomicInteger remaining = new AtomicInteger(times);
        return (step, done) -> {
            if (step == target && done == completed && remaining.getAndDecrement() > 0) {
                throw new IOException("falha simulada em " + target + (completed ? " (já no disco)" : ""));
            }
        };
    }

    /** Faz toda gravação de dados falhar, para os testes de outros pacotes; as leituras continuam. */
    public static void failDataWrites(NQueue<?> queue) {
        queue.testSetIoHook(fail(QueueIoProbe.Step.DATA_WRITE, false, Integer.MAX_VALUE));
    }

    /**
     * O disco para de aceitar dados com vários itens confirmados só em memória: a gravação do buffer espera
     * {@code release} e falha, e as seguintes também. Sem a espera, a fila recusaria itens já depois do primeiro.
     */
    public static void failDataWritesAfter(NQueue<?> queue, CountDownLatch release) {
        queue.testSetIoHook((step, completed) -> {
            if (step == QueueIoProbe.Step.DATA_WRITE && !completed) {
                try {
                    if (!release.await(60, TimeUnit.SECONDS)) {
                        throw new IOException("o teste não liberou a gravação");
                    }
                } catch (InterruptedException e) {
                    throw new IOException(e);
                }
                throw new IOException("falha simulada em " + step);
            }
        });
    }

    /** Faz só a próxima gravação de dados falhar. */
    public static void failNextDataWrite(NQueue<?> queue) {
        queue.testSetIoHook(fail(QueueIoProbe.Step.DATA_WRITE, false, 1));
    }

    /** Faz só a próxima gravação dos metadados falhar. */
    public static void failNextMetaWrite(NQueue<?> queue) {
        queue.testSetIoHook(fail(QueueIoProbe.Step.META_WRITE, false, 1));
    }

    /** Faz as {@code times} próximas leituras de dados falharem. */
    public static void failDataReads(NQueue<?> queue, int times) {
        queue.testSetIoHook(fail(QueueIoProbe.Step.DATA_READ, false, times));
    }

    /** Conta as leituras de dados, sem falhar nenhuma. */
    public static void countDataReads(NQueue<?> queue, AtomicLong reads) {
        queue.testSetIoHook((step, completed) -> {
            if (step == QueueIoProbe.Step.DATA_READ && completed) {
                reads.incrementAndGet();
            }
        });
    }

    /**
     * Segura a próxima compactação antes de ela copiar, sem o lock da fila, até {@code release} abrir. A cópia do
     * final, feita com o lock, passa: presa, ela pararia também quem fosse abrir {@code release}.
     */
    public static void holdCompaction(NQueue<?> queue, CountDownLatch release) {
        queue.testSetIoHook((step, completed) -> {
            if (step == QueueIoProbe.Step.COMPACTION_COPY && !completed && !holdsLock(queue)) {
                try {
                    release.await();
                } catch (InterruptedException e) {
                    throw new IOException(e);
                }
            }
        });
    }

    /**
     * Faz a próxima compactação demorar mais do que o {@code close()} espera: a cópia só anda depois de ele desistir
     * e cancelá-la.
     *
     * @return se a compactação chegou a ser cancelada
     */
    public static AtomicBoolean outlastClose(NQueue<?> queue) {
        AtomicBoolean cancelled = new AtomicBoolean();
        queue.testSetIoHook((step, completed) -> {
            if (step == QueueIoProbe.Step.COMPACTION_COPY && !completed && !holdsLock(queue)) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
                while (!queue.testIsCompactionCancelled() && System.nanoTime() < deadline) {
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(20));
                }
                cancelled.set(queue.testIsCompactionCancelled());
            }
        });
        return cancelled;
    }

    /** Se a thread corrente está com o lock da fila. */
    static boolean holdsLock(NQueue<?> queue) {
        try {
            Field lock = NQueue.class.getDeclaredField("lock");
            lock.setAccessible(true);
            return ((ReentrantLock) lock.get(queue)).isHeldByCurrentThread();
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    /** Troca o relógio que carimba os registros e decide vencimento e retenção. */
    public static void setClock(NQueue<?> queue, LongSupplier clock) {
        queue.testSetClock(clock);
    }

    /** Desfaz qualquer das falhas instaladas por esta classe. */
    public static void clear(NQueue<?> queue) {
        queue.testSetIoHook(null);
    }

    /** Põe a fila no modo de buffer em memória por 30 s. */
    public static void stageInMemory(NQueue<?> queue) {
        queue.testActivateMemoryMode(System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
    }

    /** Copia o diretório da fila na primeira passagem pelo passo: é o que uma queda ali deixaria. */
    static QueueIoProbe.Hook crash(QueueIoProbe.Step target, boolean completed, Path queueDir, Path copy) {
        AtomicInteger remaining = new AtomicInteger(1);
        return (step, done) -> {
            if (step == target && done == completed && remaining.getAndDecrement() > 0) {
                copyDirectory(queueDir, copy);
            }
        };
    }

    static void copyDirectory(Path source, Path target) throws IOException {
        Files.createDirectories(target);
        try (Stream<Path> files = Files.list(source)) {
            files.filter(Files::isRegularFile).forEach(file -> {
                try {
                    Files.copy(file, target.resolve(file.getFileName()), StandardCopyOption.REPLACE_EXISTING);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
    }

    /** Os bytes com que a fila grava {@code element}. */
    static byte[] serialize(Object element) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(element);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    static <T> List<T> drain(NQueue<T> queue) throws IOException {
        List<T> items = new ArrayList<>();
        Optional<T> next = queue.poll(0, TimeUnit.MILLISECONDS);
        while (next.isPresent()) {
            items.add(next.get());
            next = queue.poll(0, TimeUnit.MILLISECONDS);
        }
        return items;
    }

    /** Abre, esvazia e fecha a fila {@code name} de {@code baseDir}. */
    static List<String> reopenAndDrain(Path baseDir, String name) throws IOException {
        try (NQueue<String> queue = NQueue.open(baseDir, name, NQueue.Options.defaults())) {
            return drain(queue);
        }
    }
}
