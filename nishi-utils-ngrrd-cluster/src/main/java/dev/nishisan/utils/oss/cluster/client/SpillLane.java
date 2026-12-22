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

package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.oss.cluster.client.SpillChunkStore.Chunk;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.function.LongSupplier;

/**
 * Fila de blocos em disco, dividida em pedaços do {@link SpillChunkStore}: grava no pedaço da cauda, lê do da cabeça e
 * apaga cada pedaço inteiro quando o último bloco dele é lido. Não há compactação: o desperdício é a parte já lida do
 * pedaço da cabeça.
 *
 * <p>Durante uma varredura, os blocos lidos da cabeça que precisam ficar vão, na mesma ordem, para uma lista à parte
 * ({@link #appendRewritten}); {@link #restoreRewritten} a põe de volta na frente dos ainda não lidos. O resultado é uma
 * fila válida em qualquer ponto da varredura. Não é thread-safe: só a thread do spill usa esta classe.</p>
 */
final class SpillLane {

    private final SpillChunkStore store;
    private final LongSupplier chunkBytes;
    private final Deque<Chunk> unread = new ArrayDeque<>();
    private final Deque<Chunk> rewritten = new ArrayDeque<>();
    private int unreadBlocks;
    private int rewrittenBlocks;

    /** @param chunkBytes tamanho dos pedaços novos, lido a cada pedaço aberto */
    SpillLane(SpillChunkStore store, LongSupplier chunkBytes) {
        this.store = store;
        this.chunkBytes = chunkBytes;
    }

    /** Blocos ainda não lidos, sem os regravados por uma varredura em curso. */
    int unreadBlocks() {
        return unreadBlocks;
    }

    /** Blocos em disco, com os regravados. */
    int blocks() {
        return unreadBlocks + rewrittenBlocks;
    }

    /** Bytes já lidos de pedaços que ainda ocupam o disco. */
    long consumedBytes() {
        long total = 0L;
        for (Chunk chunk : unread) {
            total += chunk.consumedBytes();
        }
        return total;
    }

    void append(byte[] block) throws IOException {
        append(unread, block);
        unreadBlocks++;
    }

    /** Lê o bloco da cabeça e apaga o pedaço dele se era o último. */
    byte[] poll() throws IOException {
        Chunk head = unread.peekFirst();
        if (head == null) {
            throw new IOException("spill sem o bloco esperado (" + unreadBlocks + " pendentes)");
        }
        byte[] block = store.read(head);
        unreadBlocks--;
        if (head.unreadBlocks() == 0) {
            unread.pollFirst();
            store.delete(head);
        }
        return block;
    }

    /** Guarda, atrás dos já regravados, um bloco que a varredura leu e que tem de ficar. */
    void appendRewritten(byte[] block) throws IOException {
        append(rewritten, block);
        rewrittenBlocks++;
    }

    /** Fim ou interrupção de uma varredura: os regravados voltam para a frente dos não lidos. */
    void restoreRewritten() {
        for (Iterator<Chunk> it = rewritten.descendingIterator(); it.hasNext(); ) {
            unread.addFirst(it.next());
        }
        rewritten.clear();
        unreadBlocks += rewrittenBlocks;
        rewrittenBlocks = 0;
    }

    /** Esquece os blocos, dados como perdidos; os arquivos são do {@link SpillChunkStore}. */
    void clear() {
        unread.clear();
        rewritten.clear();
        unreadBlocks = 0;
        rewrittenBlocks = 0;
    }

    private void append(Deque<Chunk> target, byte[] block) throws IOException {
        Chunk tail = target.peekLast();
        if (tail == null || tail.isFull()) {
            tail = store.create(chunkBytes.getAsLong());
            target.addLast(tail);
        }
        store.append(tail, block);
    }
}
