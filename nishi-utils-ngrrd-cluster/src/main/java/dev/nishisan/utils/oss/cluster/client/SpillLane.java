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

import dev.nishisan.utils.oss.cluster.client.SpillBlockCodec.Sample;
import dev.nishisan.utils.oss.cluster.client.SpillChunkStore.Chunk;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * Uma faixa do spill: um FIFO de amostras, do mais antigo para o mais novo {@code bloco em mão → regravados → blocos
 * em disco → cauda em memória}, com a contagem por rota e o estado da varredura dela. As regras de quem entra e quem
 * sai ficam em {@link NodeSpill}.
 *
 * <p>Os blocos em disco ficam em pedaços do {@link SpillChunkStore}: grava no último, lê do primeiro e apaga cada
 * pedaço inteiro quando o último bloco dele é lido. Não há compactação: o desperdício é a parte já lida do pedaço que
 * está sendo lido, no máximo um por faixa. Para isso valer com varreduras, uma varredura começa fechando o último
 * pedaço ({@link #startSweep}) e só termina num fim de pedaço ({@link #atChunkBoundary}).</p>
 *
 * <p>Durante uma varredura, os blocos lidos que precisam ficar vão, na mesma ordem, para uma lista à parte
 * ({@link #appendRewritten}); {@link #finishSweep} a põe de volta na frente dos ainda não lidos. Não é thread-safe: só
 * a thread do spill usa esta classe.</p>
 */
final class SpillLane {

    private final SpillChunkStore store;
    private final LongSupplier chunkBytes;
    private final Deque<Chunk> unread = new ArrayDeque<>();
    private final Deque<Chunk> rewritten = new ArrayDeque<>();
    private int unreadBlocks;
    private int rewrittenBlocks;
    /** A próxima gravação abre um pedaço, mesmo com espaço no último. */
    private boolean tailClosed;

    private List<Sample> inHand;
    private int cursor;
    private long inHandTsBase;
    private List<Sample> tail = new ArrayList<>();
    private final Map<Long, Integer> samplesByRoute = new HashMap<>();
    private long samples;

    private boolean sweeping;
    private int sweepBlocks;
    private final Set<Long> keptRoutes = new HashSet<>();
    private final List<Sample> keptSamples = new ArrayList<>();

    /** @param chunkBytes tamanho dos pedaços novos, lido a cada pedaço aberto */
    SpillLane(SpillChunkStore store, LongSupplier chunkBytes) {
        this.store = store;
        this.chunkBytes = chunkBytes;
    }

    // ------------------------------------------------------------------ contas

    boolean isEmpty() {
        return samples == 0L;
    }

    /** Amostras na faixa, em disco e em memória. */
    long samples() {
        return samples;
    }

    /** {@code true} se a faixa tem amostra da rota. */
    boolean contains(long routeId) {
        return samplesByRoute.containsKey(routeId);
    }

    /** Rotas com amostra na faixa. */
    Set<Long> routes() {
        return samplesByRoute.keySet();
    }

    /** Uma amostra da rota entrou na faixa. */
    void added(Sample sample) {
        samplesByRoute.merge(sample.routeId(), 1, Integer::sum);
        samples++;
    }

    /** Uma amostra da rota saiu da faixa. */
    private void removed(Sample sample) {
        samplesByRoute.computeIfPresent(sample.routeId(), (ignored, count) -> count == 1 ? null : count - 1);
        samples--;
    }

    // ------------------------------------------------------------------ bloco em mão e cauda

    /** A primeira amostra da faixa, ou {@code null} se é preciso ler um bloco antes. */
    Sample head() {
        return inHand == null ? null : inHand.get(cursor);
    }

    /** A primeira amostra saiu da faixa. */
    void removeHead() {
        removed(inHand.get(cursor));
        advance();
    }

    /** A primeira amostra fica: a varredura a regrava. */
    void keepHead() {
        Sample sample = inHand.get(cursor);
        keptRoutes.add(sample.routeId());
        keptSamples.add(sample);
        advance();
    }

    private void advance() {
        cursor++;
        if (cursor == inHand.size() && !sweeping) {
            inHand = null;
        }
    }

    /** O bloco em mão foi todo percorrido (só numa varredura, que ainda regrava o que ficou dele). */
    boolean handExhausted() {
        return inHand == null || cursor == inHand.size();
    }

    void setInHand(List<Sample> block, long tsBase) {
        inHand = block;
        cursor = 0;
        inHandTsBase = tsBase;
    }

    /** Põe em mão a cauda em memória; {@code false} sem cauda. */
    boolean takeTail() {
        if (tail.isEmpty()) {
            return false;
        }
        setInHand(tail, tail.get(0).write().tsEpochMs());
        tail = new ArrayList<>();
        return true;
    }

    /** Põe a amostra no fim da faixa, em memória. */
    void addToTail(Sample sample) {
        tail.add(sample);
        added(sample);
    }

    List<Sample> tail() {
        return tail;
    }

    /** A cauda foi gravada em disco. */
    void clearTail() {
        tail = new ArrayList<>();
    }

    // ------------------------------------------------------------------ disco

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
        Chunk last = unread.peekLast();
        if (last == null || last.isFull() || tailClosed) {
            last = store.create(chunkBytes.getAsLong());
            unread.addLast(last);
            tailClosed = false;
        }
        store.append(last, block);
        unreadBlocks++;
    }

    /** Lê o primeiro bloco em disco e apaga o pedaço dele se era o último. */
    byte[] poll() throws IOException {
        Chunk head = unread.peekFirst();
        if (head == null) {
            throw new IOException("spill sem o bloco esperado (" + unreadBlocks + " pendentes)");
        }
        byte[] block = store.read(head);
        unreadBlocks--;
        if (sweeping) {
            sweepBlocks--;
        }
        if (head.unreadBlocks() == 0) {
            unread.pollFirst();
            store.delete(head);
        }
        return block;
    }

    // ------------------------------------------------------------------ varredura

    boolean isSweeping() {
        return sweeping;
    }

    /** Começa uma varredura do bloco em mão e dos blocos em disco agora; o que for gravado depois fica fora dela. */
    void startSweep() {
        sweeping = true;
        sweepBlocks = unreadBlocks;
        tailClosed = true;
    }

    /** Ainda há bloco em disco para esta varredura ler. */
    boolean hasBlocksToSweep() {
        return sweepBlocks > 0;
    }

    /** Nenhum pedaço ficou lido pela metade: a varredura pode terminar aqui. */
    boolean atChunkBoundary() {
        return unread.isEmpty() || unread.peekFirst().consumedBytes() == 0L;
    }

    /** A rota já teve amostra regravada nesta varredura: as seguintes também têm de ser. */
    boolean isKept(long routeId) {
        return keptRoutes.contains(routeId);
    }

    /** O que ficou do bloco em mão, à espera de {@link #appendRewritten}. */
    List<Sample> keptSamples() {
        return keptSamples;
    }

    /** {@link #keptSamples()} codificadas com a base e a ordem do bloco de origem, no máximo 13/12 dele. */
    byte[] encodeKept() {
        return SpillBlockCodec.encode(keptSamples, inHandTsBase, inHand);
    }

    /** Guarda, atrás dos já regravados, o bloco com o que ficou do bloco em mão. */
    void appendRewritten(byte[] block) throws IOException {
        Chunk last = rewritten.peekLast();
        if (last == null || last.isFull()) {
            last = store.create(chunkBytes.getAsLong());
            rewritten.addLast(last);
        }
        store.append(last, block);
        rewrittenBlocks++;
    }

    /** O bloco em mão terminou, com o que ficou dele já regravado. */
    void releaseHand() {
        inHand = null;
        cursor = 0;
        keptSamples.clear();
    }

    /** Fim ou interrupção da varredura: os regravados voltam para a frente dos não lidos. */
    void finishSweep() {
        for (Iterator<Chunk> it = rewritten.descendingIterator(); it.hasNext(); ) {
            unread.addFirst(it.next());
        }
        rewritten.clear();
        unreadBlocks += rewrittenBlocks;
        rewrittenBlocks = 0;
        sweeping = false;
        sweepBlocks = 0;
        keptRoutes.clear();
    }

    // ------------------------------------------------------------------ falha

    /** O disco foi perdido: a faixa fica só com o que está em memória, na mesma ordem. Os arquivos são do chamador. */
    void loseDisk() {
        List<Sample> rest = new ArrayList<>(keptSamples);
        if (inHand != null) {
            rest.addAll(inHand.subList(cursor, inHand.size()));
        }
        rest.addAll(tail);
        unread.clear();
        rewritten.clear();
        unreadBlocks = 0;
        rewrittenBlocks = 0;
        sweeping = false;
        sweepBlocks = 0;
        tailClosed = false;
        keptRoutes.clear();
        keptSamples.clear();
        tail = new ArrayList<>();
        replaceMemory(rest);
    }

    /** O que a faixa tem em memória, do mais antigo para o mais novo; só depois de {@link #loseDisk()}. */
    List<Sample> memory() {
        return inHand == null ? List.of() : inHand.subList(cursor, inHand.size());
    }

    /** Troca o conteúdo da faixa por {@code rest}; só depois de {@link #loseDisk()}. */
    void replaceMemory(List<Sample> rest) {
        samplesByRoute.clear();
        samples = 0L;
        for (Sample sample : rest) {
            added(sample);
        }
        if (rest.isEmpty()) {
            inHand = null;
            cursor = 0;
        } else {
            setInHand(rest, rest.get(0).write().tsEpochMs());
        }
    }
}
