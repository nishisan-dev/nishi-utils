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
 * Uma faixa do spill: um FIFO de amostras, do mais antigo para o mais novo {@code bloco da cabeça → regravados →
 * bloco da varredura → blocos em disco → cauda em memória}, com a contagem por rota e o estado da varredura dela. As
 * regras de quem entra e quem sai ficam em {@link NodeSpill}.
 *
 * <p><strong>Duas leituras.</strong> A cabeça sai pela frente da faixa. Uma varredura lê mais adiante, sem parar a
 * cabeça: os blocos lidos que precisam ficar vão, na mesma ordem, para uma lista à parte ({@link #appendRewritten}), de
 * onde a cabeça lê enquanto a varredura segue. Assim, ela nunca volta ao começo porque o nó da cabeça voltou a andar.
 * {@link #finishSweep} junta os regravados na frente dos ainda não lidos.</p>
 *
 * <p>Só volta para o disco o que a varredura leu dele. O bloco que já estava na cabeça quando ela começou continua em
 * memória ({@link #returnKeptToHead}), assim como a cauda.</p>
 *
 * <p>Os blocos em disco ficam em pedaços do {@link SpillChunkStore}: grava no último, lê do primeiro e apaga cada
 * pedaço inteiro quando o último bloco dele é lido. Não há compactação: o desperdício é a parte já lida dos pedaços em
 * leitura, no máximo dois por faixa (o da cabeça e o da varredura). Para isso valer depois da varredura, ela começa
 * cada trecho fechando o último pedaço ({@link #startSweep}, {@link #extendSweep}) e lê até o fim dele.</p>
 *
 * <p>Não é thread-safe: só a thread do spill usa esta classe.</p>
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

    /** Bloco da cabeça, com ao menos uma amostra por sair, ou {@code null}. */
    private Hand front;
    private List<Sample> tail = new ArrayList<>();
    /** A cauda codificada, ou {@code null} se ela mudou desde a última codificação. */
    private byte[] encodedTail;
    private final Map<Long, Integer> samplesByRoute = new HashMap<>();
    private long samples;

    private boolean sweeping;
    /** Blocos não lidos que ainda são desta varredura. */
    private int sweepBlocks;
    /** Blocos não lidos no começo do trecho atual dela ({@link #extendSweep}). */
    private int sweepSpan;
    /** Bloco da varredura, até o que ficou dele ser regravado, ou {@code null}. */
    private Hand swept;
    private final Set<Long> keptRoutes = new HashSet<>();
    private final List<Sample> keptSamples = new ArrayList<>();

    /**
     * Amostras em memória, de {@code cursor} em diante. {@code recordBytes} é o que o bloco ocupava em disco, se a
     * varredura o leu para regravar o que ficar dele, ou zero se o que ficar volta para a cabeça, sem gravação.
     */
    private static final class Hand {
        private final List<Sample> block;
        private final long tsBase;
        private final long recordBytes;
        private int cursor;

        private Hand(List<Sample> block, long tsBase, long recordBytes) {
            this.block = block;
            this.tsBase = tsBase;
            this.recordBytes = recordBytes;
        }

        private Sample current() {
            return cursor < block.size() ? block.get(cursor) : null;
        }

        private List<Sample> rest() {
            return block.subList(cursor, block.size());
        }
    }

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

    /** Amostras da rota na faixa. */
    int samplesOf(long routeId) {
        return samplesByRoute.getOrDefault(routeId, 0);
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

    // ------------------------------------------------------------------ cabeça e cauda

    /** A primeira amostra da faixa, ou {@code null} se é preciso ler um bloco antes. */
    Sample head() {
        return front == null ? null : front.current();
    }

    /** A primeira amostra saiu da faixa. */
    void removeHead() {
        removed(front.current());
        front.cursor++;
        if (front.current() == null) {
            front = null;
        }
    }

    void setHead(List<Sample> block) {
        front = new Hand(block, 0L, 0L);
    }

    /** A cabeça tem bloco em disco para ler: um regravado ou, sem varredura em curso, um não lido. */
    boolean hasHeadBlock() {
        return rewrittenBlocks > 0 || (!sweeping && unreadBlocks > 0);
    }

    /**
     * Com a varredura parada no meio de um bloco e nada regravado à frente, põe na cabeça o que já ficou dele;
     * {@code false} se não há.
     */
    boolean takeKept() {
        if (rewrittenBlocks > 0 || keptSamples.isEmpty()) {
            return false;
        }
        setHead(new ArrayList<>(keptSamples));
        keptSamples.clear();
        return true;
    }

    /** Põe na cabeça a cauda em memória; {@code false} sem cauda. Só sem varredura e sem bloco em disco. */
    boolean takeTail() {
        if (tail.isEmpty()) {
            return false;
        }
        setHead(tail);
        clearTail();
        return true;
    }

    /** Põe a amostra no fim da faixa, em memória. */
    void addToTail(Sample sample) {
        tail.add(sample);
        encodedTail = null;
        added(sample);
    }

    /** A amostra {@code index} da cauda saiu da faixa. */
    void removeFromTail(int index) {
        removed(tail.remove(index));
        encodedTail = null;
    }

    /** A cauda, não vazia, num bloco; codificada uma vez só enquanto espera por espaço em disco. */
    byte[] encodedTail() {
        if (encodedTail == null) {
            encodedTail = SpillBlockCodec.encode(tail);
        }
        return encodedTail;
    }

    List<Sample> tail() {
        return tail;
    }

    /** A cauda foi gravada em disco ou passou para a cabeça. */
    void clearTail() {
        tail = new ArrayList<>();
        encodedTail = null;
    }

    /** Não há bloco por ler entre a varredura e a cauda. */
    boolean isTailNext() {
        return unreadBlocks == 0;
    }

    // ------------------------------------------------------------------ disco

    /** Blocos em disco, com os regravados. */
    int blocks() {
        return unreadBlocks + rewrittenBlocks;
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

    /** Lê o próximo bloco da cabeça ({@link #hasHeadBlock}). */
    byte[] pollHead() throws IOException {
        if (rewrittenBlocks > 0) {
            byte[] block = poll(rewritten);
            rewrittenBlocks--;
            return block;
        }
        byte[] block = poll(unread);
        unreadBlocks--;
        return block;
    }

    /** Lê o próximo bloco da varredura ({@link #hasBlocksToSweep}). */
    byte[] pollSweep() throws IOException {
        byte[] block = poll(unread);
        unreadBlocks--;
        sweepBlocks--;
        return block;
    }

    /** Lê o primeiro bloco da lista e apaga o pedaço dele se era o último gravado nele. */
    private byte[] poll(Deque<Chunk> chunks) throws IOException {
        Chunk first = chunks.peekFirst();
        if (first == null) {
            throw new IOException("spill sem o bloco esperado (" + blocks() + " pendentes)");
        }
        byte[] block = store.read(first);
        if (first.unreadBlocks() == 0) {
            chunks.pollFirst();
            store.delete(first);
        }
        return block;
    }

    // ------------------------------------------------------------------ varredura

    boolean isSweeping() {
        return sweeping;
    }

    /**
     * Começa uma varredura do bloco da cabeça e dos blocos em disco agora; o que for gravado depois só entra por
     * {@link #extendSweep}. A cabeça passa a ler o que a varredura deixa para trás.
     */
    void startSweep() {
        sweeping = true;
        swept = front;
        front = null;
        startSpan();
    }

    /**
     * Lido o trecho atual, acrescenta à varredura o que foi gravado enquanto ela o lia, se for até metade dele;
     * {@code false} se ela termina aqui. Como cada trecho tem no máximo metade do anterior, a varredura inteira lê
     * menos do dobro do que havia no começo dela, seja qual for o ritmo das gravações.
     */
    boolean extendSweep() {
        if (unreadBlocks == 0 || unreadBlocks > sweepSpan / 2) {
            return false;
        }
        startSpan();
        return true;
    }

    private void startSpan() {
        sweepSpan = unreadBlocks;
        sweepBlocks = unreadBlocks;
        tailClosed = true;
    }

    /** Ainda há bloco em disco para esta varredura ler. */
    boolean hasBlocksToSweep() {
        return sweepBlocks > 0;
    }

    /** A próxima amostra da varredura, ou {@code null} se o bloco dela acabou. */
    Sample sweepHead() {
        return swept == null ? null : swept.current();
    }

    void setSweepHead(List<Sample> block, long tsBase, long recordBytes) {
        swept = new Hand(block, tsBase, recordBytes);
    }

    /** Bytes em disco do bloco da varredura, que volta para lá; zero para o que era da cabeça. */
    long sweepRecordBytes() {
        return swept == null ? 0L : swept.recordBytes;
    }

    /** A amostra da varredura saiu da faixa. */
    void removeSweepHead() {
        removed(swept.current());
        swept.cursor++;
    }

    /** A amostra da varredura fica: é regravada, e as seguintes da mesma rota também. */
    void keepSweepHead() {
        Sample sample = swept.current();
        keep(sample.routeId());
        keptSamples.add(sample);
        swept.cursor++;
    }

    /** Uma amostra da rota fica na faixa nesta varredura. */
    void keep(long routeId) {
        keptRoutes.add(routeId);
    }

    /** A rota já teve amostra regravada nesta varredura: as seguintes também têm de ser. */
    boolean isKept(long routeId) {
        return keptRoutes.contains(routeId);
    }

    /** O que ficou do bloco da varredura, à espera de {@link #appendRewritten}. */
    List<Sample> keptSamples() {
        return keptSamples;
    }

    /** {@link #keptSamples()} codificadas com a base e a ordem do bloco de origem; nunca maiores que ele. */
    byte[] encodeKept() {
        return SpillBlockCodec.encode(keptSamples, swept.tsBase, swept.block);
    }

    /**
     * O que ficou da mão que era da cabeça volta para ela, atrás do que a cabeça já pegou ({@link #takeKept}). Nada foi
     * regravado ainda, então continua à frente de tudo.
     */
    void returnKeptToHead() {
        if (!keptSamples.isEmpty()) {
            List<Sample> block = new ArrayList<>(memory());
            block.addAll(keptSamples);
            setHead(block);
        }
    }

    /** Guarda, atrás dos já regravados, o bloco com o que ficou do bloco da varredura. */
    void appendRewritten(byte[] block) throws IOException {
        Chunk last = rewritten.peekLast();
        if (last == null || last.isFull()) {
            last = store.create(chunkBytes.getAsLong());
            rewritten.addLast(last);
        }
        store.append(last, block);
        rewrittenBlocks++;
    }

    /** O bloco da varredura terminou, com o que ficou dele já regravado. */
    void releaseSweepHand() {
        swept = null;
        keptSamples.clear();
    }

    /** Fim da varredura: os regravados voltam para a frente dos não lidos. */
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
        List<Sample> rest = new ArrayList<>(memory());
        rest.addAll(keptSamples);
        if (swept != null) {
            rest.addAll(swept.rest());
        }
        rest.addAll(tail);
        unread.clear();
        rewritten.clear();
        unreadBlocks = 0;
        rewrittenBlocks = 0;
        sweeping = false;
        sweepBlocks = 0;
        swept = null;
        tailClosed = false;
        keptRoutes.clear();
        keptSamples.clear();
        clearTail();
        replaceMemory(rest);
    }

    /** O bloco da cabeça; depois de {@link #loseDisk()}, tudo o que a faixa tem, do mais antigo para o mais novo. */
    List<Sample> memory() {
        return front == null ? List.of() : front.rest();
    }

    /** Troca o conteúdo da faixa por {@code rest}; só depois de {@link #loseDisk()}. */
    void replaceMemory(List<Sample> rest) {
        samplesByRoute.clear();
        samples = 0L;
        for (Sample sample : rest) {
            added(sample);
        }
        if (rest.isEmpty()) {
            front = null;
        } else {
            setHead(rest);
        }
    }
}
