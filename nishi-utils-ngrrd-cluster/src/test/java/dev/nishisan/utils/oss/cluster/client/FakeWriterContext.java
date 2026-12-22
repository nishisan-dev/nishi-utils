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

import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;

import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

/**
 * {@link WriterContext} de teste: época, admissão, reabertura e troca de dono configuráveis, e os avisos do dispatcher
 * registrados. Por padrão admite, sem época, e "reabre" qualquer série com sucesso.
 */
final class FakeWriterContext implements WriterContext {

    /** Aviso de terminal recebido. */
    record Terminal(String seriesKey, String generation, NgrrdClusterException failure, long fencedEpoch) { }

    /** Aviso de troca de dono recebido. */
    record OwnerChange(String seriesKey, String generation, String owner, boolean fencingConfirmed) { }

    private volatile boolean admissible = true;
    private volatile long epoch;
    private volatile boolean pinsGeneration = true;
    private volatile Predicate<String> reopener = key -> true;
    private volatile BiConsumer<String, String> ownerListener = (key, owner) -> { };
    private volatile Runnable terminalListener = () -> { };
    // Fila, e não lista copiada a cada escrita: os testes de concorrência registram milhares de avisos.
    private final Queue<Terminal> terminals = new ConcurrentLinkedQueue<>();
    private final Queue<OwnerChange> ownerChanges = new ConcurrentLinkedQueue<>();
    private final Queue<String> reopens = new ConcurrentLinkedQueue<>();
    private final Queue<String> confirmedOwners = new ConcurrentLinkedQueue<>();

    /** Gancho do dispatcher que registra em {@code failures} cada terminal avisado, com ou sem contexto na rota. */
    static WriteDispatcher.RouteProbe recordingTerminals(Collection<NgrrdClusterException> failures) {
        return new WriteDispatcher.RouteProbe() {
            @Override
            public void beforeTerminal(String seriesKey, NgrrdClusterException failure) {
                failures.add(failure);
            }
        };
    }

    /** Época das próximas admissões (e da reabertura); devolve {@code this} para uso em linha. */
    FakeWriterContext epoch(long newEpoch) {
        this.epoch = newEpoch;
        return this;
    }

    /** Contexto sem geração fixa, como a escrita direta. */
    FakeWriterContext unpinned() {
        this.pinsGeneration = false;
        return this;
    }

    FakeWriterContext reopener(Predicate<String> newReopener) {
        this.reopener = newReopener;
        return this;
    }

    FakeWriterContext onOwner(BiConsumer<String, String> listener) {
        this.ownerListener = listener;
        return this;
    }

    /** Roda dentro de cada aviso de terminal, na thread que avisa. */
    FakeWriterContext onTerminal(Runnable listener) {
        this.terminalListener = listener;
        return this;
    }

    /** Deixa de admitir, como um handle fechado. */
    void close() {
        admissible = false;
    }

    List<Terminal> terminals() {
        return List.copyOf(terminals);
    }

    List<OwnerChange> ownerChanges() {
        return List.copyOf(ownerChanges);
    }

    List<String> reopens() {
        return List.copyOf(reopens);
    }

    /**
     * Donos avisados por {@link #onOwnerConfirmed}, na ordem, inclusive os que um contexto real descartaria; o contexto
     * não os lembra em {@link #openedOn}.
     */
    List<String> confirmedOwners() {
        return List.copyOf(confirmedOwners);
    }

    @Override
    public boolean openedOn(String owner) {
        return false;
    }

    @Override
    public void onOwnerConfirmed(String seriesKey, String generation, String owner) {
        confirmedOwners.add(owner);
    }

    @Override
    public boolean admissible() {
        return admissible;
    }

    @Override
    public long writerEpoch() {
        return epoch;
    }

    @Override
    public boolean pinsGeneration() {
        return pinsGeneration;
    }

    @Override
    public boolean reopen(String seriesKey) {
        reopens.add(seriesKey);
        return reopener.test(seriesKey);
    }

    @Override
    public void onTerminal(String seriesKey, String generation, NgrrdClusterException failure, long fencedEpoch) {
        terminals.add(new Terminal(seriesKey, generation, failure, fencedEpoch));
        terminalListener.run();
    }

    @Override
    public void onOwnerChanged(String seriesKey, String generation, String owner, boolean fencingConfirmed,
            String supersededOwner) {
        ownerChanges.add(new OwnerChange(seriesKey, generation, owner, fencingConfirmed));
        ownerListener.accept(seriesKey, owner);
    }
}
