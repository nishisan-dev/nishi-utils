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

/**
 * Componente fechado em duas etapas, sem interromper as próprias threads, que podem estar gravando em disco: uma
 * interrupção durante um append ou {@code force} fecha o {@code FileChannel} para o nó inteiro. O nó sinaliza todos antes da
 * primeira espera, para que parem ao mesmo tempo, e depois os fecha na ordem de sempre, com um prazo comum.
 */
public interface StagedClose extends AutoCloseable {

    /**
     * Sinaliza a parada e volta na hora: nenhum trabalho novo começa, as esperas entre tentativas e por outro nó acordam, e
     * o que está em curso para na próxima checagem. Idempotente.
     */
    void signalClose();

    /**
     * Sinaliza a parada, se preciso, e espera o que está em curso dentro de {@code budget}. Só a primeira chamada
     * espera: uma segunda, mesmo concorrente, volta na hora. Quem fecha o nó a partir de várias threads serializa por fora
     * ({@link CloseGuard}).
     */
    void closeWithin(CloseBudget budget);

    /** Como {@link #closeWithin(CloseBudget)}, com o limite do próprio componente. */
    @Override
    void close();
}
