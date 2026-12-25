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

import dev.nishisan.utils.oss.cluster.api.RouteMetrics;

/**
 * Contadores de {@link RouteMetrics} que só a escrita direta produz. O cliente ainda não a monta e usa
 * {@link #NOT_MOUNTED}, que responde zero; {@link RouteResolver} já conta os três primeiros. Os métodos não têm
 * implementação padrão, para que a fonte de verdade não possa esquecer um deles e publicá-lo em zero.
 */
interface DirectWriteCounters {

    /** O cliente não oferece escrita direta: nada a contar. */
    DirectWriteCounters NOT_MOUNTED = new DirectWriteCounters() {
        @Override
        public long lookupBatches() {
            return 0L;
        }

        @Override
        public long lookupKeys() {
            return 0L;
        }

        @Override
        public long created() {
            return 0L;
        }

        @Override
        public int unreportedFailures() {
            return 0;
        }

        @Override
        public long samples() {
            return 0L;
        }
    };

    /** {@code routes.lookupBatches}. */
    long lookupBatches();

    /** {@code routes.lookupKeys}. */
    long lookupKeys();

    /** {@code routes.created}. */
    long created();

    /** {@code routes.unreportedFailures}. */
    int unreportedFailures();

    /** {@code directWrite.samples}. */
    long samples();
}
