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
 * Acesso dos testes de outros pacotes aos ganchos package-private de {@link NgrrdStorageNode}, {@link BindingCommitter},
 * {@link SeriesLifecycleJournal}, {@link CustodyWorker}, {@link SeriesDeleteHandler} e {@link LocalReconciler}.
 */
public final class NodeTestHooks {

    private NodeTestHooks() {
    }

    /** Queda abrupta simulada: ver {@code NgrrdStorageNode#closeAbruptly()}. */
    public static void closeAbruptly(NgrrdStorageNode node) {
        node.closeAbruptly();
    }

    /** Instala (ou remove, com {@code null}) o gancho que roda antes de cada janela do commit em grupo. */
    public static void beforeCommitWindow(BindingCommitter committer, Runnable hook) {
        committer.beforeCommitWindow = hook;
    }

    /** Instala (ou remove, com {@code null}) o gancho que roda sob o lock do journal, entre o append e o force. */
    public static void beforeJournalForce(SeriesLifecycleJournal journal, Runnable hook) {
        journal.beforeForce = hook;
    }

    /** Teto da espera do {@link CustodyWorker#close()}. */
    public static void closeTimeout(CustodyWorker worker, java.time.Duration timeout) {
        worker.closeTimeoutForTests(timeout);
    }

    /** Teto da espera do {@link SeriesDeleteHandler#close()}. */
    public static void closeTimeout(SeriesDeleteHandler handler, java.time.Duration timeout) {
        handler.closeTimeoutForTests(timeout);
    }

    /** Teto da espera do {@link LocalReconciler#close()}. */
    public static void closeTimeout(LocalReconciler reconciler, java.time.Duration timeout) {
        reconciler.closeTimeoutForTests(timeout);
    }
}
