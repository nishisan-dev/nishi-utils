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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.TimeUnit;

/**
 * Nó que volta com um volume antigo (esquecido ou restaurado) não pode votar com o teto velho (8.16.0, A1). Só usa
 * a API que já existia antes da admissão de votantes, para poder rodar também contra as versões anteriores.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WriterEpochReadmissionTest extends WriterEpochLeaderFixture {

    /**
     * Contraexemplo da revisão: forget de T com {@code SYNC} em {A, B}; A e B aceitam até m2 com C atrasado em
     * m < m2; T volta com o volume antigo; troca de líder; o líder novo faz forget de A; acquire. Nenhum valor
     * pode se repetir.
     */
    @Test
    void noQueVoltaComVolumeAntigoNaoVotaComOTetoVelho() {
        WriterEpochFixtures.History history = new WriterEpochFixtures.History();
        Node leaderA = leader(A);
        registerAll(leaderA);
        acquire(leaderA, history, 10);
        long tBeforeForget = voters.states.get(T).ceiling();

        crash(T);
        forget(leaderA, T);
        voters.down.add(C);
        acquire(leaderA, history, 10);
        voters.down.remove(C);

        // T volta com o volume de antes do forget e se registra de novo.
        restart(T, tBeforeForget);
        report(leaderA, T);

        // Troca de líder para B; A cai e é esquecido. B responde devagar: as leituras pegam C e T primeiro.
        crash(A);
        Node leaderB = leader(B);
        voters.slowMillis.put(B, 300L);
        forget(leaderB, A);
        acquire(leaderB, history, 10);

        history.assertLinearizable();
    }

    /** Forget de T, T volta com o volume antigo, forget de outro nó, troca de líder e acquire: nada se repete. */
    @Test
    void esquecerOutroNoDepoisDaVoltaComVolumeAntigoNaoRepeteEpoca() {
        WriterEpochFixtures.History history = new WriterEpochFixtures.History();
        Node leaderA = leader(A);
        registerAll(leaderA);
        acquire(leaderA, history, 10);
        long tBeforeForget = voters.states.get(T).ceiling();

        crash(T);
        forget(leaderA, T);
        voters.down.add(C);
        acquire(leaderA, history, 10);

        restart(T, tBeforeForget);
        report(leaderA, T);
        crash(C);
        forget(leaderA, C);

        crash(A);
        Node leaderB = leader(B);
        voters.slowMillis.put(B, 300L);
        acquire(leaderB, history, 10);

        history.assertLinearizable();
    }
}
