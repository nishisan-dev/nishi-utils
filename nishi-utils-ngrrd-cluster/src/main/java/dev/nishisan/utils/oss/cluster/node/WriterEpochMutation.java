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
 * Mutantes do registrador de época (8.16.0, §10-2 e §10-4): cada um desliga uma regra do desenho, só para os
 * testes de sensibilidade (model check, roteiros e simulação) mostrarem que a regra é necessária. A produção
 * nunca liga nenhum: o conjunto só é passado pelos construtores de pacote usados nos testes.
 */
enum WriterEpochMutation {
    /** R3 sem a encarnação-alvo no {@code PREPARE{1}} ({@code mut_prepare_noinc}). */
    PREPARE_NO_INCARNATION,
    /** Cerca por ballot da rev. 2.1 em vez da cerca exclusiva pelo par ({@code mut_fence_ballot}). */
    FENCE_BY_BALLOT,
    /** R7 sem o estado esperado ({@code mut_reset_noexpect}). */
    RESET_NO_EXPECTED,
    /** R4/R5 sem a comparação com o teto ({@code accept_ignora_teto}). */
    ACCEPT_IGNORES_CEILING,
    /** R6 confere só o id, não a encarnação ({@code sync_sem_encarnacao}). */
    SYNC_NO_INCARNATION,
    /** R6 sem o piso nem o ballot da configuração ({@code sync_sem_piso}). */
    SYNC_NO_FLOOR,
    /** R2 confere só {@code committed} e o teto, sem linhagem nem slot ({@code promise_sem_mv}). */
    PROMISE_NO_MV,
    /** Etapa 2 do {@code init} sem a verificação de {@code S ∖ E} ({@code mut_noverify}). */
    INIT_NO_VERIFY,
    /** Etapa 2 do {@code init} sem conferir a cerca própria em {@code S ∖ E} (decisão 20). */
    INIT_NO_OWN_FENCE_CHECK,
    /**
     * {@code admit} sem as pré-condições de cerca e de reencarnação, nem a releitura do nó antes do {@code ACCEPT}
     * ({@code mut_admit_noprecheck}).
     */
    ADMIT_NO_PRECHECK,
    /** {@code decide} sem a regra de uma mudança de membro por slot ({@code mut_multichange}). */
    MULTI_CHANGE,
    /** Adota registro não comprometido e faz {@code SYNC} no lugar a partir dele ({@code --naive}). */
    ADOPT_UNCOMMITTED
}
