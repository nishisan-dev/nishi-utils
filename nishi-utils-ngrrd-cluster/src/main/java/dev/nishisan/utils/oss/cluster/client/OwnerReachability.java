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

import java.time.Duration;

/**
 * O que {@link RemoteSeriesHandle} e {@link WriteDispatcher} trocam sobre donos inalcançáveis: o handle pergunta se o
 * envio de escritas já deu o nó como inalcançável e avisa o dono que descobriu, para as escritas pendentes da série
 * seguirem para lá pelo ponto único de movimento do dispatcher.
 */
interface OwnerReachability {

    /** Sem dispatcher: nenhum nó é dado como inalcançável e nenhum aviso tem efeito. */
    OwnerReachability NONE = new OwnerReachability() {
        @Override
        public boolean unreachable(String nodeId) {
            return false;
        }

        @Override
        public boolean claimAsk(String nodeId) {
            return false;
        }

        @Override
        public void releaseAsk(String nodeId) {
        }

        @Override
        public long nextAsk() {
            return 0L;
        }

        @Override
        public void leaderConfirmed(String seriesKey, String generation, String ownerNodeId, long ask,
                Duration maxWait) {
        }

        @Override
        public void leaderWithoutOwner(String seriesKey, String generation, long ask) {
        }

        @Override
        public void opened(String seriesKey, String generation, String ownerNodeId, long ask) {
        }
    };

    /** {@code true} enquanto o envio de escritas para {@code nodeId} falha sem resposta. Não bloqueia. */
    boolean unreachable(String nodeId);

    /**
     * Pede uma vaga para consultar o líder <strong>antes</strong> de tentar {@code nodeId}, que está inalcançável. O
     * número de consultas prévias simultâneas por nó é limitado, somados todos os handles do cliente. {@code false} se o
     * nó não está inalcançável ou não há vaga: quem perguntou tenta o nó. Com {@code true}, a vaga volta com
     * {@link #releaseAsk}. Não bloqueia.
     */
    boolean claimAsk(String nodeId);

    /** Devolve a vaga dada por {@link #claimAsk}, no fim da consulta. */
    void releaseAsk(String nodeId);

    /**
     * Número de ordem de uma consulta de dono, tirado <strong>antes</strong> de ela sair: a resposta de uma consulta
     * anterior nunca sobrepõe a de uma posterior.
     */
    long nextAsk();

    /**
     * O líder respondeu {@code ACTIVE(ownerNodeId)} para a série, na consulta {@code ask}. Vale também para o dono
     * atual, que cancela um movimento anotado por uma consulta anterior. Nunca chamar sob lock.
     *
     * @param maxWait o que resta do prazo da operação: teto da espera pela conferência de {@code write.fencing} do dono
     *                novo, numa série com época; estourado, as escritas seguem depois, sem segurar quem chamou
     */
    void leaderConfirmed(String seriesKey, String generation, String ownerNodeId, long ask, Duration maxWait);

    /**
     * O líder respondeu, na consulta {@code ask}, que a série não tem dono {@code ACTIVE}: está migrando, ou ele não a
     * conhece. Não move nada, mas cancela um movimento anotado e um dono confirmado por uma consulta anterior. Nunca
     * chamar sob lock.
     */
    void leaderWithoutOwner(String seriesKey, String generation, long ask);

    /**
     * {@code ownerNodeId} aceitou o {@code OPEN} da geração {@code generation}, com o placement resolvido depois de
     * {@code ask}. Não é palavra do líder: não contraria uma resposta dele. Nunca chamar sob lock.
     */
    void opened(String seriesKey, String generation, String ownerNodeId, long ask);
}
