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

import dev.nishisan.utils.oss.cluster.catalog.CatalogService;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.logging.Logger;

/**
 * Limpeza do estado do NGrid que um cliente 8.16 deixou no {@code dataDir} (8.17, §5.3). Apagar só os mapas não basta: o
 * NGrid restaura do disco a posição de cada tópico e segue anunciando a de {@code map:ngrrd.catalog}, mesmo sem o mapa.
 *
 * <p><strong>Não está ligada ao {@code connect}, de propósito.</strong> Um storage node guarda os mesmos nomes no
 * {@code dataDir} dele, e nada no diretório diz de qual dos dois ele é. Apontar um cliente para o diretório de um
 * storage apagaria o catálogo, que pode ser a única cópia. Só pode ser ligada com uma forma confiável de recusar esse
 * caso.</p>
 *
 * <p>O diretório é da aplicação. Só saem nomes conhecidos ({@link #ROOT_DIRECTORIES}, {@link #ROOT_FILES},
 * {@link #KNOWN_MAPS}, {@link #KNOWN_QUEUES}), e {@code maps} e {@code queues} só saem se ficarem vazios. O resto,
 * inclusive {@code spill}, não é listado nem tocado. Links simbólicos não são seguidos: de um nome conhecido que seja um
 * link, só o link sai.</p>
 */
final class ClientDataDirLayout {

    private static final Logger LOGGER = Logger.getLogger(ClientDataDirLayout.class.getName());

    /** Presente quando o diretório já está no layout da 8.17. */
    static final String MARKER = ".ngrrd-client-layout";

    private static final String MAPS = "maps";
    private static final String QUEUES = "queues";
    private static final List<String> ROOT_DIRECTORIES = List.of("replication");
    private static final List<String> ROOT_FILES = List.of("leader-epoch.dat");
    /** Mapas que o cliente 8.16 declarava e o interno do NGrid. */
    private static final List<String> KNOWN_MAPS = List.of(CatalogService.CATALOG_MAP, CatalogService.GEOMETRIES_MAP,
            CatalogService.NODES_MAP, "_ngrid-queue-offsets");
    /** O cliente não declara fila; esta é a que o NGrid cria sozinho. */
    private static final List<String> KNOWN_QUEUES = List.of("default");

    /** Apaga um arquivo, um link ou um diretório vazio. Trocado nos testes para simular falha. */
    @FunctionalInterface
    interface Remover {
        void remove(Path path) throws IOException;
    }

    private final Path dataDir;
    private final Remover remover;
    private final List<String> removed = new ArrayList<>();
    private long removedBytes;

    private ClientDataDirLayout(Path dataDir, Remover remover) {
        this.dataDir = Objects.requireNonNull(dataDir, "dataDir");
        this.remover = Objects.requireNonNull(remover, "remover");
    }

    /**
     * Deixa {@code dataDir}, que tem de existir, no layout da 8.17. Tem de rodar antes de o nó NGrid iniciar.
     *
     * <p>Limpa se falta o marcador ou se há restos do catálogo: um cliente que voltou para a 8.16 tem os dois.</p>
     *
     * @throws UncheckedIOException se algo não pôde ser apagado; o diretório fica sem marcador e a próxima chamada
     *                              repete a limpeza
     */
    static void prepare(Path dataDir) {
        prepare(dataDir, Files::delete);
    }

    static void prepare(Path dataDir, Remover remover) {
        ClientDataDirLayout layout = new ClientDataDirLayout(dataDir, remover);
        try {
            layout.prepare();
        } catch (IOException e) {
            throw new UncheckedIOException("falha ao limpar em " + dataDir + " o estado do NGrid de uma versão anterior"
                    + " do cliente ngrrd (apagados até aqui: " + layout.removed + "); corrija a causa e conecte de novo",
                    e);
        }
    }

    private void prepare() throws IOException {
        Path marker = dataDir.resolve(MARKER);
        if (exists(marker)) {
            if (!hasCatalogReplica()) {
                return;
            }
            // Sai antes da limpeza: se ela parar no meio, depois de apagar o catálogo, só a falta do marcador diz que
            // ainda há o que apagar.
            Files.delete(marker);
        }
        for (String name : ROOT_DIRECTORIES) {
            removeDirectory(Path.of(name));
        }
        for (String name : ROOT_FILES) {
            removeFile(Path.of(name));
        }
        removeKnownChildren(MAPS, KNOWN_MAPS);
        removeKnownChildren(QUEUES, KNOWN_QUEUES);
        Files.writeString(marker, "layout=1\n", StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        if (!removed.isEmpty()) {
            LOGGER.info(() -> "NGRRD_CLIENT_CATALOG_REPLICA_REMOVED bytes=" + removedBytes + " dataDir=" + dataDir
                    + " apagados=" + removed);
        }
    }

    private boolean hasCatalogReplica() {
        Path maps = dataDir.resolve(MAPS);
        return exists(maps.resolve(CatalogService.CATALOG_MAP)) || exists(maps.resolve(CatalogService.GEOMETRIES_MAP));
    }

    private static boolean exists(Path path) {
        return Files.exists(path, LinkOption.NOFOLLOW_LINKS);
    }

    /** Apaga de {@code container} só os {@code names}, e o próprio diretório se nada mais sobrou nele. */
    private void removeKnownChildren(String container, List<String> names) throws IOException {
        Path directory = dataDir.resolve(container);
        if (Files.isSymbolicLink(directory)) {
            removeLink(Path.of(container));
            return;
        }
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        for (String name : names) {
            removeDirectory(Path.of(container, name));
        }
        boolean empty;
        try (DirectoryStream<Path> children = Files.newDirectoryStream(directory)) {
            empty = !children.iterator().hasNext();
        }
        if (empty) {
            remover.remove(directory);
        }
    }

    /** Apaga o diretório {@code relative} inteiro, ou só o link, se for um. Um arquivo comum com esse nome fica. */
    private void removeDirectory(Path relative) throws IOException {
        Path directory = dataDir.resolve(relative);
        if (Files.isSymbolicLink(directory)) {
            removeLink(relative);
            return;
        }
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        // Sem FOLLOW_LINKS, um link lá dentro chega a visitFile como arquivo: sai o link, não o destino.
        Files.walkFileTree(directory, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                remover.remove(file);
                removedBytes += attrs.isRegularFile() ? attrs.size() : 0L;
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path visited, IOException failure) throws IOException {
                if (failure != null) {
                    throw failure;
                }
                remover.remove(visited);
                return FileVisitResult.CONTINUE;
            }
        });
        removed.add(relative.toString());
    }

    /** Apaga o arquivo {@code relative}, ou só o link, se for um. Um diretório com esse nome fica. */
    private void removeFile(Path relative) throws IOException {
        Path file = dataDir.resolve(relative);
        if (Files.isSymbolicLink(file)) {
            removeLink(relative);
        } else if (Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            long size = Files.size(file);
            remover.remove(file);
            removedBytes += size;
            removed.add(relative.toString());
        }
    }

    private void removeLink(Path relative) throws IOException {
        remover.remove(dataDir.resolve(relative));
        removed.add(relative.toString());
    }
}
