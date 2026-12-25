# nishi-utils

**Java library for persistent and distributed data structures** — `NMap` (persistent map with WAL + snapshot), `NQueue` (persistent FIFO queue) and `NGrid` (distributed queue and map with leader election, replication and quorum).

> Biblioteca Java de estruturas de dados persistentes e distribuídas: mapa persistente (`NMap`), fila persistente (`NQueue`) e fila/mapa distribuídos (`NGrid`).

Coleção de utilitários em Java, com foco em:

- **NMap**: mapa **persistente** standalone (WAL + snapshot), com **offloading plugável** (in-memory, disco, híbrido com LRU, log-structured por segmentos).
- **NQueue**: fila **persistente** (FIFO) baseada em arquivos, segura para múltiplas threads.
- **NGrid**: infraestrutura **distribuída** via TCP com **fila** (stream/log distribuído) e **mapa** (KV distribuído) — escrita pelo líder com replicação assíncrona aos seguidores, consumer lógico com cursor persistente e serialização type-safe de POJOs.
- **Stats**: utilitários para **métricas/estatísticas** simples (contadores, médias, valores, memória).
- **ngrrd cluster** (`nishi-utils-ngrrd-cluster`): armazenamento **distribuído** para o formato ngrrd — um cluster de storage nodes (sobre o NGrid) guarda séries temporais, cada uma em exatamente um nó, com coordenador eleito, placement automático, rebalanceamento, drenagem e reconciliação. Ver `doc/oss/ngrrd-cluster.md`.

### NMap (mapa persistente standalone)

- **Persistência WAL + snapshot** com recuperação robusta a falhas
- **Offloading plugável** via `NMapOffloadStrategy`, selecionável de forma declarativa por `OffloadMode` no `NMapConfig` (ou via `offloadStrategyFactory` para estratégias custom):
  - `InMemoryStrategy` (default): `ConcurrentHashMap`, zero mudança para quem já usa
  - `DiskOffloadStrategy`: um arquivo por entrada em disco, índice leve em memória, **fan-out de sharding configurável** e **hot-cache LRU com teto previsível**
  - `HybridOffloadStrategy`: cache in-memory limitado com spillover automático para disco
  - `SegmentOffloadStrategy`: **log-structured (Bitcask-like)** — agrupa as entradas em poucos arquivos-segmento append-only (1..128) em vez de um arquivo por entrada, colapsando a contagem de inodes; suporta **compressão LZ4 opt-in** e **compactação** automática em background
- **Políticas de evicção**: `LRU` (Least Recently Used) e `SIZE_THRESHOLD` (por volume)
- **Warm-up automático**: entries frias são promovidas ao `get()`
- **Observabilidade**: integração com `StatsUtils` (hit/miss, evictions, latência de disco)
- **Thread-safe**: todas as operações são concorrentes

### NQueue (fila persistente)

- **Persistência em disco** (reconstrução do estado após restart)
- **Concorrência** (múltiplos produtores/consumidores)
- Operações: `offer`, `poll`, `peek`
- **Compactação** automática/parametrizável do arquivo de dados

### NGrid (fila/mapa distribuídos)

- Cluster via **TCP** com descoberta de peers e heartbeats
- **Configuração via YAML**: suporte a variáveis de ambiente (`${VAR}`) para fácil deployment em containers.
- **Múltiplas Filas (2.1.0+)**: filas distribuídas independentes com API type-safe
- **Sequenciamento por tópico** (por fila/mapa), evitando bloqueios lógicos em multi-queue
- **Roteamento por nome da fila** (comandos `queue.offer:{queue}` etc.) e init eager no líder
- **Roteamento Inteligente (Sticky Proxy)** com otimização por RTT para alcançar nós inacessíveis diretamente
- **Eleição determinística de líder** (por ID) e reeleição opcional guiada por taxa de escrita
- **Replicação assíncrona pelo líder** (`RELAY_STREAM`): a escrita é confirmada depois de aplicada no op-log durável do líder, e os seguidores puxam o stream
- API cliente transparente: qualquer nó pode encaminhar a operação ao líder
- **Log Distribuído & Streaming**: retenção por tempo + consumo persistente por NodeId (offset)
- **Consumer Lógico (3.6.5+)**: `openConsumer(groupId, consumerId)` com cursor independente por `groupId` + `consumerId` e identidade desacoplada do NodeId físico
- **Consistência de leitura** para mapas: forte, eventual ou limitada por lag
- **Sincronização de estado (catch-up)** por snapshot em chunks para mapas **e filas**
- **Reenvio de sequência** quando gaps são detectados (com fallback para snapshot)
- **Persistência opcional de mapa** com WAL + snapshot (recuperação robusta em crash/rotação)
- **Serialização type-safe de POJOs (3.6.2+)**: `MapReplicationCodec` + `EncodedCommand` preservam tipos concretos na replicação e no path follower→leader
- Estruturas:
  - `DistributedQueue`: `offer`, `poll`, `peek`, `openConsumer`
  - `DistributedMap` (**implementa `java.util.Map<K,V>`**): `put`, `get`, `remove`, `containsKey`, `containsValue`, `keySet`, `values`, `entrySet`, `size`, `putAll`, `clear` (replicado) — além das variantes `getOptional`/`putOptional`/`removeOptional`

## Requisitos

- Java **21+**
- Maven

## Instalação (Maven)

Versão do artefato no projeto: **3.7.1** (`pom.xml`).

```xml
<dependency>
  <groupId>dev.nishisan</groupId>
  <artifactId>nishi-utils</artifactId>
  <version>3.7.1</version>
</dependency>
```

## Uso: NQueue

### Exemplo básico

```java
import dev.nishisan.utils.queue.NQueue;

import java.nio.file.Path;
import java.util.Optional;

public class Example {
  public static void main(String[] args) throws Exception {
    Path baseDir = Path.of("/tmp/queues");

    try (NQueue<String> queue = NQueue.open(baseDir, "minha-fila")) {
      queue.offer("primeira");
      queue.offer("segunda");

      Optional<String> next = queue.peek();
      System.out.println("peek=" + next.orElse("<vazio>"));

      Optional<String> msg = queue.poll();
      System.out.println("poll=" + msg.orElse("<vazio>"));
    }
  }
}
```

### Configurações avançadas

```java
import dev.nishisan.utils.queue.NQueue;

import java.nio.file.Path;
import java.time.Duration;

public class ExampleOptions {
  public static void main(String[] args) throws Exception {
    Path baseDir = Path.of("/tmp/queues");

    NQueue.Options options = NQueue.Options.defaults()
        .withFsync(false)
        .withCompactionWasteThreshold(0.30)
        .withCompactionInterval(Duration.ofMinutes(10))
        .withCompactionBufferSize(256 * 1024);

    try (NQueue<String> queue = NQueue.open(baseDir, "minha-fila", options)) {
      queue.offer("hello");
    }
  }
}
```

### Exemplo produtor/consumidor (threads)

Veja também: `src/main/java/dev/nishisan/utils/queue/NQueueExample.java`.

```java
import dev.nishisan.utils.queue.NQueue;

import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class ProducerConsumer {
  public static void main(String[] args) throws Exception {
    Path baseDir = Path.of("/tmp");
    try (NQueue<String> queue = NQueue.open(baseDir, "demo")) {
      ExecutorService ex = Executors.newFixedThreadPool(2);

      ex.submit(() -> {
        try {
          for (int i = 0; i < 1000; i++) {
            queue.offer("message-" + i);
          }
        } catch (Exception ignored) {
        }
      });

      ex.submit(() -> {
        try {
          // espera itens aparecerem
          Thread.sleep(200);
          while (!queue.isEmpty()) {
            queue.poll();
          }
        } catch (Exception ignored) {
        }
      });

      ex.shutdown();
      ex.awaitTermination(30, TimeUnit.SECONDS);
    }
  }
}
```

## Uso: NMap

### Básico (persistência WAL + snapshot)

```java
import dev.nishisan.utils.map.NMap;

import java.nio.file.Path;

public class NMapExample {
  public static void main(String[] args) throws Exception {
    Path baseDir = Path.of("/tmp/maps");

    try (NMap<String, String> map = NMap.open(baseDir, "usuarios")) {
      map.put("u1", "Alice");
      map.put("u2", "Bob");

      System.out.println("u1=" + map.get("u1").orElse("<vazio>"));
      System.out.println("size=" + map.size());
    }
    // Reabrindo: dados são reconstruídos do WAL/snapshot
    try (NMap<String, String> map = NMap.open(baseDir, "usuarios")) {
      System.out.println("u2=" + map.get("u2").orElse("<vazio>")); // Bob
    }
  }
}
```

### In-memory (sem persistência)

```java
import dev.nishisan.utils.map.NMap;
import dev.nishisan.utils.map.NMapConfig;
import dev.nishisan.utils.map.NMapPersistenceMode;

try (NMap<String, String> map = NMap.open(
        Path.of("/tmp"), "cache", NMapConfig.inMemory())) {
  map.put("key", "value");
}
```

### Offloading: Disco completo

```java
import dev.nishisan.utils.map.DiskOffloadStrategy;

NMapConfig cfg = NMapConfig.builder()
    .mode(NMapPersistenceMode.DISABLED)
    .offloadStrategyFactory(DiskOffloadStrategy::new)
    .build();

try (NMap<String, String> map = NMap.open(Path.of("/data"), "big-map", cfg)) {
  // Todas as entries vão direto para disco
  for (int i = 0; i < 1_000_000; i++) {
    map.put("k" + i, "v" + i);
  }
}
```

### Offloading: Híbrido com LRU

Mantém as N entries mais acessadas em memória e faz spillover das demais
para disco automaticamente. Warm-up transparente no `get()`.

```java
import dev.nishisan.utils.map.EvictionPolicy;
import dev.nishisan.utils.map.HybridOffloadStrategy;

NMapConfig cfg = NMapConfig.builder()
    .mode(NMapPersistenceMode.DISABLED)
    .offloadStrategyFactory((baseDir, name) ->
        HybridOffloadStrategy.<String, String>builder(baseDir, name)
            .evictionPolicy(EvictionPolicy.LRU)       // ou SIZE_THRESHOLD
            .maxInMemoryEntries(10_000)
            .build())
    .build();

try (NMap<String, String> map = NMap.open(Path.of("/data"), "sessions", cfg)) {
  map.put("session-1", "alice");
  map.get("session-1"); // hot: leitura do cache
}
```

### Offloading: Log-structured por segmentos (SEGMENT)

Para mapas de **alta cardinalidade**, o modo `SEGMENT` agrupa as entradas em
poucos arquivos-segmento append-only (1..128) em vez de um arquivo por entrada,
evitando o esgotamento de inodes e a lentidão de operações de diretório. O índice
fica em memória (chave → offset), a leitura é um único acesso posicional, updates
geram um novo append e remoções um tombstone; a **compactação** em background
reclama o espaço de versões superadas/tombstones. Configuração declarativa via
`OffloadMode`:

```java
import dev.nishisan.utils.map.OffloadMode;

NMapConfig cfg = NMapConfig.builder()
    .mode(NMapPersistenceMode.ASYNC_WITH_FSYNC) // controla o fsync por append
    .offloadMode(OffloadMode.SEGMENT)
    .numSegments(64)              // 1..128 (sharding/nº de arquivos)
    .compressionEnabled(true)     // compressão LZ4 opt-in do value
    .hotCacheMaxEntries(50_000)   // teto do hot-cache LRU (0 desabilita)
    .compactionThreshold(0.5)     // fração de bytes mortos que dispara a compactação
    .build();

try (NMap<String, String> map = NMap.open(Path.of("/data"), "lookup", cfg)) {
  for (int i = 0; i < 5_000_000; i++) {
    map.put("k" + i, "v" + i);   // 5M entradas → no máx. 64 arquivos .log + .hint
  }
}
```

> O `OffloadMode` também cobre os demais backends de forma declarativa:
> `DISK` (com `shardFanOut(depth, width)` e `hotCacheMaxEntries`), `HYBRID`
> (com `evictionPolicy` e `hotCacheMaxEntries`) e `IN_MEMORY` (default). Um
> `offloadStrategyFactory` custom, se presente, tem precedência sobre o modo.

### Observabilidade com StatsUtils

O `HybridOffloadStrategy` emite métricas via `StatsUtils` quando configurado:

```java
import dev.nishisan.utils.stats.StatsUtils;
import dev.nishisan.utils.map.NMapMetrics;

StatsUtils stats = new StatsUtils();

NMapConfig cfg = NMapConfig.builder()
    .mode(NMapPersistenceMode.DISABLED)
    .offloadStrategyFactory((baseDir, name) ->
        HybridOffloadStrategy.<String, String>builder(baseDir, name)
            .evictionPolicy(EvictionPolicy.LRU)
            .maxInMemoryEntries(10_000)
            .stats(stats)       // ← ativa métricas
            .build())
    .build();

// Métricas disponíveis:
// stats.getCounterValue(NMapMetrics.CACHE_HIT)     → taxa de cache hit
// stats.getCounterValue(NMapMetrics.EVICTION)       → entries movidas para disco
// stats.getCounterValue(NMapMetrics.WARM_UP)        → entries promovidas para memória
// stats.getAverage(NMapMetrics.DISK_READ_LATENCY)   → latência média de leitura (ms)
```

| Métrica | Tipo | Descrição |
|---------|------|-----------|
| `NMAP.GET_HIT` | Counter | Cada `get()` |
| `NMAP.CACHE_HIT` | Counter | Entry encontrada em memória |
| `NMAP.CACHE_MISS` | Counter | Entry não encontrada em memória |
| `NMAP.EVICTION` | Counter | Entry movida para disco |
| `NMAP.WARM_UP` | Counter | Entry promovida de disco para memória |
| `NMAP.HOT_SIZE` | Gauge | Entries em memória |
| `NMAP.COLD_SIZE` | Gauge | Entries em disco |
| `NMAP.DISK_READ_LATENCY` | Average | Latência de leitura (ms) |
| `NMAP.DISK_WRITE_LATENCY` | Average | Latência de escrita (ms) |

## Uso: NGrid

### Criando um cluster (exemplo em um único processo)

O exemplo abaixo segue a mesma ideia do teste de integração:
`src/test/java/dev/nishisan/utils/ngrid/NGridIntegrationTest.java`.

```java
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.structures.DistributedMap;
import dev.nishisan.utils.ngrid.structures.DistributedQueue;
import dev.nishisan.utils.ngrid.structures.DistributedQueueConsumer;
import dev.nishisan.utils.ngrid.structures.NGridConfig;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.ngrid.structures.QueueConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

public class NGridClusterExample {
  public static void main(String[] args) throws Exception {
    NodeInfo n1 = new NodeInfo(NodeId.of("node-1"), "127.0.0.1", 9001);
    NodeInfo n2 = new NodeInfo(NodeId.of("node-2"), "127.0.0.1", 9002);
    NodeInfo n3 = new NodeInfo(NodeId.of("node-3"), "127.0.0.1", 9003);

    Path base = Files.createTempDirectory("ngrid-demo");
    Path d1 = Files.createDirectories(base.resolve("node1"));
    Path d2 = Files.createDirectories(base.resolve("node2"));
    Path d3 = Files.createDirectories(base.resolve("node3"));
    QueueConfig queueConfig = QueueConfig.builder("queue").build();

    try (NGridNode node1 = new NGridNode(NGridConfig.builder(n1)
        .addPeer(n2).addPeer(n3)
        .dataDirectory(d1).addQueue(queueConfig)
        .replicationQuorum(2)
        .build());
         NGridNode node2 = new NGridNode(NGridConfig.builder(n2)
             .addPeer(n1).addPeer(n3)
             .dataDirectory(d2).addQueue(queueConfig)
             .replicationQuorum(2)
             .build());
         NGridNode node3 = new NGridNode(NGridConfig.builder(n3)
             .addPeer(n1).addPeer(n2)
             .dataDirectory(d3).addQueue(queueConfig)
             .replicationQuorum(2)
             .build())) {

      node1.start();
      node2.start();
      node3.start();

      DistributedQueue<String> queue = node1.queue(String.class);
      queue.offer("job-1");
      Optional<String> job = queue.poll();
      System.out.println("job=" + job.orElse("<vazio>"));

      // Consumer lógico (recomendado para TIME_BASED)
      DistributedQueueConsumer<String> consumer = queue.openConsumer("billing", "worker-1");
      consumer.peek();      // lê sem avançar
      consumer.poll();      // avança o cursor
      consumer.position();  // offset atual

      DistributedMap<String, String> map = node2.map(String.class, String.class);
      map.put("k1", "v1");
      System.out.println("get(k1)=" + map.getOrDefault("k1", "<vazio>"));

      // Múltiplos mapas (nomeados) no mesmo cluster:
      DistributedMap<String, String> users = node1.getMap("users", String.class, String.class);
      DistributedMap<String, String> sessions = node3.getMap("sessions", String.class, String.class);
      users.put("u1", "alice");
      sessions.put("s1", "token-123");
    }
  }
}
```

### Múltiplas Filas (Novo em 2.1.0)

A partir da versão 2.1.0, você pode configurar múltiplas filas independentes no mesmo cluster:

#### Configuração via YAML

```yaml
node:
  id: worker-1
  host: 127.0.0.1
  port: 7001
  dirs:
    base: /var/ngrid/data

cluster:
  name: my-cluster
  replication:
    factor: 2
    strict: false
  seeds:
    - 127.0.0.1:7001

# Múltiplas filas
queues:
  - name: orders
    retention:
      policy: TIME_BASED
      duration: 24h
  
  - name: events
    retention:
      policy: TIME_BASED
      duration: 1h
  
  - name: logs
    retention:
      policy: TIME_BASED
      duration: 7d
```

#### API Type-Safe

```java
import dev.nishisan.utils.ngrid.structures.TypedQueue;

// Definir tipos de fila (recomendado usar constantes)
public final class AppQueues {
    public static final TypedQueue<Order> ORDERS = 
        TypedQueue.of("orders", Order.class);
    
    public static final TypedQueue<Event> EVENTS = 
        TypedQueue.of("events", Event.class);
}

// Usar com type-safety
NGridNode node = new NGridNode(Path.of("config.yaml"));
node.start();

DistributedQueue<Order> orders = node.getQueue(AppQueues.ORDERS);
DistributedQueue<Event> events = node.getQueue(AppQueues.EVENTS);

orders.offer(new Order("order-123", 99.99));
events.offer(new Event("user.login", System.currentTimeMillis()));

Optional<Order> order = orders.poll();
Optional<Event> event = events.poll();
```

Para mais detalhes, consulte a [documentação completa de configuração YAML](doc/ngrid/ngrid_yaml_config_guide.md).

### Consumer lógico (recomendado para TIME_BASED)

A partir da versão 3.6.5, use `openConsumer(groupId, consumerId)` para consumo distribuído com cursor explícito. O cursor é identificado por `groupId` + `consumerId` e persiste offsets de forma independente do `NodeId` físico.

```java
DistributedQueue<String> queue = node.getQueue("orders", String.class);
DistributedQueueConsumer<String> consumer = queue.openConsumer("billing", "worker-1");

consumer.peek();      // lê sem avançar o cursor
consumer.poll();      // avança o cursor
consumer.position();  // retorna offset atual
consumer.seek(offset); // só avança: posição menor que a já gravada é ignorada
```

> Para reler, abra um `consumerId` ainda não usado: ele começa no registro mais antigo que a retenção guardou. `seek()` para trás não tem efeito depois que o consumidor já leu.

> O `poll()` legado via `DistributedQueue.poll()` continua existindo com semântica baseada no `NodeId` para compatibilidade.

### Observações/limitações atuais

- Operações são **roteadas ao líder** para consistência.
- O mapa é mantido em memória (e replicado); persistência em disco é **durabilidade**, não expansão de capacidade.
- A escrita é confirmada depois de aplicada no op-log durável do líder; os seguidores replicam de forma assíncrona, puxando o stream (`RELAY_STREAM`). Uma escrita confirmada pode se perder numa queda abrupta do líder antes de algum seguidor recebê-la, e um líder novo pode assumir atrasado. `replicationQuorum` não muda essa confirmação.
- **Catch-up de filas e mapas** usa snapshot em chunks quando há atraso relevante.
- Offsets de consumo: consumer lógico (`openConsumer`) persiste por `groupId:consumerId`; path legado persiste por `NodeId`. Se o retention expirar, o consumidor pode ser avançado para o item mais antigo disponível.
- `queueDirectory` (legado) mantém semântica destrutiva, e nela o `poll()` só funciona no líder; no NGrid moderno, a fila declarada na configuração é `TIME_BASED`, e a obtida por `getQueue(...)` ou `queue(...)` sem estar declarada nasce em `DELETE_ON_CONSUME`, salvo se as opções dela pedirem `TIME_BASED`.
- A entrega da fila distribuída é **best effort**: um item pode chegar repetido e, em alguns casos de falha, pode ser pulado. Os casos estão em "Garantia de entrega" no [guia de utilização](doc/ngrid/guia-utilizacao.md).
- **Serialização de POJOs (3.6.2+)**: POJOs sem anotações Jackson são transportados com tipo preservado via `MapReplicationCodec`. Não é necessário implementar `Serializable`.

## Arquitetura (resumo)

- **Transporte/Cluster**: TCP, troca de mensagens, descoberta de peers
- **Coordenação**: membros, heartbeats e eleição de líder
- **Replicação**: operação com ID gravada no op-log durável do líder, confirmada ao cliente nesse ponto e puxada depois pelos seguidores (assíncrona)
- **Estruturas**: `DistributedQueue` e `DistributedMap`

```mermaid
flowchart TD
  subgraph nishiUtils [nishi-utils]
    subgraph nmap [NMap Standalone]
      NMapAPI["NMap&lt;K,V&gt;"]
      Strategy{NMapOffloadStrategy}
      InMem[InMemoryStrategy]
      Disk[DiskOffloadStrategy]
      Hybrid[HybridOffloadStrategy]
      Metrics[NMapMetrics + StatsUtils]

      NMapAPI --> Strategy
      Strategy --> InMem
      Strategy --> Disk
      Strategy --> Hybrid
      Hybrid -.-> Metrics
    end

    subgraph nqueue [NQueue]
      NQueueAPI["NQueue&lt;T&gt;"]
      NQueueFiles["Arquivos: data.log + queue.meta"]
      NQueueAPI --> NQueueFiles
    end

    subgraph ngrid [NGrid]
      NGridNode[NGridNode]
      Transport[TcpTransport]
      Coordinator[ClusterCoordinator]
      Replication[ReplicationManager]
      DQueue[DistributedQueue]
      DMap[DistributedMap]
      QSvc[QueueClusterService]
      MSvc[MapClusterService]
      MPersist["MapPersistence\n(WAL + Snapshot)"]

      NGridNode --> Transport
      NGridNode --> Coordinator
      NGridNode --> Replication
      NGridNode --> DQueue
      NGridNode --> DMap

      DQueue --> QSvc
      QSvc --> NQueueAPI

      DMap --> MSvc
      MSvc --> MPersist
    end

    subgraph stats [Stats]
      StatsUtils[StatsUtils]
    end
  end
```

Para detalhes (docs em pt-BR):

- `doc/ngrid/arquitetura.md`
- `doc/ngrid/guia-utilizacao.md`
- `doc/ngrid/map-design.md`
- `doc/ngrid/nqueue-integration.md`
- `doc/ngrid/playbook-resiliencia.md`
- `doc/ngrid/adr-nqueue-nmap-v1.md` — ADR: semântica V1 do NQUEUE e NMAP
- `doc/ngrid/nqueue-nmap-gap-matrix.md` — matriz de gap e maturidade
- `doc/nmap.md`
- `doc/nqueue-readme.md`
- `doc/nqueue-examples.md`
- `doc/nqueue-agent-guide.md`

## ngrrd Cluster (armazenamento distribuído)

Módulo publicado separadamente, `nishi-utils-ngrrd-cluster` — cluster de storage nodes sobre o
NGrid para o formato ngrrd: cada série vive em exatamente um nó, sem réplica; o líder eleito entre
os storage nodes coordena placement, rebalanceamento e drenagem; o cliente (`NgrrdCluster.connect`)
expõe a mesma interface `NgrrdHandle` de sempre.

```xml
<dependency>
  <groupId>dev.nishisan</groupId>
  <artifactId>nishi-utils-ngrrd-cluster</artifactId>
  <version>8.16.0</version>
</dependency>
```

Guias do ngrrd cluster:

- [Execução passo a passo](doc/oss/ngrrd-cluster-quickstart.md): build, configuração e inicialização dos storages.
- [Exemplos e situações de operação](doc/oss/ngrrd-cluster-operacao.md): expansão online, limites de rebalanceamento, drenagem, reinícios e diagnóstico.
- [Referência técnica](doc/oss/ngrrd-cluster.md): modelo, protocolo, configuração YAML e limites conhecidos.

## Stats (métricas)

O pacote `dev.nishisan.utils.stats` inclui a classe `StatsUtils`, que mantém:

- contadores de hits (`notifyHitCounter`)
- médias com janela fixa (`notifyAverageCounter`)
- valores atuais (`notifyCurrentValue`)
- cálculo periódico de memória/counters (thread daemon interna)

Veja: `src/main/java/dev/nishisan/utils/stats/StatsUtils.java`.

## Rodando testes

```bash
mvn test
```

### Testes de NMap (Standalone + Offloading)

```bash
mvn test -Dtest=NMapTest,NMapRecoveryTest,NMapOffloadTest,HybridOffloadStrategyTest
```

### Testes de Durabilidade (NGrid)

Para validar a durabilidade de offsets e mensagens após crash abrupto:

```bash
mvn test -Dtest=NGridDurabilityTest
```

Estes testes usam `docker kill` (SIGKILL) para simular falhas reais.
Veja: `doc/ngrid/testcontainers-tests.md`

## Licença

Este projeto é distribuído sob **GNU GPL v3** (ou posterior). Veja os cabeçalhos dos arquivos-fonte para detalhes.
