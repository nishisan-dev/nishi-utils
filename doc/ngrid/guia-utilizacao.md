# NGrid — Guia de utilização (com exemplos)

Este documento mostra como **configurar e usar** o NGrid e suas estruturas (fila e mapa distribuídos), além de exemplos com **NQueue** e utilitários.

> Recomendação: leia também `doc/ngrid/arquitetura.md` para entender os fluxos de cluster/eleição/replicação.

## Dependência (Maven)

Adicione a dependência do projeto (ajuste a versão conforme seu release):

```xml
<dependency>
  <groupId>dev.nishisan</groupId>
  <artifactId>nishi-utils</artifactId>
  <version>3.7.0</version>
</dependency>
```

## Conceitos rápidos

- **NQueue**: fila persistente local em disco (por diretório), com `offer/poll/peek`.
- **NGridNode**: "processo" de um nó do cluster (inicia transporte TCP, coordenação, replicação e expõe fila/mapa).
- **DistributedQueue / DistributedMap**: fachadas que roteiam chamadas ao **líder**.
- **Confirmação da escrita**: a escrita é confirmada depois de aplicada no op-log durável do líder; os seguidores replicam de forma assíncrona, puxando o stream (`RELAY_STREAM`).
- **Data Directory**: raiz única (`node.dirs.base`) para filas, mapas e estado de replicação.
- **Tópicos por fila/mapa**: cada estrutura replica com sequências independentes (evita bloqueios entre filas).
- **DeploymentProfile**: perfil de deploy (`DEV`, `STAGING`, `PRODUCTION`) que ativa guardrails de segurança em produção.

## 1) NQueue (fila local persistente)

### Exemplo básico

```java
import dev.nishisan.utils.queue.NQueue;

import java.nio.file.Path;
import java.util.Optional;

public class NQueueBasicExample {
  public static void main(String[] args) throws Exception {
    Path baseDir = Path.of("/tmp/queues");
    String queueName = "minha-fila";

    try (NQueue<String> queue = NQueue.open(baseDir, queueName)) {
      queue.offer("msg-1");
      queue.offer("msg-2");

      Optional<String> peek = queue.peek(); // não remove
      System.out.println("peek=" + peek.orElse("<vazio>"));

      Optional<String> polled = queue.poll(); // remove
      System.out.println("poll=" + polled.orElse("<vazio>"));
    }
  }
}
```

### Configurando opções (ex.: fsync e compactação)

```java
import dev.nishisan.utils.queue.NQueue;

import java.nio.file.Path;
import java.time.Duration;

public class NQueueOptionsExample {
  public static void main(String[] args) throws Exception {
    Path baseDir = Path.of("/tmp/queues");
    String queueName = "fila-com-opcoes";

    NQueue.Options options = NQueue.Options.defaults()
        .withFsync(false) // desempenho maior, menor durabilidade
        .withCompactionWasteThreshold(0.3)
        .withCompactionInterval(Duration.ofMinutes(10))
        .withCompactionBufferSize(256 * 1024);

    try (NQueue<String> queue = NQueue.open(baseDir, queueName, options)) {
      queue.offer("hello");
    }
  }
}
```

### Modo Stream (Log Distribuído)

Para usar a fila como um log de eventos (Stream) onde as mensagens persistem por tempo e múltiplos consumidores leem independentemente:

```java
NQueue.Options options = NQueue.Options.defaults()
    .withRetentionPolicy(NQueue.Options.RetentionPolicy.TIME_BASED)
    .withRetentionTime(Duration.ofHours(24)); // Retém por 24h
```

## 2) NGrid (cluster): configuração e bootstrap

### Quick Start — API Simplificada (`NGrid` facade)

A forma mais rápida de criar um cluster é usando a facade `NGrid`. Para dev/testes locais, use `NGrid.local(n)`:

```java
import dev.nishisan.utils.ngrid.structures.*;

// Cluster com 2 nós — zero configuração de rede
try (NGridCluster cluster = NGrid.local(2)
        .queue("orders")
        .map("users")
        .start()) {

    DistributedQueue<String> q = cluster.queue("orders", String.class);
    DistributedMap<String, String> m = cluster.map("users", String.class, String.class);

    q.offer("pedido-1");
    m.put("u1", "Alice");

    System.out.println(cluster.queue(1, "orders", String.class).peek()); // pedido-1
    System.out.println(cluster.map(1, "users", String.class, String.class).get("u1")); // Alice
}
```

Para nós de produção, use `NGrid.node(host, port)` com seed ou peers explícitos. O protocolo gossip propaga a lista completa de peers automaticamente mesmo que apenas um seed seja fornecido:

```java
import dev.nishisan.utils.ngrid.structures.*;

import java.nio.file.Path;

// Nó com seed discovery (gossip propaga os demais peers)
try (NGridNode node = NGrid.node("192.168.1.10", 9011)
        .seed("192.168.1.11:9011")
        .queue("orders")
        .map("users")
        .dataDir(Path.of("/var/ngrid/data"))
        .replication(2)
        .start()) {

    node.getQueue("orders", String.class).offer("pedido-1");
    node.getMap("users", String.class, String.class).put("u1", "Alice");
}

// Nó com peers explícitos
try (NGridNode node = NGrid.node("192.168.1.10", 9011)
        .peers("192.168.1.11:9011", "192.168.1.12:9011")
        .queue("orders")
        .replication(2)
        .start()) {
    // ...
}
```

| Modo | Sintaxe | Rede | NodeId |
|---|---|---|---|
| **Local (dev/test)** | `NGrid.local(n)` | `127.0.0.1`, portas efêmeras | `local-1`, `local-2`, ... |
| **Node com seed** | `NGrid.node(ip, port).seed(...)` | Explícito + gossip | `host:port` (ou `.id()`) |
| **Node com peers** | `NGrid.node(ip, port).peers(...)` | Explícitos + gossip | `host:port` (ou `.id()`) |

> **Nota:** A API simplificada coexiste com o builder completo (`NGridConfig.builder()`). Para controle total de timeouts, heartbeat, lease, reeleição etc., continue usando o builder detalhado abaixo.

### Configuração avançada do nó (NGridConfig)

O NGrid funciona com nós descritos por `NodeInfo(nodeId, host, port)` e com uma lista de **peers iniciais**. A descoberta completa tende a convergir via handshake e peer updates. Após o `start()`, você também pode adicionar peers dinamicamente com `node.join(...)`.

### Configuração do nó (NGridConfig)

Campos principais:

- `local(NodeInfo)`: identidade do nó (host/porta para bind).
- `addPeer(NodeInfo)`: peers iniciais para bootstrap (opcional).
- `replicationFactor(int)`: fator de replicação declarado (o perfil `PRODUCTION` exige ≥ 2). Não altera a confirmação da escrita, que é feita pelo líder.
- `dataDirectory(Path)`: diretório base para filas, mapas e estado de replicação (recomendado).
- `addQueue(QueueConfig)`: adiciona uma fila distribuída (multi-queue).
- `addMap(MapConfig)`: adiciona um mapa distribuído (multi-map).
- `queueDirectory(Path)` e `queueName(String)`: modo legado de fila única (compatibilidade, **deprecated**).
- **`strictConsistency(boolean)`**: padrão `true`; o perfil `PRODUCTION` exige `true`. No `RELAY_STREAM` (único modo de ingestão) não altera a confirmação da escrita: o líder não espera seguidores.
- **`transportWorkerThreads(int)`**: Número de threads dedicadas ao processamento de IO e conexões (padrão: 2). Aumente em clusters com muitos nós ou alta latência de handshake.
- **`deploymentProfile(DeploymentProfile)`**: Perfil de deploy que ativa guardrails de segurança (veja seção dedicada).

#### Configurações de transporte

O Builder aceita configurações adicionais que afetam a comunicação entre nós:

| Método | Default | Descrição |
|---|---|---|
| `clusterName(String)` | `"default-cluster"` | Nome lógico do cluster |
| `connectTimeout(Duration)` | 5s | Timeout para conexão TCP com peers |
| `reconnectInterval(Duration)` | 500ms | Intervalo entre tentativas de reconexão |
| `requestTimeout(Duration)` | 20s | Timeout para requisições CLIENT_REQUEST |
| `heartbeatInterval(Duration)` | 1s | Intervalo de heartbeat entre nós |
| `leaseTimeout(Duration)` | `3 × heartbeat` | Tempo sem ACK antes do líder fazer step-down |
| `rttProbeInterval(Duration)` | 2s | Intervalo de sondagem de RTT entre nós |
| `virtualThreadStallProbeInterval(Duration)` | 1s | Intervalo da sonda de latência do scheduler de virtual threads; `Duration.ZERO` desliga |
| `virtualThreadStallThreshold(Duration)` | 1s | Atraso de partida de uma virtual thread a partir do qual a sonda loga `NGRID_VT_STALL` |

A sonda de latência do scheduler agenda, numa thread de plataforma, uma virtual thread mínima a cada
intervalo e mede quanto ela demorou a rodar. Com o atraso acima do limiar, loga em WARNING
`NGRID_VT_STALL node=<id> delayMs=<atraso> thresholdMs=<limiar> ongoing=<true|false> suppressed=<n>`, no
máximo uma linha a cada 10 s (`suppressed` conta os avisos omitidos). `ongoing=true` sai durante o
travamento, quando a sonda anterior ainda não rodou; `ongoing=false`, quando ela enfim roda. Um aviso
indica carriers presas (no JDK 21, virtual threads esperando a entrada num monitor ou estacionadas
segurando um), CPU saturada ou pausa longa do GC; todas as virtual threads do JVM, batimentos inclusive,
ficam paradas enquanto durar.

Para achar a causa de um aviso, no JDK 21 e durante o travamento:

- dump de threads com as virtual threads e o que cada carrier segura:
  `jcmd <pid> Thread.dump_to_file -format=json <arquivo>.json`, dois ou três com alguns segundos de intervalo;
- JFR com o evento de pinning: `jcmd <pid> JFR.start name=vt settings=profile duration=5m filename=<arquivo>.jfr`
  e, depois, `jfr print --events jdk.VirtualThreadPinned <arquivo>.jfr`.

Reproduza e valide em JDK 21: versões posteriores deixaram de prender a carrier em `synchronized` e podem esconder
o problema.

#### Configuração via YAML

Você também pode carregar a configuração a partir de um arquivo YAML, com suporte a variáveis de ambiente.
Para detalhes completos e exemplos, consulte: [doc/ngrid/configuracao.md](configuracao.md).

```java
// Opção 1: Carregar manualmente
NGridYamlConfig yamlConfig = NGridConfigLoader.load(Path.of("config.yaml"));
NGridConfig config = NGridConfigLoader.convertToDomain(yamlConfig);

// Opção 2: Construtor direto (recomendado)
NGridNode node = new NGridNode(Path.of("config.yaml"));
node.start();
```

### DeploymentProfile (guardrails de produção)

O `DeploymentProfile` controla validações de segurança no `build()`:

| Perfil | Comportamento |
|---|---|
| `DEV` (padrão) | Nenhum guardrail aplicado |
| `STAGING` | Nenhum guardrail aplicado |
| `PRODUCTION` | Valida invariantes de segurança |

Quando `PRODUCTION` é selecionado, o `build()` exige:
- `strictConsistency` = `true`
- `replicationFactor` ≥ 2
- Todos os mapas configurados via `addMap()` devem ter persistência habilitada (não pode ser `DISABLED`)

```java
NGridConfig cfg = NGridConfig.builder(local)
    .deploymentProfile(DeploymentProfile.PRODUCTION)
    .strictConsistency(true)
    .replicationFactor(3)
    .dataDirectory(Path.of("/var/ngrid/node-1"))
    .addQueue(QueueConfig.builder("orders").build())
    .addMap(MapConfig.builder("sessions")
        .persistenceMode(NMapPersistenceMode.ASYNC_WITH_FSYNC)
        .build())
    .build();
```

### Proteção contra Split-Brain

O NGrid agora exige um número mínimo de membros ativos para eleger um líder. Por padrão, esse valor é 1 (o nó pode ser líder sozinho). Em produção, recomenda-se configurar o cluster para exigir a maioria dos nós para evitar que partições de rede criem múltiplos líderes. (Veja `ClusterCoordinatorConfig` para customização avançada).

> Para produção, normalmente cada nó roda em seu processo/host. Aqui é apenas uma demo local.

```java
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.structures.DistributedMap;
import dev.nishisan.utils.ngrid.structures.DistributedQueue;
import dev.nishisan.utils.ngrid.structures.NGridConfig;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.ngrid.structures.QueueConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

public class NGridClusterExample {
  public static void main(String[] args) throws Exception {
    // Dica: em testes/ambientes compartilhados (CI), prefira portas efêmeras para evitar colisões.
    // Para simplificar a demo, aqui ainda usamos portas fixas.
    NodeInfo n1 = new NodeInfo(NodeId.of("node-1"), "127.0.0.1", 9011);
    NodeInfo n2 = new NodeInfo(NodeId.of("node-2"), "127.0.0.1", 9012);
    NodeInfo n3 = new NodeInfo(NodeId.of("node-3"), "127.0.0.1", 9013);

    Path baseDir = Files.createTempDirectory("ngrid-demo");
    Path dir1 = Files.createDirectories(baseDir.resolve("node1"));
    Path dir2 = Files.createDirectories(baseDir.resolve("node2"));
    Path dir3 = Files.createDirectories(baseDir.resolve("node3"));
    QueueConfig queueConfig = QueueConfig.builder("queue").build();

    try (NGridNode node1 = new NGridNode(NGridConfig.builder(n1)
            .addPeer(n2).addPeer(n3)
            .dataDirectory(dir1).addQueue(queueConfig)
            .replicationFactor(2)
            .build());
         NGridNode node2 = new NGridNode(NGridConfig.builder(n2)
            .addPeer(n1).addPeer(n3)
            .dataDirectory(dir2).addQueue(queueConfig)
            .replicationFactor(2)
            .build());
         NGridNode node3 = new NGridNode(NGridConfig.builder(n3)
            .addPeer(n1).addPeer(n2)
            .dataDirectory(dir3).addQueue(queueConfig)
            .replicationFactor(2)
            .build())) {

      node1.start();
      node2.start();
      node3.start();

      // APIs distribuídas
      DistributedQueue<String> q1 = node1.queue(String.class);
      DistributedQueue<String> q2 = node2.queue(String.class);
      DistributedQueue<String> q3 = node3.queue(String.class);

      DistributedMap<String, String> m1 = node1.map(String.class, String.class);
      DistributedMap<String, String> m3 = node3.map(String.class, String.class);

      // Por política atual: maior NodeId vence => node-3 será líder
      System.out.println("Leader=" + node1.coordinator().leaderInfo().orElseThrow());

      // Fila distribuída
      q3.offer("payload-1");
      q3.offer("payload-2");

      Optional<String> peekFollower = q1.peek(); // roteia para líder
      System.out.println("peekFollower=" + peekFollower.orElse("<vazio>"));

      // Consumo legado, com o cursor do nó local
      Optional<String> polledFollower = q2.poll(); // roteia para líder (fila TIME_BASED; ver "Garantia de entrega")
      System.out.println("polledFollower=" + polledFollower.orElse("<vazio>"));
      
      // Consumo persistente (Log Mode - por consumidor)
      // O offset é salvo no cluster associado ao NodeId do chamador (neste caso n2)
      // Isso permite que n2 continue de onde parou mesmo após reconexão.
      // Requer que a NQueue esteja configurada com RetentionPolicy.TIME_BASED
      // Optional<String> streamItem = q2.poll(); 

      // Mapa distribuído
      m3.put("shared-key", "value-1");
      System.out.println("m1.get=" + m1.getOrDefault("shared-key", "<vazio>"));
    }
  }
}
```

### 2.1) Multiplas filas e TypedQueue

Quando `queues` esta configurado (via YAML ou `addQueue(...)`), o NGrid cria cada fila com topico e sequencia proprios. Isso evita bloqueios entre filas e permite politicas de retencao diferentes.

```java
import dev.nishisan.utils.ngrid.structures.TypedQueue;
import dev.nishisan.utils.ngrid.structures.QueueConfig;

public final class AppQueues {
  public static final TypedQueue<Order> ORDERS = TypedQueue.of("orders", Order.class);
  public static final TypedQueue<Event> EVENTS = TypedQueue.of("events", Event.class);
}

QueueConfig ordersCfg = QueueConfig.builder("orders").build();
QueueConfig eventsCfg = QueueConfig.builder("events").build();

NGridNode node = new NGridNode(NGridConfig.builder(local)
    .dataDirectory(Path.of("/var/ngrid/node-1"))
    .addQueue(ordersCfg)
    .addQueue(eventsCfg)
    .build());
node.start();

DistributedQueue<Order> orders = node.getQueue(AppQueues.ORDERS);
DistributedQueue<Event> events = node.getQueue(AppQueues.EVENTS);
```

> Dica: em clusters multi-queue, os comandos sao roteados por nome (`queue.offer:{queue}`), entao o lider sempre sabe qual fila atender.

#### Configuração avançada de QueueConfig

O `QueueConfig.Builder` suporta opções adicionais:

```java
QueueConfig cfg = QueueConfig.builder("orders")
    .retention(QueueConfig.RetentionPolicy.timeBased(Duration.ofDays(7))) // padrão
    // .retention(QueueConfig.RetentionPolicy.sizeBased(1_000_000_000L)) // 1GB
    // .retention(QueueConfig.RetentionPolicy.countBased(100_000))        // 100k items
    .maxSizeBytes(500_000_000L)  // limite de tamanho
    .maxItems(50_000)            // limite de itens
    .compressionEnabled(false)   // compressão de items
    .nqueueOptions(NQueue.Options.defaults().withFsync(true)) // opções do NQueue
    .build();
```

### 2.2) Multiplos mapas e MapConfig

Análogo às filas, o Builder aceita `.addMap(MapConfig)` para declarar mapas no config:

```java
import dev.nishisan.utils.ngrid.structures.MapConfig;
import dev.nishisan.utils.map.NMapPersistenceMode;

MapConfig usersCfg = MapConfig.builder("users")
    .persistenceMode(NMapPersistenceMode.ASYNC_WITH_FSYNC)
    .build();

MapConfig sessionsCfg = MapConfig.builder("sessions")
    .persistenceMode(NMapPersistenceMode.ASYNC_NO_FSYNC)
    .build();

NGridConfig cfg = NGridConfig.builder(local)
    .dataDirectory(Path.of("/var/ngrid/node-1"))
    .addQueue(QueueConfig.builder("events").build())
    .addMap(usersCfg)
    .addMap(sessionsCfg)
    .replicationFactor(2)
    .build();
```

> Nota: mapas configurados via `addMap()` são eagerly registrados no `start()`, garantindo que o líder esteja pronto para servir requests desde o início.

### Adicionando peers dinamicamente (join)

```java
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.structures.NGridNode;

public class NGridJoinExample {
  public static void main(String[] args) {
    NGridNode node = null; // suponha start() chamado
    NodeInfo seed = null;  // peer conhecido

    node.join(seed);
  }
}
```

### Autodiscovery via seed node

O NGrid suporta autodiscovery: um nó novo pode buscar automaticamente a configuração do cluster conectando-se a um seed node. Configure via YAML:

```yaml
autodiscover:
  enabled: true
  seed: "192.168.1.10:9011"
  secret: "meu-segredo-compartilhado"
```

Quando habilitado, durante o `start()`:
1. O nó conecta ao seed via socket TCP.
2. Envia um handshake seguido de `CONFIG_FETCH_REQUEST`.
3. Recebe a configuração do cluster (peers, filas, mapas).
4. Salva a configuração localmente e desativa o autodiscover para reinícios futuros.

### Ciclo de vida do nó (start/close) e boas práticas

- **`start()`**: sobe transporte TCP, coordenação (heartbeat + eleição), replicação (op-log do líder + timeout), e por fim as fachadas `DistributedQueue`/`DistributedMap`.
- **`close()`**: encerra as fachadas e serviços, para o replicador, coordenação, scheduler e transporte (best-effort; se houver erro de IO, propaga o primeiro).
- **Boas práticas**:
  - Sempre use `try-with-resources` com `NGridNode`.
  - Evite reusar o mesmo `nodeId` em dois processos ao mesmo tempo.
  - Garanta que `dataDirectory` seja persistente se você quiser durabilidade/restart.

```mermaid
sequenceDiagram
participant App as App
participant Node as NGridNode
participant C as ClusterCoordinator
participant R as ReplicationManager

App->>Node: start()
Node->>C: start()
Node->>R: start()
Note over Node: Node pronto para aceitar chamadas via DistributedQueue/Map
App->>Node: close()
Node->>R: close()
Node->>C: close()
```

## 3) DistributedQueue (fila distribuída)

### API principal

- `offer(T value)` — insere sem key/headers
- `offer(byte[] key, T value)` — insere com routing key
- `offer(byte[] key, NQueueHeaders headers, T value)` — insere com routing key e headers customizados
- `Optional<T> peek()`
- `Optional<T> poll()`
- `Optional<T> pollWhenAvailable(Duration timeout)` (long-poll com notificação)
- `DistributedQueueConsumer<T> openConsumer(String groupId, String consumerId)` — abre consumer lógico com cursor persistente
- `void subscribe()` / `void unsubscribe()` — gerencia inscrição em notificações do líder

### Observações importantes

- Se você chamar em um **follower**, a operação será encaminhada ao **líder** via `CLIENT_REQUEST/CLIENT_RESPONSE`. A exceção é o `poll()` de uma fila `DELETE_ON_CONSUME`: chamado num follower, ele é **sempre recusado** com `IllegalStateException`, sem remover nada. Chame-o no líder.
- No backend, o NGrid usa `QueueClusterService` + `ReplicationManager` e persiste em `NQueue` local (um diretório por nó).
- **Consumo Persistente**: Ao chamar `poll()`, o sistema identifica automaticamente o `NodeId` do nó que fez a requisição. Se a fila estiver configurada em modo `RetentionPolicy.TIME_BASED`, o cluster gerenciará um offset persistente para este consumidor. Isso garante que, se o nó cair e voltar, continuará lendo a partir da última mensagem não consumida por ele.
- **Subscribe/Notify (reduz storm)**: filas fazem subscribe automático no líder. Use `pollWhenAvailable(...)` para esperar notificação antes de buscar dados.

### Modos de consumo (Queue vs Log)

No NGrid moderno (configurado via `dataDirectory` + `queues`), o modo padrao e **TIME_BASED** (log/stream).
O modo **DELETE_ON_CONSUME** fica restrito ao legado (`queueDirectory`) e nao e exposto no YAML do NGrid.

- **TIME_BASED (log/stream)**: o item permanece por tempo e cada consumidor avanca seu **offset** individual.
- **DELETE_ON_CONSUME (legado)**: o item e removido no commit. Todos os consumidores avancam o mesmo ponteiro global.

### Consumer Lógico (`openConsumer`)

O caminho recomendado para consumo distribuído em filas `TIME_BASED` é o consumer lógico, introduzido em 3.6.5:

```java
DistributedQueue<String> events = node.getQueue("events", String.class);
DistributedQueueConsumer<String> consumer = events.openConsumer("billing", "worker-1");

consumer.peek();      // lê sem avançar o cursor
consumer.poll();      // avança o cursor e retorna Optional<T>
consumer.position();  // retorna o offset atual do cursor
consumer.seek(0L);    // replay explícito desde o início

// Long-poll (bloqueia até nova mensagem ou timeout)
Optional<String> msg = consumer.pollWhenAvailable(Duration.ofSeconds(5));
```

**Vantagens sobre o `poll()` legado:**

| Característica | `poll()` legado | `openConsumer(...)` |
|---|---|---|
| Identidade do cursor | Acoplada ao `NodeId` físico | `groupId` + `consumerId` (estável) |
| Múltiplos consumidores por nó | Não | Sim (cada consumer tem seu cursor) |
| Seek/replay | Não | Sim (`seek(offset)`) |
| Posição actual | Não | Sim (`position()`) |

> **API interna:** O cursor é implementado via `QueueConsumerCursor` e persiste offsets no mapa de offsets do cluster (`_ngrid-queue-offsets`) usando uma chave codificada `cg:<base64(groupId)>:<base64(consumerId)>`.

Exemplo de log distribuido com consumidores lógicos independentes:

```java
DistributedQueue<String> events = node.getQueue("events", String.class);

// Consumidor A (logico, estavel)
DistributedQueueConsumer<String> billingWorker = events.openConsumer("billing", "worker-1");
Optional<String> a1 = billingWorker.poll();

// Consumidor B (logico, diferente)
DistributedQueueConsumer<String> analyticsWorker = events.openConsumer("analytics", "worker-1");
Optional<String> b1 = analyticsWorker.poll();

// Consumo legado (NodeId-based, compatibilidade)
Optional<String> legacy = events.poll();
```

> Importante: consumer lógico (`openConsumer`) persiste offsets por `groupId:consumerId`. O path legado persiste por `NodeId`. Use IDs estáveis para continuidade após restart. Se o retention expirar, o offset pode ser avançado para o item mais antigo disponível.

### Garantia de entrega: best effort

A fila distribuída entrega em regime de **best effort**. Sem confirmação do consumidor, um item pode chegar repetido e, nos casos abaixo, pode não chegar. Quem consome precisa tolerar itens repetidos.

| Chamada | O que pode acontecer |
|---|---|
| `offer()` num follower | Se a resposta do líder se perde, a chamada é repetida (até três vezes), e o item pode entrar **duplicado**. |
| `offer()` que lança | O item pode ter entrado ou não. Repetir pode duplicar. |
| `poll()` em fila `DELETE_ON_CONSUME` | Só funciona no líder. Se lança por prazo estourado, o líder guarda o item e o entrega no `poll()` seguinte. Se o líder muda ou o processo cai antes disso, o item pode ter sido removido sem chegar à aplicação: **no máximo 1 por chamada**. |
| `openConsumer(...).poll()`, ou `poll()` em fila `TIME_BASED`, num follower | Se a resposta do líder se perde (prazo ou conexão), o cursor já avançou e o item é **pulado: no máximo 1 por chamada**. Ele continua na fila até a retenção vencer. |
| `openConsumer(...).poll()` que lança no líder | O líder guarda o item e o entrega no `poll()` seguinte do mesmo consumidor. Esse registro vive na memória do líder: se o líder muda antes, vale o cursor que ficou gravado, e o item pode ser pulado. |

O `poll` só é repetido sozinho quando a resposta do líder prova que ele não executou (nó que não é o líder ou que ainda está sincronizando). Nos outros erros, a exceção chega na primeira tentativa, e quem decide é a aplicação: um novo `poll()` traz o item seguinte, ou o item guardado, se o líder ainda for o mesmo.

Limites que valem para todas as chamadas:

- **O cursor avança antes do processamento.** Se o processo cai depois do `poll()` e antes de tratar o item, ele não volta para aquele consumidor.
- **`peek()` não reserva o item.** Se o líder muda entre o `peek()` e o `poll()`, o `poll()` pode avançar por cima de um item diferente do que foi lido.
- **Replicação assíncrona.** Uma escrita confirmada, inclusive a do cursor, pode se perder na queda do líder.
- **Retenção.** Um consumidor atrasado além da retenção é avançado para o item mais antigo disponível.
- **Cursor e snapshot.** O cursor guarda o número do registro na fila do líder, e cada nó numera os registros da própria fila. Um nó reinstalado por snapshot recomeça a numeração. Se ele vira líder, um consumidor com o cursor maior que o fim da fila dele recebe vazio até a fila alcançar aquele número, e o que chegar até lá é pulado. Com o cursor dentro da fila, ele pode pular ou repetir itens na troca, sem nenhum sinal.
- **Vários consumidores.** Use um consumidor por vez para cada par `groupId`/`consumerId`. Numa fila `DELETE_ON_CONSUME`, vários `poll()` simultâneos no líder podem receber o mesmo item e perder outro.

Quando o líder muda, só relê itens o consumidor cujo cursor nenhum nó lembra. Quem continua no mesmo nó envia o cursor que tem ali, e o novo líder parte dele.

### Consumidor parado com itens na fila

Sinal, no log do líder, no máximo uma vez por minuto para cada consumidor:

```
NGRID_QUEUE_POSITION_PAST_END queue=eventos group=billing consumer=worker-1 position=270 end=21: ...
```

O consumidor está na posição 270, e o último registro da fila deste líder é o 21. Ele recebe vazio até a fila passar da posição 270, e os itens gravados até lá são pulados. Acontece depois de uma troca de líder, quando o líder novo foi instalado por snapshot ou assumiu sem ter recebido os últimos registros do anterior. Um consumidor em dia (posição igual a `end + 1`) não gera o aviso. O NGrid não muda a posição sozinho, porque dela não dá para saber em que item o consumidor parou.

Para sair, a aplicação abre o consumidor com um **`consumerId` que nunca foi usado** naquele grupo:

1. Pare o consumidor antigo.
2. Escolha de onde o novo começa:
   - **sem perder nada, com repetição:** não faça mais nada. O consumidor novo começa no registro mais antigo que a retenção guardou.
   - **só o que chegar daqui em diante:** chame `seek(end + 1)` antes do primeiro `poll()`, com o `end` do aviso. O que o consumidor antigo não leu fica para trás.
   - **um meio-termo:** `seek(n)`, com `n` menor que `end + 1`, relê os últimos `end + 1 - n` registros.
3. Troque o `consumerId` em toda configuração que abre esse consumidor. O antigo volta parado se for reaberto.

```java
DistributedQueueConsumer<String> consumer = events.openConsumer("billing", "worker-1b");
consumer.seek(22L); // opcional: end + 1
```

Não há como retomar exatamente do ponto em que o consumidor parou. Não use `seek()` para trás no consumidor antigo: o mapa de cursores do cluster só aceita posição maior que a gravada, e a chamada pode ser ignorada sem erro.

O `poll()` do próprio `DistributedQueue` usa o identificador do nó como consumidor (`node=` no aviso). Ele não tem `seek()`, e não há como reposicioná-lo: passe a usar `openConsumer`.

#### Numeração depois de um snapshot

Uma fila instalada por snapshot numera a partir de 0, como uma fila nova. Enquanto a retenção não descartou nada, ela numera igual à fila de origem, e a troca de líder não muda a posição do consumidor. Depois do primeiro descarte, as numerações são diferentes, e os limites de "Cursor e snapshot" valem.

Nós instalados por snapshot até a 8.15 começaram em 1 e continuam assim. Entre um deles e um nó que começou em 0, a diferença de uma posição permanece: a troca de líder repete ou pula um item. Ela some quando o nó recebe um snapshot novo já nesta versão, de um líder que numera a partir de 0 e ainda não descartou nada.

**Na atualização da 8.15 para a 8.16.** O que decide a numeração é a versão do nó que **recebe** o snapshot, e ela fica gravada no disco dele. A atualização em si não renumera nada: um nó parado de forma limpa volta com a mesma numeração. O caso misto aparece quando há, no mesmo cluster:

- um nó que recebeu snapshot na 8.15 ou antes (começa em 1); e
- um nó que recebeu snapshot já na 8.16, ou que tem a fila desde o início (começa em 0).

Se todos os nós receberam snapshot na 8.15, eles estão alinhados entre si, e o **primeiro** snapshot recebido na 8.16 os desalinha. Um nó recebe snapshot quando entra no cluster sem dados e o histórico do líder já foi cortado, quando volta de uma queda, quando fica atrasado além do histórico do líder, quando estava à frente dele ou quando cede numa disputa de liderança. Com `affinityHandbackMode` ligado, também recebe toda vez que o nó preferido retoma a liderança, o que inclui a atualização dele.

**Nenhuma ordem de atualização evita o caso misto**, porque a numeração antiga está no disco e o próximo snapshot pode vir a qualquer momento depois. O que reduz a chance durante a atualização:

1. Pare e atualize um nó de cada vez, sempre com parada limpa, e espere ele alcançar o líder antes do próximo.
2. Não apague o diretório de dados para "alinhar" os nós. Se a retenção já descartou registros, o nó volta com uma numeração muito menor, e os consumidores podem ficar além do fim da fila.
3. Conte com um item repetido ou pulado por consumidor a cada troca de líder entre nós de numeração diferente. Esvaziar a fila antes da troca não evita isso: o item pulado passa a ser o próximo a chegar.

### Resiliencia em filas (catch-up e reenvio)

Quando um follower fica atrasado, o NGrid combina **reenvio de sequencias** com **snapshot em chunks**:

- **Gap curto**: o follower solicita ao lider o reenvio das sequencias faltantes e aplica na ordem correta.
- **Gap grande**: se o atraso ultrapassar o limiar de sincronizacao (por padrao ~500 operacoes), o follower inicia **catch-up por snapshot**, em chunks (ex.: 1000 itens por chunk).

Isso garante que um no que ficou offline consiga recuperar rapidamente o estado da fila, mesmo que muitos eventos tenham ocorrido.

```java
// Exemplo conceitual: follower atrasado entra no cluster
NGridNode follower = new NGridNode(NGridConfig.builder(infoF)
    .addPeer(infoL)
    .dataDirectory(dirF)
    .addQueue(QueueConfig.builder("orders").build())
    .replicationFactor(1)
    .build());
follower.start();

// O follower detecta lag e dispara sincronizacao automatica
```

## 4) DistributedMap (mapa distribuído)

> **`DistributedMap<K,V>` implementa `java.util.Map<K,V>`** — é um drop-in de `ConcurrentHashMap`.
> Os métodos do contrato `Map` (`get`/`put`/`remove`) retornam `V` (ou `null`); use as variantes
> `*Optional` quando preferir `Optional<V>`.

### API principal (contrato `java.util.Map`)

- `V put(K key, V value)` — retorna o valor anterior ou `null` (replicado)
- `V get(Object key)` — consistência `STRONG` (padrão, roteia ao líder), `null` se ausente
- `V remove(Object key)` — retorna o valor anterior ou `null` (replicado)
- `boolean containsKey(Object key)` / `boolean containsValue(Object value)` — leitura local (eventual consistency)
- `Set<K> keySet()` / `Collection<V> values()` / `Set<Map.Entry<K,V>> entrySet()` — snapshots locais imutáveis
- `int size()` / `boolean isEmpty()` — contagem local (eventual consistency)
- `void putAll(Map<? extends K, ? extends V> entries)` — insere múltiplos entries (cada put é replicado individualmente)
- `void clear()` — **esvazia todas as réplicas** mantendo o mapa reutilizável (replicado)

### Extensões (variantes `Optional` e ciclo de vida)

- `Optional<V> getOptional(K key)` / `getOptional(K key, Consistency consistency)` — leitura com `Optional` e/ou nível de consistência
- `Optional<V> putOptional(K key, V value)` / `Optional<V> removeOptional(K key)`
- `void removeByPrefix(String prefix)` — remove entries por prefixo (operação local, sem replicação)
- `void destroy()` / `void destroyLocal()` — destrói o mapa (replicado / apenas local), apagando a persistência

### Níveis de consistência para leitura

O `get()` aceita um segundo argumento `Consistency` para controlar o trade-off entre latência e frescor dos dados:

```java
import dev.nishisan.utils.ngrid.structures.Consistency;

DistributedMap<String, String> map = node.getMap("users", String.class, String.class);

// STRONG (padrão): sempre roteia ao líder — dado mais fresco, maior latência
Optional<String> strong = map.get("user-1"); // equivale a get("user-1", Consistency.STRONG)

// EVENTUAL: lê da réplica local — menor latência, pode estar defasado
Optional<String> eventual = map.get("user-1", Consistency.EVENTUAL);

// BOUNDED: lê da réplica local se o lag de replicação for aceitável
Optional<String> bounded = map.get("user-1", Consistency.bounded(5)); // maxLag=5 sequências
```

| Nível | Roteia ao líder? | Garantia |
|---|---|---|
| `STRONG` | Sempre | Dado mais recente |
| `EVENTUAL` | Nunca | Dado potencialmente defasado |
| `BOUNDED` | Se lag > maxLag | Frescor limitado pelo maxLag |

### Múltiplos mapas (nomeados)

- `node.map(K.class, V.class)` continua existindo e retorna o **mapa padrão**, cujo nome é `config.mapName()` (padrão: `default-map`).
- Para criar/usar **vários mapas independentes** no mesmo cluster, use `node.getMap("map-name", K.class, V.class)`:

```java
DistributedMap<String, String> users = node1.getMap("users", String.class, String.class);
DistributedMap<String, String> sessions = node2.getMap("sessions", String.class, String.class);

users.put("u1", "alice");
sessions.put("s1", "token-123");
```

> Nota importante: como cada mapa registra handlers de replicação por nome, **crie o mesmo mapa em todos os nós** (chamando `getMap(...)`) antes de começar a escrever, para evitar que followers recebam replicações de um mapa que ainda não foi inicializado localmente.

### Observações importantes

- No estado atual, o mapa é mantido em memória (`ConcurrentHashMap`) e replicado via `ReplicationManager`.
- `get()` com `Consistency.STRONG` (padrão) é roteado ao líder na fachada (`DistributedMap`), mantendo um modelo simples de consistência.
- Operações de escrita (`put`/`remove`) verificam se o líder possui lease válido antes de aceitar.

### Persistência local do mapa (opcional)

Você pode habilitar persistência em disco para o mapa **por nó** (cada nó escolhe).

Modos:

- `DISABLED` (padrão)
- `ASYNC_NO_FSYNC`
- `ASYNC_WITH_FSYNC`

Com `DISABLED`, os dados locais do mapa são perdidos ao reiniciar, inclusive após shutdown normal.
Se o diretório de replicação contém progresso anterior, o nó precisa reconstruir o mapa por snapshot
de um líder sobrevivente antes de anunciar esse progresso ou assumir liderança. Sem uma réplica
disponível, permanece inelegível; o cursor persistido sozinho não permite recuperar os dados.

Habilitar persistência em um diretório que antes continha somente os cursores também exige essa
recuperação: arquivos novos de WAL não recuperam retroativamente o prefixo perdido. Para recuperar
um cluster após a parada de todos os nós, configure persistência dos mapas antes de produzir dados.

Arquivos por mapa:

```
{mapDirectory}/{mapName}/
├── wal.log
├── snapshot.dat
└── map.meta
```

Exemplo de configuração (API legada — mapa único):

```java
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.map.NMapPersistenceMode;
import dev.nishisan.utils.ngrid.structures.NGridConfig;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.ngrid.structures.QueueConfig;

import java.nio.file.Path;

public class NGridMapPersistenceExample {
  public static void main(String[] args) {
    NodeInfo local = new NodeInfo(NodeId.of("node-1"), "127.0.0.1", 9011);

    NGridConfig cfg = NGridConfig.builder(local)
        // bootstrap do cluster (exemplo)
        // .addPeer(...)
        .replicationFactor(2)
        // fila distribuída (obrigatório hoje)
        .dataDirectory(Path.of("/tmp/ngrid/node-1"))
        .addQueue(QueueConfig.builder("queue").build())
        // mapa: persistência local (opcional)
        .mapDirectory(Path.of("/tmp/ngrid/node-1/maps"))
        .mapName("default-map") // nome do mapa padrão (usado por node.map(...))
        .mapPersistenceMode(NMapPersistenceMode.ASYNC_WITH_FSYNC)
        .build();

    try (NGridNode node = new NGridNode(cfg)) {
      node.start();
      // node.map(String.class, String.class)...
      // node.getMap("users", String.class, String.class)...
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
```

Exemplo de configuração (API nova — multi-map via `MapConfig`):

```java
import dev.nishisan.utils.ngrid.structures.MapConfig;
import dev.nishisan.utils.map.NMapPersistenceMode;

NGridConfig cfg = NGridConfig.builder(local)
    .dataDirectory(Path.of("/var/ngrid/node-1"))
    .addQueue(QueueConfig.builder("events").build())
    .addMap(MapConfig.builder("users")
        .persistenceMode(NMapPersistenceMode.ASYNC_WITH_FSYNC)
        .build())
    .addMap(MapConfig.builder("cache")
        .persistenceMode(NMapPersistenceMode.DISABLED) // OK para DEV
        .build())
    .replicationFactor(2)
    .build();
```

Notas:

- A persistência é **local** e não altera o modelo de consistência do cluster.
- `ASYNC_WITH_FSYNC` prioriza durabilidade em crash; `ASYNC_NO_FSYNC` prioriza performance.

## 5) Leader Reelection (baseada em RTT)

O NGrid suporta reeleição de líder baseada em latência de rede (RTT). Quando habilitada, o cluster pode sugerir a migração da liderança para um nó com melhor RTT.

```java
NGridConfig cfg = NGridConfig.builder(local)
    .leaderReelectionEnabled(true)
    .leaderReelectionInterval(Duration.ofSeconds(5))       // intervalo de avaliação
    .leaderReelectionCooldown(Duration.ofSeconds(60))      // cooldown entre reeleições
    .leaderReelectionMinDelta(20.0)                         // delta mínimo de RTT (ms)
    // ... demais configs
    .build();
```

| Parâmetro | Default | Descrição |
|---|---|---|
| `leaderReelectionEnabled` | `false` | Habilita/desabilita a reeleição |
| `leaderReelectionInterval` | 5s | Frequência de avaliação de RTT |
| `leaderReelectionCooldown` | 60s | Tempo mínimo entre reeleições |
| `leaderReelectionSuggestionTtl` | 30s | TTL de uma sugestão de reeleição |
| `leaderReelectionMinDelta` | 20.0 | Delta mínimo de RTT (ms) para disparar sugestão |

## 6) Métricas e Observabilidade

O NGrid expõe métricas e alertas para monitoramento operacional.

### Snapshot operacional

```java
NGridOperationalSnapshot snapshot = node.operationalSnapshot();

System.out.println("Leader: " + snapshot.leaderId());
System.out.println("Is Leader: " + snapshot.isLeader());
System.out.println("Active Members: " + snapshot.activeMembersCount());
System.out.println("Replication Lag: " + snapshot.lag());
System.out.println("Pending Ops: " + snapshot.pendingOps());
System.out.println("Reachable: " + snapshot.reachable() + "/" + snapshot.totalNodes());
```

### Alert Engine

O `NGridAlertEngine` monitora condições operacionais e dispara alertas automaticamente:

```java
node.addAlertListener(alert -> {
  System.out.println("[ALERT] " + alert);
});
```

### Dashboard Reporter

Quando o `dataDirectory` está configurado, o NGrid grava automaticamente um arquivo `dashboard.yaml` com o estado operacional a cada 10 segundos.

## 7) Utilitários

### 7.1) LeaderElectionUtils (somente cluster + eleição)

Quando você quer apenas "descoberta + eleição de líder" (sem usar `NGridNode` completo), use `LeaderElectionUtils`.

```java
import dev.nishisan.utils.ngrid.LeaderElectionListener;
import dev.nishisan.utils.ngrid.LeaderElectionUtils;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinatorConfig;
import dev.nishisan.utils.ngrid.cluster.transport.TcpTransport;
import dev.nishisan.utils.ngrid.cluster.transport.TcpTransportConfig;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

public class LeaderElectionOnlyExample {
  public static void main(String[] args) {
    NodeInfo local = new NodeInfo(NodeId.of("node-1"), "127.0.0.1", 9021);

    TcpTransport transport = new TcpTransport(
        TcpTransportConfig.builder(local)
            .connectTimeout(Duration.ofSeconds(5))
            .reconnectInterval(Duration.ofSeconds(2))
            .build()
    );
    transport.start();

    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    LeaderElectionUtils.LeaderElectionService svc =
        LeaderElectionUtils.create(transport, ClusterCoordinatorConfig.defaults(), scheduler);

    svc.addLeaderElectionListener(new LeaderElectionListener() {
      @Override
      public void onLeadershipChanged(boolean isLeader, NodeId leaderId) {
        System.out.println("isLeader=" + isLeader + " leaderId=" + leaderId);
      }
    });

    svc.start();
  }
}
```

> Nota: o `LeaderElectionService#close()` fecha internamente o `ClusterCoordinator`, que encerra o scheduler (veja o javadoc do utilitário). Use um scheduler dedicado.

### 7.1.1) Eventos de liderança (diferença entre `LeadershipListener` e `LeaderElectionListener`)

- **`LeadershipListener`**: notificado quando o líder observado muda (mesmo que o nó local não ganhe/perca liderança).
- **`LeaderElectionListener`**: notificado quando o nó local ganha/perde liderança.

```mermaid
sequenceDiagram
participant C as ClusterCoordinator
participant LL as LeadershipListener
participant EL as LeaderElectionListener

C->>C: recomputeLeader()
alt leader mudou
  C-->>LL: onLeaderChanged(newLeader)
  alt local ganhou/perdeu liderança
    C-->>EL: onLeadershipChanged(isLeader, newLeader)
  end
end
```

### 7.2) StatsUtils (métricas simples)

O `NQueue` já expõe contadores internos por `StatsUtils` (ex.: `queue.getStats()`), mas você também pode usar `StatsUtils` diretamente:

```java
import dev.nishisan.utils.stats.StatsUtils;

public class StatsUtilsExample {
  public static void main(String[] args) {
    StatsUtils stats = new StatsUtils();
    stats.notifyHitCounter("requests.total");
    stats.notifyAverageCounter("latency.ms", 10L);
    stats.notifyAverageCounter("latency.ms", 20L);

    System.out.println("requests.total=" + stats.getCounterValue("requests.total"));
    System.out.println("latency.avg=" + stats.getAverage("latency.ms"));
  }
}
```

## Boas práticas e troubleshooting

### Portas e bind

- Cada nó precisa de uma porta TCP única (host/port em `NodeInfo`) para bind no `TcpTransport`.
- Em testes automatizados, prefira portas efêmeras (exemplo: `NGridIntegrationTest`).

### Durabilidade da escrita

- A escrita é confirmada depois de aplicada no op-log durável do líder; os seguidores replicam de forma assíncrona,
  puxando o stream. `replicationFactor` e `strictConsistency` não mudam isso.
- Uma escrita confirmada pode se perder numa queda abrupta do líder antes de algum seguidor recebê-la, e um líder
  novo pode assumir atrasado. Dados que exigem confirmação por maioria precisam desse quórum no nível da aplicação.

### Persistência (fila)

- Se você quer mais durabilidade, mantenha `NQueue.Options.withFsync(true)` (default).
- Para alta taxa de escrita em dev/benchmark, `withFsync(false)` pode ser aceitável (com risco de perda no crash).
