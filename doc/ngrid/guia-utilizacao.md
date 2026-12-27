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

      // Consumo tradicional (Queue Mode - destrutivo)
      Optional<String> polledFollower = q2.poll(); // roteia para líder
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

- Se você chamar em um **follower**, a operação será encaminhada ao **líder** via `CLIENT_REQUEST/CLIENT_RESPONSE`.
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
- **Escrita interrompida tem resultado desconhecido.** Se a thread que chama `put`/`offer` no líder for interrompida
  durante a espera da confirmação, a chamada lança `IllegalStateException("Replication operation interrupted")` e a
  flag de interrupção continua ligada. Isso não quer dizer que a escrita foi recusada: ela pode já estar no op-log e,
  nesse caso, é aplicada e replicada normalmente. Repetir a chamada pode gravar de novo: numa fila, o item duplica;
  num mapa, a repetição pode sobrescrever um valor mais novo. Se a duplicata importa, leve um identificador próprio no
  item e descarte repetidos no consumo.
- **Escrita que expira também tem resultado desconhecido.** O timeout (`operationTimeout`) encerra a espera, não a
  escrita: ela já está no op-log e será aplicada no líder e nos seguidores, na vez dela.
- **O líder aplica cada tópico em ordem, uma escrita por vez.** Uma aplicação lenta atrasa as seguintes do mesmo tópico, e
  elas podem expirar esperando; os outros tópicos não são afetados.
- **Leitura no líder depois de uma escrita não confirmada pode trazer o valor antigo.** Se a escrita expirou ou foi
  interrompida, a aplicação dela pode ainda estar pendente, e a leitura não espera por ela.

### Tópico que recusa escritas por falha no op-log

Quando a gravação de um registro no op-log falha (disco cheio, por exemplo), a escrita é recusada e o arquivo é
cortado de volta ao fim do último registro aceito. Se o corte também falhar, o tópico passa a recusar todas as escritas
até ele funcionar: aceitar outra por cima deixaria o registro recusado no op-log. Cada tópico tem o seu arquivo, então a
recusa vale só para ele; se a causa for o disco, os outros tópicos do nó tendem a falhar também.

**O que quem chama recebe.** No líder, `put`/`offer` lança `IllegalStateException("Replication operation failed")`, com a
causa `RELAY_STREAM op-log append failed (seq ..., topic ...)`. Num nó que encaminha a escrita ao líder, a exceção tem a
mesma mensagem, sem a causa, e só sai depois das repetições automáticas. A escrita não foi aplicada no líder.

**Como reconhecer.** O log do líder traz o motivo; a exceção, não:

- `NGRID_OPLOG_WRITES_REFUSED topic= file= position= refused= tail= cause=` (SEVERE), quando uma gravação é recusada, no
  máximo uma vez a cada 60 s por tópico, mesmo que o disco oscile. `refused` conta as gravações recusadas desde a
  última linha de volta, inclusive as que não tiveram linha própria. `tail` diz o estado do arquivo naquela hora:
  - `tail=cut`: nada da escrita recusada ficou no arquivo, e a próxima é tentada normalmente (disco cheio, em geral);
  - `tail=pending`: o corte falhou, e o tópico recusa tudo até ele funcionar;
- `NGRID_OPLOG_WRITES_RESUMED topic= file= position= refused=` (INFO), quando a primeira gravação é aceita depois de uma
  linha de recusa.

Uma linha de volta recente não garante que o tópico está aceitando: se a recusa recomeça a menos de 60 s da última linha
de recusa, ela só aparece na primeira tentativa depois desse prazo. A confirmação é o resultado das escritas: o tópico
voltou quando `put`/`offer` retorna sem a exceção acima. Não há métrica de escritas recusadas.

**Se o op-log do tópico nem abrir**, os marcadores são outros. O nó não sabe até onde o tópico foi numerado, então, além
de recusar as escritas dele, não responde aos pedidos dos seguidores e não segue o líder nesse tópico. Os outros tópicos
seguem. Cada escrita e cada pedido tentam abrir de novo, e não é preciso reiniciar depois do conserto:

- `NGRID_OPLOG_OPEN_FAILED topic= dir= failures= cause= action=refuse` (SEVERE), no máximo uma vez a cada 60 s por tópico.
  Confira o espaço, as permissões e os arquivos do diretório em `dir`. A causa da exceção de quem escreve no líder é
  `The op-log of topic ... does not open, write rejected`;
- `NGRID_OPLOG_OPEN_RECOVERED topic= dir= failures= opLogNewest=` (INFO), quando ele abre.

Um líder com um op-log que não abre continua líder, porque os outros tópicos funcionam. Ele também recusa o pedido de
handback, com `no usable op-log for [...]`, sem parar de aceitar escritas, e o candidato pede de novo mais tarde: o nó
preferido não teria como copiar esse tópico. A recusa acaba sozinha quando o op-log abre e o tópico termina de aplicar o
que o líder anterior deixou. Se o conserto demorar e for preciso que outro nó assuma, pare o líder.

**Num seguidor**, os dois casos são diferentes:

- `NGRID_OPLOG_WRITES_REFUSED` não recusa escrita de ninguém: o nó continua aplicando o que recebe, mas a cópia dele do
  op-log fica sem os registros desse período. Se ele assumir a liderança, um seguidor atrasado que precise desse trecho
  pode parar de avançar;
- com `NGRID_OPLOG_OPEN_FAILED`, o tópico para de seguir o líder até o op-log abrir, e fica cada vez mais atrasado nesse
  nó.

**Sobra de op-log depois de um handback.** `the op-log of topic ... was not emptied on demotion at N` (SEVERE) sai no nó
que entregou a liderança quando um arquivo do op-log dele não pôde ser apagado. A troca de líder conclui mesmo assim, e o
nó segue o líder novo. Até o arquivo sair, o nó não grava no op-log desse tópico e, se voltar a liderar, recusa as
escritas dele. Cada gravação tenta apagar de novo: confira as permissões e o disco do diretório do tópico em
`resend-log`. Reiniciar o nó antes disso não muda a numeração.

**O que fazer.**

1. Confira o espaço livre, a saúde do disco e se o sistema de arquivos de `file` não passou a somente leitura.
2. Corrija a causa. Em geral não é preciso reiniciar: a próxima escrita repete o corte e, se ele funcionar, o tópico
   volta ao normal. O `NGRID_OPLOG_WRITES_RESUMED` sai se a recusa teve linha própria. A exceção é o sistema de arquivos
   que passou a somente leitura: pare o nó, verifique e remonte o sistema de arquivos e suba o nó de novo. O item 3 vale
   também aí.
3. Evite reiniciar o nó antes de corrigir a causa. O reinício não conserta o disco e pode mudar o que aconteceu com a
   última escrita que falhou na gravação:
   - se só um pedaço do registro chegou ao arquivo, ele é descartado na abertura e nada muda. Se nem na abertura der para
     cortá-lo, o op-log do tópico não abre e as escritas continuam recusadas;
   - se o registro chegou inteiro e o que falhou foi o `fsync` (só com `relayDurability(ALWAYS)`), ele volta ao op-log
     como se tivesse sido aceito. O líder não o aplica, mas pode entregá-lo aos seguidores, que ficam com uma escrita que
     o líder não tem. As escritas seguintes recebem números novos e chegam a todos.
4. Se o reinício foi inevitável com `relayDurability(ALWAYS)`, trate essa escrita como de resultado desconhecido e
   compare o líder com os seguidores antes de repeti-la. Se o nó voltou a liderar, `NGRID_SEQUENCE_SEEDED_FROM_OPLOG`
   informa quantas operações podem estar nesse caso (ver "Operações em dúvida depois de uma queda do processo").

### Tópico parado por falha ao aplicar no líder

O op-log aceitou a escrita, mas o líder não consegue gravá-la na fila ou no mapa local. Pular a escrita deixaria o líder
sem um dado que os seguidores têm, então o líder repete a mesma operação até conseguir, com espera de até 1 s entre
tentativas. Os outros tópicos não são afetados.

**O que quem chama recebe.** Escritas novas do tópico são recusadas no líder com `LeaderSyncingException`, que traz a
sequência parada e a causa. Elas não foram gravadas e podem ser repetidas. As que já estavam no op-log expiram com
resultado desconhecido e são aplicadas quando o disco voltar. A mesma recusa aparece, sem erro de disco, quando 10.000
operações do tópico esperam aplicação.

**O que mudou em relação à 8.15.0.** Exemplo com o disco do líder fora e quatro escritas seguidas no mesmo tópico:

| | 8.15.0 | 8.16.0 |
|---|---|---|
| Primeira escrita | aceita, falha na hora com o erro de disco | aceita e repetida; se o disco não volta no prazo da operação, quem escreveu recebe `TimeoutException`, e o líder continua repetindo |
| Três seguintes | aceitas, falham uma a uma na hora com o erro de disco | recusadas na chamada com `LeaderSyncingException`, que traz o erro de disco como causa |
| Quando o disco volta | o líder fica sem as quatro; os seguidores as têm | o líder aplica a primeira em até 1 s e volta a aceitar escritas sozinho, salvo com `reason=io-error-permanent` (abaixo) |

Ou seja, o tópico fica indisponível para escrita enquanto o disco do líder falha, em vez de aceitar escritas que o líder
perde. Quem escreve deve tratar `LeaderSyncingException` como "tente de novo mais tarde", e `TimeoutException` como
resultado desconhecido: não repita sem conferir, porque a escrita será aplicada.

**Como reconhecer.** O log do nó traz:

- `NGRID_APPLY_LANE_STALLED topic= seq= role= reason= sinceMs= attempts= queued= refused= cause=` (SEVERE), no máximo uma
  vez a cada 60 s por tópico. `reason` é `io-error` (repetindo por erro de disco), `io-error-permanent`
  (repetindo, mas só o reinício resolve), `slow-apply` (uma aplicação passou de 10 s) ou `queue-full`. `refused` conta
  as escritas recusadas até ali;
- `NGRID_APPLY_LANE_RESUMED topic= queued= refused=` (INFO), quando o tópico volta a andar;
- `NGRID_APPLY_LANE_THREAD_DIED topic= unfinishedSeq=` (SEVERE) e `NGRID_APPLY_LANE_THREAD_RESTARTED topic=` (WARNING),
  quando a thread que aplica o tópico morre por um erro da JVM, como falta de memória, e outra assume em cerca de 1 s. A
  operação em curso não é pulada. Investigue a causa, que vem no log;
- `NGRID_LEADER_APPLY_FAILED topic= seq=` (SEVERE), quando o erro não é de disco, ou é de disco mas o `apply` já tinha
  escrito em outro tópico. Essa operação não é repetida: quem chamou recebe o erro, os seguidores a aplicam se
  conseguirem, e o líder pode ficar diferente deles;
- `NGRID_APPLY_REENTRANT_WAIT topic= seq=` (SEVERE), uma vez por tópico, quando o handler espera, dentro do `apply`, uma
  escrita do próprio tópico. Ver "Escrever dentro do `apply`" abaixo.

**O que fazer.**

1. Confira o espaço livre e a saúde do disco em que ficam os dados do tópico.
2. Corrija a causa. Na maioria dos casos o tópico volta sozinho na tentativa seguinte.
3. Com `reason=io-error-permanent`, a repetição não vai funcionar: corrija a causa e reinicie o nó. O aviso sai assim
   que isso é percebido. Acontece quando:
   - o mapa parou de gravar por uma falha de checkpoint (`fail-stopped; restart required`);
   - o arquivo da fila foi fechado (`ClosedChannelException`), por exemplo porque uma thread da aplicação foi
     interrompida no meio de uma leitura ou escrita da fila;
   - o arquivo termina antes do registro que deveria ter (`EOFException`), sinal de arquivo cortado ou alterado por
     fora.
4. Com outro nó no ar, o nó reiniciado refaz os tópicos por snapshot do líder. **Num cluster de um nó só, reiniciar com o
   tópico parado perde o que estava no op-log e ainda não tinha sido aplicado**: não há de quem copiar. Quem fez essas
   escritas recebeu timeout ou erro, nunca sucesso.

**Quando o nó parado deixa de ser o líder.** Ele termina as próprias operações antes de seguir o líder novo, só nesse
tópico. `role=demoted` no `NGRID_APPLY_LANE_STALLED` indica essa situação. Enquanto a parada durar, para esse tópico
nesse nó:

- o nó não copia o que o líder novo produz. Num cluster de dois nós, o tópico fica com uma cópia só: se o líder novo cair
  nesse intervalo, o que ele produziu no tópico se perde;
- o detector que reinstala um nó que está à frente do líder (`NGRID_FOLLOWER_AHEAD_OF_LEADER`) não roda. Se o líder antigo
  tinha escritas que o novo não recebeu, a diferença pode não ser percebida quando o tópico voltar. Compare os dois nós.

**Mapa destruído.** `destroy` não deixa o tópico parado: uma escrita que ficou para depois dele termina com
`Map persistence is closed`, mesmo que o mapa já estivesse com a gravação parada. Se o tópico já está parado, o
`destroy` também é recusado até ele voltar.

A parada termina quando o disco volta, quando um snapshot do tópico é instalado com sucesso ou quando o nó é parado. Se o nó
voltar a liderar ainda parado, só esse tópico recusa escritas. Um pedido de handback feito a um líder com tópico parado é
recusado com `local apply stalled for [...]` e repetido pelo candidato mais tarde. O mesmo vale para um tópico cujo op-log
não abre, com `no usable op-log for [...]`.

### Vazão, fila e fechamento com a aplicação em ordem

Vale com a aplicação local no líder ligada (`leaderLocalApply(true)`, o padrão). Com ela desligada nada disto muda: o
líder confirma a escrita sem aplicá-la.

**Vazão de um tópico.** Uma operação de cada vez: no máximo 1 ÷ tempo do `apply`, qualquer que seja o número de
escritores. A 8.15.0 chegava a quatro vezes isso, aplicando fora de ordem. Medido uma vez por versão, com escritores que
esperam cada resultado:

| `apply` | Tópicos | Escritores | 8.15.0 | 8.16.0 |
|---|---|---|---|---|
| 10 ms | 1 | 1 | 95 escritas/s | 96 escritas/s |
| 10 ms | 1 | 8 | 393 escritas/s (20 ms cada) | 98 escritas/s (81 ms cada) |
| 10 ms | 4 | 8 | 394 escritas/s | 393 escritas/s |

Só perde vazão quem tem vários escritores num mesmo tópico com `apply` lento. Dividir as escritas entre tópicos recupera
a vazão, porque eles não disputam entre si.

**Fila.** Com 10.000 operações do tópico à espera de aplicação, a próxima escrita é recusada na chamada, com
`LeaderSyncingException`, e não fica no op-log. A 8.15.0 não tinha limite. Uma operação que espera mais que o prazo
falha com `TimeoutException` para quem escreveu e é aplicada mesmo assim, como antes.

**Devolução da liderança com fila longa.** Antes de passar a liderança adiante (`affinityHandbackMode`), o líder para de
aceitar escritas e espera a fila de todos os tópicos esvaziar. A devolução só segue se o tópico mais atrasado aplicar a
fila dele dentro do prazo:

> operações na fila × tempo do `apply` ≤ o menor entre metade de `handoverRequestTimeout` e `replicationOperationTimeout`

No padrão são 30 s ÷ 2 = 15 s, e quem limita é `handoverRequestTimeout`. O tempo de um `onHandoverPrepare` da aplicação
sai desses 15 s. Calculado para esse prazo:

| `apply` | Operações de um tópico que cabem no prazo |
|---|---|
| 50 ms | cerca de 300 |
| 10 ms | cerca de 1.500 |
| 1 ms | cerca de 15.000, mais do que o limite de 10.000 da fila: cabe sempre |

Se a fila não esvazia, a devolução é abortada, o líder volta a aceitar escritas e o nó preferido tenta de novo depois de
um intervalo. Nenhuma escrita confirmada se perde. **Com escrita contínua que mantém a fila acima desse limite, a
devolução não conclui até a escrita baixar.** O líder atual continua servindo entre as tentativas, e em cada uma recusa
escritas até o fim do prazo.

Medido com os prazos padrão, três nós, um tópico e `apply` de 50 ms:

| Situação | 8.15.0 | 8.16.0 |
|---|---|---|
| 400 operações na fila e nenhuma escrita nova (3 vezes) | passa na 1ª tentativa, 13 s sem aceitar escrita | aborta na 1ª após 15 s; passa na 2ª, 60 s depois, com mais 0,15 s |
| escrita contínua, que mantém 400 na fila | passa na 1ª tentativa, 13 s sem aceitar escrita | aborta nas 3 tentativas observadas, com 15 s sem aceitar escrita em cada |

Nas duas versões, nenhuma escrita confirmada se perdeu. A 8.15.0 esvaziava a fila até quatro vezes mais depressa porque
aplicava operações em paralelo, fora de ordem. Ela também não conclui acima do limite dela: com escrita contínua mantendo
1.600 na fila, abortou nas 3 tentativas observadas, com 20 s sem aceitar escrita em cada.

Se o log do líder repete `local applies still pending at the grant deadline`:

- reduza a escrita no tópico, ou divida-a entre tópicos, que esvaziam em paralelo;
- corrija o disco ou o `apply` lento;
- se o nó preferido não precisa liderar, baixe a prioridade dele, e ele deixa de pedir a liderança;
- ou aumente `handoverRequestTimeout` no `NGridConfig.Builder`, com o mesmo valor em todos os nós. Cada tentativa pode
  então recusar escritas por mais tempo. Acima de 60 s, quem passa a limitar é `replicationOperationTimeout` (30 s no
  padrão), que também precisa subir. A devolução inteira, com a cópia dos dados para o nó preferido, tem de caber em
  `handoverMaxDuration` (120 s no padrão).

**Fechamento.** `stop()` e `close()` esperam a fila do líder esvaziar, por até 5 s somando todos os tópicos. `close()`
ainda espera até 3 s pelas threads que não terminaram: um `apply` preso soma cerca de 8 s ao fechamento. Outras tarefas
presas podem somar mais, como já podiam: um `onHandoverPrepare` da aplicação e as threads que aplicam o que vem do líder
quando o nó é seguidor. Medido com o nó liderando:

| Situação | 8.15.0 | 8.16.0 |
|---|---|---|
| um `apply` de 3 s em curso | cerca de 5 ms | cerca de 2,7 s |
| um `apply` de 3 s em curso e outro na fila | `stop()` até 13 ms, `close()` até 18 ms | 5,0 s |
| um `apply` que nunca volta, nem interrompido | `stop()` até 6 ms, `close()` 3,0 s | `stop()` 5,0 s, `close()` 8,0 s |

A 8.15.0 não esperava: quem tinha escrito recebia erro, inclusive na operação em curso. Agora a que termina dentro do
prazo é confirmada. Ajuste o tempo que o seu script ou orquestrador dá para o processo parar. Se o prazo de 5 s estoura:

- a parada não é marcada como limpa, e o próximo start refaz os tópicos por snapshot de outro nó;
- quem espera as operações que sobraram recebe erro. Elas estão no op-log;
- `close()` interrompe a thread do tópico e espera mais 3 s por ela. `stop()` sozinho não a interrompe. Se o `apply`
  nunca volta, a thread fica viva, mas não impede a JVM de sair.

### Escrever dentro do `apply`

Vale para quem implementa um `ReplicationHandler`. O líder aplica as escritas de um tópico uma de cada vez, na ordem do
op-log. O `apply` pode iniciar outra escrita, que é aplicada na vez dela, mas não pode esperar, direta ou indiretamente,
o resultado de uma escrita no mesmo tópico: ela só é aplicada depois que o `apply` atual termina. Em outro tópico pode,
desde que os tópicos não acabem esperando um pelo outro.

**Até a 8.15.0 essa espera funcionava** enquanto sobrasse uma das quatro threads que aplicavam as escritas do nó, e
falhava pelo prazo da operação quando não sobrava. A partir da 8.16.0:

- `get()` ou `join()`, no `apply`, sobre uma escrita do mesmo tópico ainda não aplicada lança `IllegalStateException` na
  hora. Vale também para os futuros derivados dela (`thenApply`, `orTimeout`) e para as continuações, que podem rodar na
  thread que aplica o tópico. Um resultado já pronto volta normalmente;
- `get` com prazo também, por mais curto que seja. Quem esperava um pouco e tratava `TimeoutException` passa a receber
  `IllegalStateException`, e precisa tratar essa exceção ou deixar de esperar;
- se a exceção sai do `apply`, a escrita de fora falha para quem a fez, com `NGRID_LEADER_APPLY_FAILED` no log. Os
  seguidores a aplicam, e o líder fica sem ela. A escrita de dentro já tinha sido aceita e é aplicada em todos;
- a espera por outra thread, por `CompletableFuture.allOf`, por `anyOf` de dois ou mais futuros, por
  `minimalCompletionStage().toCompletableFuture()` ou por `outro.thenCombine(escrita, ...)`, e o ciclo entre tópicos não
  são detectados. `anyOf` de um futuro só devolve uma cópia dele no JDK 21, e lança na hora. Nos casos não detectados, o
  tópico para até o prazo da operação e, se a aplicação passar de 10 s, aparece como `NGRID_APPLY_LANE_STALLED
  reason=slow-apply`.

**Como corrigir.** Não espere: deixe a escrita de dentro seguir e trate o resultado numa continuação que não bloqueie,
ou faça a segunda escrita fora do `apply`, depois que a primeira terminar.

**Com erro de disco.** Uma escrita feita no `apply` não é desfeita quando ele falha. O que o líder faz depende do
destino:

- **em outro tópico:** a tentativa que já escreveu em outro tópico não é repetida, porque cada repetição faria mais uma
  cópia lá. A operação falha só no líder, como na 8.15.0, e o tópico anda. Quem escreveu recebe `IllegalStateException`,
  com o tópico e a sequência do que já foi escrito e o erro de disco como causa, e o log traz o mesmo texto em
  `NGRID_LEADER_APPLY_FAILED`. Os seguidores aplicam a operação;
- **no próprio tópico:** o líder repete a operação, mas a escrita que ela já fez não é aceita de novo: a repetição
  recebe `LeaderSyncingException`. Se essa recusa sai do `apply`, a operação falha só no líder, mesmo com o disco já
  bom, e o tópico anda;
- **sem escrita aceita:** a operação é repetida até o disco voltar. Uma escrita recusada não conta.

Prefira tocar o disco antes de escrever, em qualquer tópico: aí a falha acontece sem nada escrito, a operação é repetida
em vez de perdida no líder, e a escrita é aceita quando o disco volta. Com o disco ruim por muito tempo, um handler que
escreve primeiro em outro tópico perde no líder uma operação atrás da outra, porque o tópico não para.

**Não escreva a partir de outra thread do `apply`.** O líder não sabe que a escrita é daquela operação: com o disco
fora, ele a repete, e cada tentativa grava outra cópia no destino. Com o disco fora por 3 s foram 10 cópias, em todos os
nós. Na 8.15.0 era uma, porque a operação falhava na primeira tentativa e ficava faltando no líder.

**Escrever em outro tópico que está parado.** A escrita é aceita, espera na fila daquele tópico e é aplicada, na ordem,
quando o disco dele voltar. Quem escreveu não para. Isso vale para o que é feito dentro do `apply`, inclusive na
continuação de um futuro que já estava pronto. A continuação que roda depois, quando a escrita termina, conta como
escrita de fora e é recusada, mesmo que rode na thread do tópico. Cuidados:

- não espere o resultado. Se o outro tópico demora mais que o prazo da operação para voltar, o `apply` fica preso até o
  prazo e a operação falha só no líder, com `TimeoutException`. Com prazo de 4 s, levou cerca de 5 s. Na 8.15.0 ela
  falhava na hora, com o erro de disco do outro tópico. O log diz qual tópico está parado, e por qual erro;
- o limite de 10.000 operações continua valendo. Com a fila do outro tópico cheia, a escrita é recusada e, se a recusa
  sai do `apply`, a operação falha só no líder, com `NGRID_LEADER_APPLY_FAILED`. Os seguidores a aplicam.

**Durante a devolução da liderança.** Antes de passar a liderança adiante (`affinityHandbackMode`), o líder para de
aceitar escritas e termina de aplicar a fila. A escrita feita de dentro de um desses `apply` também é recusada, com
`LeaderSyncingException`. Se a recusa sai do `apply`, a operação de fora falha só no líder, e os seguidores a aplicam. Já
era assim, mas a 8.16.0 perde mais, porque tem mais operações na fila. Medido com 40 escritas feitas de uma vez num
tópico, em que cada `apply` leva 50 ms e escreve em outro tópico:

| O líder para de aceitar escritas | 8.15.0 | 8.16.0 |
|---|---|---|
| 200 ms depois da primeira | 24 a 28 falham no líder | 36 a 37 falham no líder |
| com cerca de 30 por aplicar | 28 falham no líder | 30 falham no líder |

Quem não escreve de dentro do `apply` não perde nada nessa troca. Para evitar a perda, faça a segunda escrita fora do
`apply`.

### Operações em dúvida depois de uma queda do processo

Depois de uma queda do processo, o nó compara, por tópico, a última posição que gravou com o que está no log de
replicação. As operações desse intervalo estão **em dúvida**: o nó não sabe quais delas já tinha aplicado. A posição é
gravada cerca de uma vez por segundo, então o normal é que todas, ou quase todas, já estivessem aplicadas, inclusive as
que foram confirmadas a quem escreveu. As escritas novas são numeradas depois delas.

Duas espécies de operação ficam de fora do estado do nó que voltou:

- as que ele **não tinha aplicado**. Nunca foram confirmadas: quem escreveu recebeu erro, estouro de tempo ou nenhuma
  resposta, e deve tratar o resultado como desconhecido;
- as que ele **aplicou, mas o mapa ainda não tinha gravado em disco**. O mapa grava de forma assíncrona, então podem ser
  escritas **já confirmadas** a quem escreveu. Sob escrita intensa podem ser centenas. O mesmo vale para uma fila com
  estágio em memória.

O nó não as aplica de novo, porque não consegue separá-las das que já aplicou, e repetir duplicaria itens de fila. Mas
elas continuam no op-log dele, e **qualquer seguidor as recebe**: o que já as tinha buscado e também o que está atrasado
ou é novo e começa pelo op-log. Os seguidores ficam então com operações que o líder não tem, e isso não se corrige com
mais escritas, até que um dos nós instale um snapshot do outro.

- **Num mapa**, uma escrita nova na mesma chave também iguala os nós. **Numa fila**, a diferença pode ser permanente: nada
  a corrige sozinho, e nenhum detector a percebe, porque a numeração é igual nos dois.
- **Com `affinityHandbackMode` ligado**, a devolução da liderança pode levar a diferença ao nó preferencial: ele instala o
  snapshot do nó que voltou da queda e fica igual a ele, sem essas operações, mesmo que já as tivesse.

Se houver outro nó elegível no ar, nada disso se aplica: o nó que caiu instala o snapshot do líder antes de voltar a
participar.

O aviso `NGRID_SEQUENCE_SEEDED_FROM_OPLOG topic= savedFrontier= savedCounter= opLogNewest= inDoubt= uncleanRestart=`
(WARNING) informa o tópico, o intervalo e a quantidade em dúvida, uma vez por tópico em cada subida. Ele não quer dizer
que algo se perdeu. Se o nó voltou a liderar, compare o tópico nele e num seguidor. Se estiverem diferentes, só o
seguidor tem essas operações: guarde o que ele tem a mais antes de igualar os nós pelo snapshot do líder, como em "Nós
que já divergiram".

Até a 8.15.0, o contador podia voltar atrás do log de replicação nessa situação, e escritas novas recebiam números já
usados. Um seguidor em dia não as recebia, e nada avisava. `NGRID_OPLOG_SEQUENCE_REUSED topic= seq= file=` (SEVERE), uma
vez a cada abertura do log, indica que isso já aconteceu com o tópico: existem duas operações diferentes com o número
`seq`. A atualização não conserta o que já está assim. Trate os nós do tópico como descrito em "Nós que já divergiram".

A 8.16.0 não muda o que o próprio armazenamento perde numa queda: mapa com persistência desligada ou assíncrona e fila com
estágio em memória podem perder escritas confirmadas, como antes.

### Nós que já divergiram

Até a 8.15.0, o líder podia aplicar escritas próximas do mesmo tópico fora da ordem do op-log. O líder ficava com um valor
e os seguidores com outro, e nada no log ou nas métricas mostra a diferença: as sequências são iguais nos dois. A 8.16.0
evita novas divergências, mas não conserta as antigas. Uma chave só volta a ficar igual com uma escrita nova nela ou com a
instalação de um snapshot no nó.

1. Atualize todos os nós para a 8.16.0.
2. Trate como suspeito todo nó que liderou desde a última vez em que instalou um snapshot.
3. Com `affinityHandbackMode` ligado, reinicie o líder preferido por último. Ao voltar, ele instala o snapshot do líder
   interino e fica igual a ele.
4. Sem handback, com um líder saudável no ar e um nó por vez: pare o nó suspeito, guarde uma cópia do diretório de dados
   do NGrid dele, apague o diretório e suba o nó de novo. Espere ele alcançar o líder antes de passar ao próximo.

Os dois valores foram confirmados a quem escreveu. O procedimento deixa os nós iguais ao líder do momento; ele não diz qual
valor era o pretendido.

### Persistência (fila)

- Se você quer mais durabilidade, mantenha `NQueue.Options.withFsync(true)` (default).
- Para alta taxa de escrita em dev/benchmark, `withFsync(false)` pode ser aceitável (com risco de perda no crash).
