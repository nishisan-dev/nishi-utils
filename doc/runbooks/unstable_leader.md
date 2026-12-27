# Runbook: Líder Instável

## Visão Geral
Procedimento para diagnosticar e estabilizar situações onde o líder do cluster NGrid
está mudando com frequência anormal (flapping) ou apresenta lease expirada recorrente.

---

## Sintomas

| Indicador | Valor Esperado | Valor em Alerta |
|:---|:---|:---|
| Alerta `LEADER_LEASE_EXPIRED` | Ausente | Recorrente |
| `leaderEpoch` | Estável | Incrementando rapidamente |
| `hasValidLease` | `true` | Alternando `true/false` |
| Leader identity | Fixo | Mudando entre nós |
| `averageConvergenceTimeMs` | < 100ms | Elevado (> 1000ms) |

---

## Diagnóstico

### 1. Verificar padrão de eleições via dashboard

```bash
cat <data-dir>/dashboard.yaml
```

Observar se `leaderEpoch` está crescendo entre consultas consecutivas:
```yaml
cluster:
  leaderId: "node-2"
  leaderEpoch: 47    # ← muito alto para uptime curto
  hasValidLease: false
```

### 2. Analisar logs de eleição

```bash
grep -i "leader\|election\|epoch\|lease" ngrid.log | tail -50
```

Procurar padrões como:
- Eleições consecutivas em intervalos curtos
- Heartbeats não alcançando followers a tempo
- Epoch mismatch entre nós

### 3. Verificar carga no líder

```yaml
io:
  writesByNode:
    node-1: 50000    # ← alta carga pode impedir heartbeats
```

Se o throughput de writes for muito alto, o threadpool do líder pode estar saturado
e não consegue enviar heartbeats no prazo.

### 4. Verificar RTT entre nós

```yaml
io:
  rttMsByNode:
    node-2: 250.0    # ← RTT alto pode causar timeout de lease
```

Se RTT > `leaseTimeout / 3`, heartbeats podem chegar tarde demais.

---

## Ação

### Cenário A: Lease expirando por carga alta

1. **Reduzir carga de writes** temporariamente (se possível).
2. **Aumentar `leaseTimeout`**: ajustar para tolerância maior.
   - Valor padrão: 5 segundos
   - Recomendação sob carga: 10-15 segundos
3. **Verificar `heartbeatInterval`**: deve ser < `leaseTimeout / 3`.
4. Após estabilização, restaurar carga gradualmente.

### Cenário B: Leader reelection excessiva

O `LeaderReelectionService` pode estar sugerindo trocas de líder com base em write rates.

1. **Verificar `leaderReelectionCooldown`**: deve ser suficiente para evitar flapping.
2. **Desabilitar reelection temporariamente**: `leaderReelectionEnabled: false`.
3. Analisar se delta de write rate justifica reelection.

### Cenário C: RTT alto entre nós

1. Verificar latência de rede entre os nós.
2. Se possível, reduzir distância de rede (co-locate nós).
3. Se RTT é inerente (WAN), ajustar `leaseTimeout` proporcionalmente.

### Cenário D: Nó líder com problemas de hardware

1. Verificar CPU, memória e I/O do nó líder.
2. Se o nó está degradado, forçar failover matando o processo.
3. O cluster elegerá um novo líder automaticamente.

### Cenário E: Dual-leader (dois nós se afirmando líderes)

Assinatura nos logs: `Dual-leader detected with <node>` e/ou `Leader epoch converged to N (leader
re-stamp above observed N-1)` recorrente nos dois nós (issue tems#9, D10).

**A resolução é automática**: o heartbeat carrega a flag de líder e, após 3 heartbeats consecutivos
de observação mútua, o nó de **menor afinidade** cede de forma determinística (prioridade, depois
NodeId), ressinca do vencedor via snapshot e **descarta a cauda produzida na janela dual** (estado
não-confiável por definição). Logs esperados do desfecho: `Dual-leader resolved: yielding leadership
to higher-affinity <node>` no perdedor e `retaining (higher affinity)` no vencedor.

1. **Não intervir** durante a resolução (segundos); confirmar líder único na sequência.
2. Se o dual ocorreu durante um handoff por afinidade sob produção contínua, habilitar/ajustar o
   **quiesce-assisted reclaim** (`leaderPauseOnReclaim` + `reclaimQuiesceThreshold`) — ele elimina a
   causa-raiz (delta in-flight eterno) e evita o descarte da janela dual.
3. Verificar a saúde do **join-quiesce** no rejoin (`Join-quiesce released` deve acontecer por
   catch-up real ou timeout, nunca em ~1s sob lag grande).
4. A contenção manual antiga (SIGTERM no nó de menor afinidade + wipe + cold bootstrap) permanece
   válida apenas para versões sem o fix do D10.
5. **Conferir o que pode ter sido descartado** (8.16.0) pelas linhas descritas a seguir.

#### O que pode ter sido descartado

Quando um nó que liderou instala a cópia de outro líder, as escritas que só ele tinha somem. **Eram escritas já
confirmadas:** o nó respondeu sucesso a quem escreveu, e quem escreveu não recebe erro. Desde a 8.16.0, duas linhas
WARNING acusam isso.

**Os números são o máximo possível, não uma contagem. O descarte real pode ser menor, ou zero.** O nó só sabe o que o
outro lhe confirmou nos pedidos de stream que recebeu dele enquanto liderava, e o outro pode ter mais. Uma linha dessas
é motivo para conferir, não prova de perda.

**1. Ao ceder numa disputa de dois líderes: `NGRID_DUAL_LEADER_TAIL_DISCARDED`**, uma linha por cessão, no momento de
ceder:

```
NGRID_DUAL_LEADER_TAIL_DISCARDED node=node-b rival=node-a epoch=12 discarded<=8 topics=2 [queue:events<=5 seq=10001..10005, map:orders<=3 seq=10001..10003]: at most 8 locally confirmed writes MAY be discarded (upper bound, not a count; the actual number may be zero, since the rival may already hold them)
```

| Campo | Significado |
|:---|:---|
| `node` / `rival` | quem cedeu / quem venceu e cuja linhagem vale |
| `epoch` | época com que `node` foi eleito no mandato cedido (a mesma de `Leader epoch changed: N (elected)`) |
| `discarded<=N` | tudo o que `node` gravou no mandato cedido, somando os tópicos; inclui o que o rival já tinha replicado, por isso num mandato longo fica muito acima do real |
| `discarded=0` | cedeu sem ter produzido nada neste mandato |
| `topics` e a lista | máximo e faixa de sequência por tópico, dos maiores para os menores; até 10 na linha |

**2. Ao instalar a cópia: `NGRID_SNAPSHOT_MAY_DISCARD_LOCAL_WRITES`**, uma linha por tópico. É a estimativa mais justa,
e cobre os três caminhos: devolução por afinidade (`handback=true`), disputa de dois líderes e ressincronização:

```
NGRID_SNAPSHOT_MAY_DISCARD_LOCAL_WRITES node=node-a topic=map:orders source=node-b sourceEpoch=13 atMost=3 seq=[10006..10008] local=10015 installed=10020 sourceReportedUpTo=10005 handback=true: at most 3 locally confirmed writes MAY have been discarded (upper bound, not a count; the actual number may be zero, since the source may hold writes it never confirmed to this node)
```

| Campo | Significado |
|:---|:---|
| `source` / `sourceEpoch` | de quem veio a cópia / época do líder no momento da instalação |
| `atMost` / `seq` | máximo de escritas em risco / as sequências delas, **na numeração deste nó** |
| `local` / `installed` | posição do nó antes da cópia / posição da cópia. A cópia pode estar **à frente** e ainda assim apagar escritas: o outro líder numerou as dele nas mesmas sequências |
| `sourceReportedUpTo` | a maior sequência que a origem confirmou a este nó. Não é até onde ela tem: podem faltar outras abaixo dela, e pode haver mais acima. `unknown` se ela nunca confirmou nenhuma, e então conta tudo o que o nó produziu |

Os acumulados desde a subida do nó estão em `ReplicationManager`: `getDualLeaderYieldCount()` (cessões) e
`getLocalWritesDiscardedUpperBound()` (soma dos `atMost`, o máximo que as cópias instaladas podem ter apagado). A linha
da cessão não entra na soma: as escritas dela contam uma vez, quando a cópia é instalada.

**Réplicas iguais não provam que nada se perdeu.** Depois da cópia todos terminam com o mesmo conteúdo e atraso 0.
Nenhuma comparação entre réplicas nem contagem de lacunas acusa a perda; o indício são estas linhas, no log do nó que
**instalou** a cópia.

O que conferir depois:

1. Procurar as linhas nos logs de **todos** os nós no período do incidente:
   `grep -E 'NGRID_(DUAL_LEADER_TAIL_DISCARDED|SNAPSHOT_MAY_DISCARD_LOCAL_WRITES)' ngrid.log`.
2. Comparar com a fonte dos dados as escritas que os tópicos listados receberam no fim do mandato daquele nó, e refazer
   as que faltarem. A faixa de sequência não serve para buscar a operação no outro nó: ele numerou as próprias escritas
   na mesma faixa.
3. Se as linhas se repetem, há troca de líder ou dois líderes de forma recorrente: voltar ao diagnóstico deste runbook.

**Quando o aviso é falso.** O nó só conta como recebido o que a origem lhe confirmou, e o excesso **não tem limite
fixo**. Os casos conhecidos:

- **Troca limpa com escrita até o fim.** A resposta ao último lote não chega a ser confirmada ao antigo líder. Se ele
  depois instalar uma cópia, mesmo dias mais tarde, avisa por esse lote. Se a origem já estava em dia com ele na troca,
  o excesso fica em até `relayStreamFetchBatch` operações por tópico (512 por padrão); com reeleições sem cópia no meio,
  soma um lote por mandato.
- **`relayStreamFetchBatch=1`.** Um pedido de uma operação só nunca conta como entrega, porque é igual ao da conferência
  de divergência, que compara a resposta e não a grava. Se a origem da cópia busca com lote 1, o aviso conta tudo o que
  este nó produziu, mesmo que ela tenha recebido. O que pesa é o lote configurado em **quem busca**, não no líder.
- **Conexão com o seguidor caiu com um lote a caminho.** Esse lote deixa de contar como recebido, mesmo que tenha
  chegado: o seguidor pode ter seguido outro líder no intervalo, e o pedido dele não diz de quem veio o que ele tem.
- **Três nós ou mais.** A origem estava atrasada na troca e recebeu o resto de outro nó. O aviso conta tudo o que ela
  não confirmou **a este nó**, que pode ser milhares de operações.
- **`sourceReportedUpTo=unknown`.** A origem não seguia o nó enquanto ele liderava, e o aviso conta tudo o que ele
  produziu.
- **Devolução para um nó anterior à 8.8.** Ele não manda as posições por tópico, e o antigo líder não fica sabendo que a
  cópia entregue contém as escritas dele: a cópia seguinte avisa por elas.

Sem escrita no fim do mandato o seguidor em dia confirma em um ciclo de busca (50 ms por padrão) e não há aviso. A
devolução por afinidade limpa, entre nós a partir da 8.8, também não deixa resto.

O que as linhas **não** cobrem:

- **O líder que reiniciou ou caiu, mesmo numa parada limpa.** A replicação é assíncrona: o que só ele tinha pode ser
  apagado pela cópia que ele instala na volta, e o registro do que ele produziu ficou na memória do processo anterior.
  Não há aviso.
- **A cauda que se perde sem cópia nenhuma:** o líder que não volta, ou o antigo líder que segue outro pelo stream e
  fica divergente.
- **A cópia interrompida no meio.** A fila já foi esvaziada (o mapa volta ao que era), e o aviso só sai quando uma cópia
  termina. Se o nó reiniciar antes disso, não sai.
- **O que a origem confirmou e perdeu depois.** Ela confirma ao gravar no relay, antes de aplicar e, por padrão, sem
  sincronizar com o disco. O fim pode sumir numa queda da máquina, ou por validade, com `relayExpireAfterWrite` ligado
  (desligado por padrão). Também some quando a origem instala, no intervalo, a cópia de um terceiro.
- **A origem que seguiu outro líder pelo stream, ou liderou sozinha, e voltou a pedir uma sequência de dentro do lote a
  caminho, ou a seguinte à última dele.** O pedido não traz linhagem, e o que o lote tem antes da sequência pedida conta
  como recebido. O nó recusa quando percebe a desconexão, a reconexão ou que ela se afirmou líder; se nada disso chegou
  a ele, não tem como saber.
- **A escrita que já tinha passado pela checagem de liderança e só foi gravada depois da troca de líder:** janela curta,
  fora da linha da cessão.

Nos casos da origem, o máximo pode ficar **abaixo** do real.

A linha da cessão sai antes de a cópia ser instalada. Se o vencedor cair nesse intervalo e o nó voltar a liderar com o
que tinha, aquele descarte não acontece, e as escritas continuam contando para a próxima cópia até um seguidor
buscá-las.

#### Seguidor diferente do líder: `NGRID_LEADER_DIVERGENCE`

Desde a 8.16.0. Em vez de instalar uma cópia, o antigo líder, ou um seguidor que recebeu dele mais do que o novo líder
tinha, passa a seguir o novo pelo stream. As sequências continuam, o atraso fica em 0, e o conteúdo dos dois é
diferente. Ao voltar e a cada troca de líder, o seguidor compara a **última** operação que tinha com a do líder na mesma
sequência, uma vez por tópico:

```
NGRID_LEADER_DIVERGENCE node=node-b leader=node-a topic=map:orders seq=10003 localEpoch=12 leaderEpoch=13 localOperationId=<uuid> leaderOperationId=<uuid> (the last operation this node held is not the one the leader holds at that sequence, so their contents differ. This check only warns: it changes nothing here)
```

- **É só aviso.** A conferência não pede cópia nem muda a elegibilidade: o nó **continua diferente** até alguém agir, a
  menos que já houvesse uma cópia do tópico pedida por outro motivo. O acumulado é
  `ReplicationManager.getLeaderDivergenceCount()`: qualquer valor acima de zero merece alarme.
- **O que fazer:** o conteúdo que vale é o do líder atual. Antes de descartar o do seguidor, conferir se há nele escrita
  confirmada que o líder não tem. Depois, refazer o seguidor a partir de uma cópia completa do líder, **um nó por vez**,
  esperando cada um ficar em dia, e nunca no líder.
- `NGRID_LEADER_DIVERGENCE_UNVERIFIED ... reason=<motivo>` (INFO, uma vez por tópico e mandato) diz que **não deu para
  comparar**. Não quer dizer que são iguais. Dois casos são esperados:
  - **Depois de uma devolução**, no antigo líder, com `leaderPruned`: o novo líder instalou a cópia, e o log dele começa
    depois da última sequência deste nó.
  - **Em troca rápida de líder**, com `noAnswer` ou `notAsked`: a pergunta vale por um mandato. Se a resposta só chega
    quando o mesmo líder já foi adotado de novo, e o nó avançou, ela não é aproveitada; o novo mandato faz a sua.

| `reason` | Por quê |
|:---|:---|
| `leaderPruned` | o log do líder já não tem a sequência, ou começou depois dela (acabou de instalar uma cópia, como numa devolução) |
| `leaderHasNoRecord` | o líder respondeu sem a operação |
| `noLocalRecord` | este nó não tem o registro no próprio log (acabou de instalar uma cópia, por exemplo) |
| `leaderBehind` / `leaderDraining` | o líder ainda não chegou à sequência; a comparação continua pendente e pode avisar depois |
| `localRewound` | este nó voltou atrás na sequência antes de comparar |
| `noAnswer` | o líder não respondeu, ou o mandato acabou antes da resposta |
| `notAsked` | o mandato acabou antes de o líder mandar o primeiro lote, que é quando a pergunta sai |

Zero avisos **não prova** que as réplicas são iguais. A comparação não vê divergência antiga seguida de operações comuns
(o que já divergiu antes da 8.16.0, por exemplo), nem a escrita que só o líder aplicou e não está no log dele.

### Cenário F: Volta do líder por afinidade com `affinityHandbackMode` (D11)

Com o handback orquestrado ligado (default no Cardinal), a volta do líder preferido NÃO usa os gates
de watermark — segue um handover stop-the-world. Assinatura saudável nos logs:
`Affinity handback: requesting orchestrated handover` (candidato) → `PREP for candidate` /
`granting handover to ... at W=` (incumbente) → `GRANT received ... installing full snapshot` →
`cutover complete ... asserting leadership` → `completed cutover ... demoting` (incumbente). O offset
de linhagem (`counter-scale desync symptom`) **desaparece** após o handback (cutover `SET` zera).

1. **Não intervir** durante o handover (segundos a poucos minutos para snapshot multi-GB; bounded por
   `handoverMaxDuration`). O consumo do Kafka pausa no incumbente e retoma no novo líder após o
   drain-gate; o backlog drena depois (lag, não perda — o Kafka bufferiza).
2. Se aparecer `handover ... aborted`/`exceeded max duration`: o incumbente **retém** a liderança e
   retoma o consumo (seguro). Investigar por que o candidato não completou (transfer travado, snapshot
   muito grande vs `handoverMaxDuration`, candidato instável). O backstop de dual-leader (D10c)
   continua valendo para qualquer aborto sujo.
3. Para desligar o handback e voltar ao caminho legado (D10b): `affinityHandbackMode=false` (a config
   reativa `leaderPauseOnReclaim`).

---

## Validação Pós-Estabilização

- [ ] `leaderEpoch` estável por pelo menos 5 minutos
- [ ] `hasValidLease == true` consistentemente
- [ ] `averageConvergenceTimeMs < 100ms`
- [ ] Alerta `LEADER_LEASE_EXPIRED` não dispara
- [ ] Writes completam normalmente sem timeout
- [ ] `leaderId` não mudou entre observações

---

## Métricas Relacionadas

| Métrica | Localização |
|:---|:---|
| `leaderEpoch` | `NGridOperationalSnapshot.leaderEpoch()` |
| `hasValidLease` | `NGridOperationalSnapshot.hasValidLease()` |
| `leaderId` | `NGridOperationalSnapshot.leaderId()` |
| `averageConvergenceTimeMs` | `NGridOperationalSnapshot.averageConvergenceTimeMs()` |
| RTT per-node | `NGridStatsSnapshot.rttMsByNode()` |
| Cessões por dois líderes | `ReplicationManager.getDualLeaderYieldCount()` |
| Divergências com o líder detectadas (alarme se > 0) | `ReplicationManager.getLeaderDivergenceCount()` |
| Máximo de escritas confirmadas que cópias instaladas podem ter apagado (não é contagem; pode ser zero) | `ReplicationManager.getLocalWritesDiscardedUpperBound()` |

---

## Parâmetros de Configuração

| Parâmetro | Descrição | Default |
|:---|:---|:---|
| `heartbeatInterval` | Intervalo entre heartbeats | 1s |
| `leaseTimeout` | Tempo até lease expirar | 5s |
| `leaderReelectionEnabled` | Habilitar reelection por write rate | true |
| `leaderReelectionCooldown` | Cooldown entre sugestões | config dependent |
