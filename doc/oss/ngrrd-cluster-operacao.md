# ngrrd cluster: exemplos e situações de operação

O cluster redistribui séries com os processos em funcionamento. A entrada de um storage
habilita novos placements e pode iniciar migrações de séries existentes, conforme os limites
de rebalanceamento. Durante a transferência, a série fica temporariamente em `MIGRATING` e
o cliente retenta suas operações: operação online não significa latência constante.

Este guia complementa o [quickstart](ngrrd-cluster-quickstart.md) e a
[referência técnica](ngrrd-cluster.md). Os exemplos de terminal usam Bash, a raiz do
repositório e os três processos locais do quickstart. Eles não geram séries automaticamente;
para observar distribuição, é necessário tráfego de uma aplicação usando `NgrrdClusterClient`.

## 1. Preparar os comandos de administração

Depois de compilar e copiar as dependências conforme o quickstart, defina no terminal de
administração:

```bash
NGRRD_CP='nishi-utils-ngrrd-cluster/target/nishi-utils-ngrrd-cluster-8.7.0.jar:nishi-utils-ngrrd-cluster/target/lib/*'
NGRRD_SEED='127.0.0.1:7101'

ngrrd_admin() {
  java -cp "$NGRRD_CP" \
    dev.nishisan.utils.oss.cluster.admin.NgrrdClusterAdminCli \
    --seed "$NGRRD_SEED" "$@"
}

ngrrd_admin status
ngrrd_admin metrics storage-1
```

Ajuste a versão do JAR ao build instalado. O seed precisa estar acessível, mas não precisa
ser o líder. Cada chamada da CLI abre uma conexão como cliente e a encerra ao terminar.
Use estas consultas pontualmente; para monitoramento contínuo, prefira um cliente persistente
com `clusterStatus()`, `nodeMetrics(nodeId)` e `metrics()`.

A partir da 8.7.0, a CLI envia `LEAVE` ao sair (NGrid): ela não fica mais aparecendo como membro
do cluster nos ciclos e status seguintes depois que o comando termina. Contra storages anteriores
a esta versão (que não conhecem `LEAVE`), o comportamento é o mesmo de antes.

Os comandos acima são para o laboratório local. A CLI atual anuncia o endereço padrão
`127.0.0.1` e não possui `--host`. Para administração entre máquinas, use a API
`NgrrdClusterClient` com `NgrrdClusterConfig.host` e uma porta acessíveis aos demais membros,
conforme a topologia; trocar apenas o seed da CLI não configura esse endereço.

## 2. Acrescentar um storage com tráfego em andamento

**Situação:** `storage-1`, `storage-2` e `storage-3` estão ativos; queremos acrescentar
`storage-4`, na porta local 7104, sem parar os produtores.

1. Consulte `status`: confirme líder, nós alcançáveis e a distribuição atual.
2. Prepare um ID, porta e diretórios exclusivos para o novo nó. Mantenha o mesmo
   `seriesObjectPrefix` usado pelos outros storages e pelas definições das séries.
3. Inicie o novo processo usando um membro disponível como seed.
4. Aguarde o nó aparecer como `ACTIVE` e `REACHABLE=true` no status do líder.
5. Acompanhe `SERIES`, `MIGRACOES EM CURSO` e as métricas da aplicação.

Crie o YAML do quarto nó:

```bash
mkdir -p target/ngrrd-demo

cat > target/ngrrd-demo/storage-4.yaml <<'YAML'
node:
  id: storage-4
  host: 127.0.0.1
  port: 7104
  dataDir: target/ngrrd-demo/storage-4/ngrid
  seed: 127.0.0.1:7101

ngrrd:
  volume:
    dir: target/ngrrd-demo/storage-4/volumes
    name: ifaceStats
    shardCount: 2
    segmentBytes: 16777216
    initialShardCapacityBytes: 16777216
  seriesObjectPrefix: series
  defaultDurability: FSYNC
  rebalance:
    enabled: true
    interval: 60s
    minDelta: 50
    tolerance: 0.10
    maxConcurrentMigrations: 2
    maxMovesPerCycle: 50
YAML
```

Em um terminal separado, mantenha o novo processo em primeiro plano:

```bash
java -cp 'nishi-utils-ngrrd-cluster/target/nishi-utils-ngrrd-cluster-8.7.0.jar:nishi-utils-ngrrd-cluster/target/lib/*' \
  dev.nishisan.utils.oss.cluster.node.NgrrdStorageNodeMain \
  --config target/ngrrd-demo/storage-4.yaml
```

No terminal de administração:

```bash
ngrrd_admin status
ngrrd_admin metrics storage-4
```

Os caminhos em `target` são apenas para demonstração e são apagados por `mvn clean`.
Em produção, use caminhos absolutos persistentes e endereços acessíveis entre as máquinas.
Não abra o mesmo volume em dois processos. Para reabrir um volume existente, preserve sua
configuração original, incluindo `shardCount`.

### Quando o novo nó começa a receber séries?

- **Séries novas:** assim que estiver elegível no catálogo, o nó participa do placement.
  A política prioriza a menor carga efetiva (`seriesCount` mais placements pendentes) dividida
  pelo peso resolvido, com desempate por ocupação e ID. Em `COUNT`, os pesos são iguais.
  Nós fora de `ACTIVE`, inalcançáveis, em 95% da capacidade conhecida ou sem orçamento para
  a próxima série não recebem novos placements.
- **Séries existentes:** o líder agenda um ciclo após mudanças de membership, esperando
  5 segundos sem novo evento para agrupar mudanças. Há também um ciclo periódico, com
  intervalo padrão de 60 segundos após o término do ciclo anterior.

Esses tempos são gatilhos, não um prazo de conclusão. O catálogo precisa conhecer o novo nó;
um ciclo que ocorrer antes do seu relatório pode não incluí-lo. O relatório de status tem
intervalo padrão de 10 segundos. Eleições, ciclos já em execução, rede e disco também
influenciam o progresso. O seed não fixa a liderança, que pode mudar durante a expansão.

## 3. Entender por que o rebalanceamento move ou não move séries

No modo padrão `COUNT`, o planejador equilibra a **quantidade de séries ACTIVE no catálogo** entre storages
`ACTIVE` e alcançáveis. Não equilibra diretamente bytes, IOPS ou taxa de escrita.
Enquanto houver séries elegíveis e orçamento no ciclo, move uma série inteira do nó mais
carregado para o menos carregado quando:

```text
maior quantidade - menor quantidade > max(minDelta, tolerance × média)
```

Uma série tem um único dono; a migração não a divide nem cria uma réplica permanente.
O objetivo é entrar na tolerância configurada, não necessariamente deixar todos os nós iguais.
Em `CAPACITY` ou `WEIGHT`, as metas são proporcionais aos pesos; veja
[capacidade e distribuição ponderada](#capacidade-e-distribuição-ponderada-issue-167-itens-1-e-2).

Exemplos numéricos, sem novas séries nem migrações anteriores em andamento:

| Séries por nó antes do ciclo | Configuração | Resultado esperado do planejamento |
|---|---|---|
| `20 / 20 / 0` | Padrão: `minDelta=50`, `tolerance=0.10` | Nenhum movimento: diferença 20, limite 50. O nó vazio continua elegível para séries novas. |
| `50 / 50 / 0` | Padrão | Nenhum movimento: diferença igual ao limite também não dispara migração. |
| `1000 / 1000 / 0` | Padrão, até 50 movimentos | Primeiro ciclo planeja 50 movimentos. Se todos concluírem, fica `975 / 975 / 50`; outros ciclos ainda serão necessários. |
| `20 / 20 / 0` | `minDelta=1`, `tolerance=0.0` | Pode chegar a `14 / 13 / 13`, conforme o desempate por ID, se todas as migrações concluírem. |

### Valores padrão

As opções ficam em `ngrrd.rebalance` no YAML de **cada storage node**:

| Opção | Padrão | Efeito operacional |
|---|---|---|
| `enabled` | `true` | Habilita ciclos periódicos e por membership. |
| `interval` | `60s` | Espera entre ciclos periódicos. |
| `minDelta` | `50` | Componente absoluto do limite, em séries. |
| `tolerance` | `0.10` | Componente relativo do limite, como fração da média. |
| `maxConcurrentMigrations` | `2` | Limita migrações simultâneas conduzidas pelo coordenador. |
| `maxMovesPerCycle` | `50` | Limita movimentos planejados por ciclo. |
| `migrationTimeout` | `10m` | Prazo usado pelo coordenador para aguardar a migração. |
| `chunkBytes` | `262144` | Tamanho dos chunks de transferência: 256 KiB. |
| `maxBytesPerSecond` | `16777216` | Orçamento agregado de payload de migração por nó de origem: 16 MiB/s, compartilhado entre todas as transferências. Deve ser positivo. |
| `maxSeriesBytes` | `67108864` | Tamanho máximo aceito para uma imagem de série em migração: 64 MiB. |
| `maxDestinationCatalogLag` | `1000` | Lag máximo (em sequências do tópico `map:ngrrd.catalog`) aceito num destino de migração; acima disso, lag desconhecido, sincronizando ou com bootstrap pendente, o nó é excluído como destino neste ciclo (issue #177, seção 8 da referência técnica). `-1` desliga a porta; `0` exige a réplica em dia. |

O líder usa sua própria configuração para planejar. Mantenha os parâmetros alinhados entre
os storages, pois qualquer um pode assumir a liderança. Os executores também usam seus
limites locais de transferência. Editar o YAML não muda um processo em execução: a configuração
é carregada no startup. Aplique mudanças com reinícios planejados, um nó por vez, mantendo
a maioria de coordenação; durante o reinício, as séries daquele nó ficam indisponíveis.

Para um laboratório com poucas séries, **substitua** o bloco `rebalance` dentro de `ngrrd`
por este fragmento, preservando `node`, `volume` e as demais opções do arquivo:

```yaml
ngrrd:
  rebalance:
    enabled: true
    interval: 10s
    minDelta: 1
    tolerance: 0.0
    maxConcurrentMigrations: 1
    maxMovesPerCycle: 10
```

Esse ajuste torna movimentações pequenas observáveis; não é uma configuração universal de
produção. Para reduzir o impacto de transferências, limite concorrência e movimentos por
ciclo e acompanhe latência e backlog. Placement, rebalance e drenagem aplicam a guarda de
95%, incluindo tamanhos confirmados e entradas pendentes. O destino revalida a admissão e
reserva espaço antes de receber a imagem. Contagens parecidas não garantem ocupação de disco parecida.

## 4. O que a aplicação percebe durante uma migração

O fluxo de uma série é:

1. O catálogo marca `MIGRATING`, com origem e destino.
2. A origem faz checkpoint e captura uma imagem consistente sob o lock da série. O handle
   permanece aberto: escritas, leituras e checkpoints continuam durante a transferência.
   Um `OPEN` explícito aguarda a migração, impedindo mudanças de geometria durante a cópia.
3. O destino confirma suporte à cópia online e reserva o tamanho real antes do primeiro chunk.
4. A origem envia a imagem inicial e depois os blocos alterados enquanto copiava. Cada captura
   bloqueia apenas essa série durante o checkpoint e a leitura local da imagem.
5. Na troca final, a origem faz checkpoint e fecha o handle. Envia os últimos blocos alterados,
   limitados a 256 KiB por tentativa, e o destino valida tamanho e SHA-256 antes do commit.
   Se o último delta exceder o limite, a tentativa falha e é revertida, preservando a origem;
   o diagnóstico `series changed too fast for a bounded cutover` identifica essa condição.
6. O catálogo passa a `ACTIVE` no destino e a origem recebe a ordem de apagar sua cópia.
   As escritas acumuladas durante essa troca seguem para o novo dono, na ordem original.

O cliente trata `MIGRATING` com espera e retentativa; ao receber `WRONG_OWNER`, atualiza
o roteamento. As escritas pendentes são reenfileiradas. Não é necessário reabrir manualmente
todos os handles a cada mudança de dono.

**Correção na 8.4.1 (issue #169):** checkpoint, flush e leituras recuperam a sequência
`WRONG_OWNER` → `NOT_OPEN` → `OPEN` e novas mudanças de dono durante a reabertura.
As tentativas compartilham o prazo original de `retryTimeout`; erros reais do storage
continuam sendo propagados. Para diagnosticar as tentativas, habilite `FINE` (JUL) ou
`DEBUG` no logger `dev.nishisan.utils.oss.cluster.client.RemoteSeriesHandle`, conforme
a ponte de logging da aplicação. Cada registro informa série, comando, destino, status,
dono indicado, tentativa e tempo restante.

Para quem já usa a **8.4.0**, a correção é no cliente Java: atualizar a dependência e
recompilar/reiniciar a aplicação consumidora. Os storages 8.4.0 são compatíveis com esse
cliente; a 8.4.1 não altera o protocolo nem o catálogo. Atualizações vindas de versões
anteriores à 8.4.0 continuam exigindo a janela coordenada descrita neste guia.
A 8.4.1 não corrigia o bloqueio da fila de ingestão nem as esperas de transporte sob carga,
também reproduzidos com oito migrações simultâneas na issue #169.

**Ingestão contínua durante rebalance (8.5.0):** o dispatcher mantém FIFO por série e intercala as
séries prontas. `MIGRATING` e reabertura pendente suspendem somente a série afetada; novas
amostras dela permanecem ordenadas no buffer. Uma reabertura lenta ou outro nó indisponível
não ocupa os executores que drenam as séries saudáveis. As barreiras continuam exigindo
confirmação de todas as amostras anteriores da série, inclusive após redirecionamento.

Os handlers e a escrita TCP evitam monitores durante esperas de rede, para liberar as
threads de suporte do Java 21. O handshake também preserva o socket ao substituir o
endereço provisório do seed pelo ID real do nó, evitando desconexões nessa descoberta.
Ao encerrar um nó, o transporte fecha inclusive sockets ainda sem identidade e impede
que conexões em abertura reapareçam depois do fechamento.
O coordenador consulta também a origem: se ela já falhou,
resolve a migração preservando a cópia original, sem esperar desnecessariamente o prazo
completo. Um `COMMITTED` confirmado no destino tem precedência sobre a falha da origem —
inclusive quando o próprio poll ao destino falha por transporte (o destino segura o lock
da série durante o commit/fsync, e o mesmo lock atende à consulta de status, então esse
timeout é comum, não raro): a correção da 8.5.1 só aborta por falha da origem quando o
destino respondeu e não confirmou `COMMITTED` na mesma rodada. Se o poll do destino falhar
com a origem já em erro, o coordenador dá uma carência limitada de 10 s (contada da primeira
falha da origem observada, sem renovar a cada rodada) antes de reconsultar o destino uma
última vez e decidir — **trade-off aceito**: até 10 s de congelamento extra da série (clientes
recebendo `MIGRATING`) nesse cenário específico, em troca de não esperar o `migrationTimeout`
inteiro (10 min por padrão) sempre que o destino realmente cair durante o cutover. Se a origem
nunca reportar erro (ou o poll do destino nunca falhar), o comportamento anterior se mantém: o
coordenador tenta de novo até o `migrationTimeout`, reconsultando o destino uma última vez
antes de desistir.

O limite `ngrrd.rebalance.maxBytesPerSecond` reduz a competição com a ingestão. O orçamento
é por **origem**, agregado entre seus destinos e transferências, com rajada de até um chunk
normal em trânsito mais os deltas finais (≤ 256 KiB cada) de cutovers simultâneos, que furam
a fila de banda (ver abaixo).
Conta bytes da imagem e dos blocos incrementais; framing, JSON/base64 e compressão mudam
os bytes efetivos na rede. O padrão é 16 MiB/s por origem.
Por exemplo, oito migrações em uma origem com `maxBytesPerSecond: 8388608` compartilham
8 MiB/s. Duas origens podem enviar, juntas, 16 MiB/s ao mesmo destino. Em Java, configure
`StorageNodeConfig.Builder.migrationBytesPerSecond(...)`.
Os patches finais do cutover (enviados depois que a série já está congelada, com os
clientes recebendo `MIGRATING`) têm prioridade nessa fila desde a 8.5.1: não esperam atrás
dos chunks de 256 KiB de outras cópias — os chunks concorrentes absorvem o atraso — mas
continuam contando no mesmo orçamento, então a média de bytes/s por origem não muda. Só o
delta final é prioritário; os patches de catch-up, enviados enquanto a série ainda recebe
escrita, continuam disputando a banda em pé de igualdade com os chunks.

Dimensione esse valor pela folga de rede, CPU e disco do destino, considerando todas as
origens. Um limite menor alonga a cópia e a espera pelos últimos blocos; confira
`migrationTimeout`, a capacidade do buffer e a latência das barreiras. A pausa final também
depende do commit e da confirmação do catálogo: o limite de 256 KiB não é um prazo em tempo.
A cópia usa recursos compartilhados: o orçamento não reserva CPU/disco nem garante impacto
zero em qualquer carga. Na origem, reserve memória para até duas imagens por migração em
curso, além dos chunks e estruturas de protocolo; o destino mantém a imagem em staging.
O limite padrão de imagem continua sendo 64 MiB. Não é necessário parar a ingestão para
rebalancear dentro da capacidade dimensionada.

Atualize storages e clientes para receber os dois lados da correção. A cópia online adiciona
negociação `liveCopy`/`COPY_READY` e o comando `ngrrd.migrate.patch`, sem alterar mapas ou o
formato persistido das séries. Uma origem nova recusa migrar para um destino antigo antes
do primeiro chunk, preservando sua cópia. Um destino novo ainda recebe o fluxo legado de
uma origem antiga, que bloqueia a série durante a cópia. Mantenha o rebalance automático
desabilitado durante a atualização, aguarde as migrações existentes e só o reative quando
todos os storages estiverem atualizados. Atualizações anteriores à 8.4.0 ainda exigem a
janela coordenada de catálogo descrita no final deste guia.

Durante essa janela:

- `write()` aceita a amostra no buffer do cliente; seu retorno não confirma persistência
  no storage. Use as barreiras `flush()`/`checkpoint()` conforme a necessidade da aplicação.
- Leituras e barreiras podem esperar e falhar se o orçamento de retentativa se esgotar.
  O padrão de `retryTimeout` do cliente é 5 minutos; ele é independente do
  `migrationTimeout` de 10 minutos do storage. O `retryTimeout` limita as barreiras e as
  operações síncronas, não as escritas já admitidas no buffer: essas retentam até a resposta
  final do storage ou o `close()` do cliente.
- O buffer padrão comporta 100.000 amostras **por nó de destino**. Quando enche, a política
  `BLOCK` bloqueia o produtor; `FAIL` lança `BUFFER_FULL`. O buffer é em memória.
- O limite de memória permanece por destino e inclui as séries em espera. Se esse limite
  encher, a política de backpressure ainda se aplica. Falhas de transporte suspendem o
  destino; `MIGRATING` e reabertura suspendem apenas a série afetada. Acompanhe amostras
  confirmadas, tamanho dos buffers e latência das barreiras, além da taxa de entrada.

Uma queda do cliente perde o buffer ainda não enviado. Antes de encerrar produtores em uma
manutenção, pare a entrada de novas amostras e conclua as barreiras necessárias. O `close()`
tem orçamento total limitado (30 segundos por padrão), não uma espera ilimitada por todos
os storages. Para recuperação após falhas, preserve a capacidade de reprocessar a origem
dos dados conforme a estratégia da aplicação.

## 5. Disparar um ciclo manual ou operar em janelas

Para antecipar a próxima avaliação:

```bash
ngrrd_admin rebalance
ngrrd_admin status
```

A mensagem `rebalanceamento disparado` confirma a chamada, **não a conclusão das migrações**.
O comando respeita `minDelta`, `tolerance` e `maxMovesPerCycle`; não força equilíbrio exato
e não escolhe uma série ou destino específicos. Se um ciclo já estiver em execução, não
inicia outro. Observe o progresso antes de repetir.

Desde a 8.7.0, com o líder e a CLI nesta versão, a saída inclui as contagens do ciclo e, se algum
nó ficou de fora como destino pela réplica do catálogo atrasada (`maxDestinationCatalogLag`,
issue #177), uma linha por nó excluído:

```text
rebalanceamento disparado: planejados=12 iniciados=12
destino excluído: storage-3 (lag=4200>1000)
```

Contra um líder 8.6.0 (que já devolve as contagens, mas não as exclusões) a CLI 8.7.0 imprime
`planejados=N iniciados=M` sem linhas de exclusão. Só uma implementação de cliente de terceiros sem
acesso às contagens (`RebalanceTrigger.unknown()`) produz apenas `rebalanceamento disparado`. O motivo de cada exclusão é
`lag desconhecido`, `sincronizando`, `bootstrap pendente` ou `lag=<N>><limite>`; o nó excluído
continua elegível como origem e entra normalmente no cálculo da distribuição alvo — só não recebe
séries neste ciclo.

Para depender de acionamento administrativo, substitua o bloco correspondente em todos os
storages e aplique-o no startup:

```yaml
ngrrd:
  rebalance:
    enabled: false
    minDelta: 50
    tolerance: 0.10
    maxConcurrentMigrations: 1
    maxMovesPerCycle: 10
```

O fragmento não é um arquivo completo. `enabled: false` desliga somente os gatilhos
automáticos: `rebalance`, `drain` e `activate` ainda podem disparar ciclos. Séries novas
continuam sendo distribuídas. Não há comando administrativo de pausa que cancele migrações
em curso; essa configuração não oferece cancelamento imediato.

Com o automático desligado, um conjunto maior que `maxMovesPerCycle` exige novos acionamentos
após cada ciclo, inclusive durante uma drenagem. Uma troca de líder também pode exigir
redisparo para planejar movimentos restantes; a recuperação de migrações já registradas no
catálogo é um mecanismo separado.

## 6. Retirar um storage para manutenção

**Situação:** remover o `storage-4` acrescentado ao laboratório, deixando os demais ativos.

1. Confirme destinos `ACTIVE`, alcançáveis e com espaço para os dados que sairão do nó.
   Planeje a manutenção preservando a maioria dos membros elegíveis à liderança do NGrid.
2. Mantenha o storage de origem em execução e solicite a drenagem:

   ```bash
   ngrrd_admin drain storage-4
   ngrrd_admin status
   ```

3. O nó passa a `DRAINING`, deixa de receber novos placements e suas séries entram na fila
   de saída. A drenagem tem prioridade no planejamento e não depende de superar `minDelta`
   ou `tolerance`; os limites de concorrência e movimentos por ciclo continuam valendo.
4. Repita a consulta conforme o progresso. Aguarde `DRAINED`, confirme `SERIES=0` após os
   relatórios convergirem e verifique as migrações. Para uma janela sem outras movimentações,
   espere também `MIGRACOES EM CURSO: 0`. O log `NGRRD_NODE_DRAINED nodeId=storage-4` marca
   a promoção feita pelo líder. `drain OK` sozinho não autoriza concluir que o nó está vazio.
5. Só então pare o processo (`Ctrl+C` no laboratório ou parada do serviço no deploy).

Se o automático estiver desligado e o nó continuar `DRAINING` após terminar um ciclo,
dispare `ngrrd_admin rebalance` novamente para avançar. Se não houver destino ou a origem
estiver inacessível, a drenagem não consegue transferir os dados; resolva a condição antes
de parar ou apagar o volume.

`DRAINED` é um estado do serviço ngrrd. Não desliga o processo nem remove por si só o membro
da coordenação do NGrid. Drenar dados e manter a maioria de coordenação são verificações
separadas. Clientes não contam como substitutos de storage nodes no quórum de liderança.

### Substituir ou desativar um storage de vez (`forget-node`)

Um storage que **não volta** (hardware trocado, nó recriado com outro id) continua contando na
maioria de votantes da eleição do NGrid: com 3 storages e um substituído sob novo id o cluster passa
a exigir 3 de 4 votos, e uma segunda queda qualquer o deixa sem líder. Desde a 8.8.0:

```bash
ngrrd_admin drain storage-4        # esvazia (aguarde DRAINED, SERIES=0)
# pare o processo de storage-4
ngrrd_admin forget-node storage-4  # esquece em todos os storages e remove do catálogo
ngrrd_admin status                 # storage-4 não aparece mais
```

O líder recusa o comando enquanto `storage-4` ainda estiver alcançável ou tiver séries (ou
migrações de entrada) no catálogo — drene e pare antes. Se algum storage estiver caído na hora, a
CLI devolve `1` com `NAO confirmado em: <nó>`: repita o comando quando ele voltar, senão ele
continua a contar `storage-4` na sua maioria. O id fica em tombstone por 24 h contra o gossip; subir
de novo um nó com o **mesmo** id o readmite pelo handshake direto (o status volta a ser publicado).

**Desde a 8.16.0** o `forget-node` também passa pelo registrador de época do escritor. Num cluster que nunca rodou
`writer-epoch-init` (todo cluster vindo da 8.15, até alguém rodá-lo), o comando acima é recusado e a recusa ensina
`forget-node storage-4 --assume-uninitialized`; com o registrador formado, o nó só sai da configuração de votantes
com a maioria dela. Ver [Registrador de época do escritor](#registrador-de-época-do-escritor).

Para uma parada curta (restart ou upgrade), sem tirar as séries do nó, use `maintenance <nó>` em vez de `drain`
(8.16.0, [Manutenção de nó](#manutenção-de-nó)).

### Reativar um nó drenado

Reinicie com o mesmo ID e diretórios, aguarde conectividade e execute:

```bash
ngrrd_admin activate storage-4
ngrrd_admin status
```

O estado `DRAINING`/`DRAINED` é preservado no catálogo; reiniciar não deve ser usado como
substituto de `activate`. A ativação volta a permitir placements e dispara uma avaliação de
rebalanceamento. As séries não necessariamente voltam aos donos anteriores. Se a ativação
for feita durante uma drenagem, ela também não desfaz transferências já concluídas nem
funciona como cancelamento imediato das migrações em curso.

## 7. Reinício, queda inesperada e mudança de máquina

| Situação | Procedimento e resultado esperado |
|---|---|
| Reinício curto, mantendo dados no nó | Pare e reinicie com o mesmo `node.id`, `node.dataDir` e volume/configuração. As séries desse dono ficam indisponíveis no intervalo. Aguarde o retorno e a redução do backlog antes de reiniciar outro nó. |
| Queda sem drenagem | Restaure o processo, conectividade e volume originais. O cluster não transfere automaticamente séries de um nó caído para um nó vazio: elas não têm réplica. |
| Disco/volume perdido | A recuperação depende de backup ou reprocessamento da fonte. Subir um nó vazio com o mesmo ID não recupera o histórico. |
| Mudar host ou porta mantendo o storage | Pare a instância antiga, preserve os diretórios e a identidade, ajuste endereço e seed/peers e inicie a nova instância. O catálogo referencia o ID; o NGrid divulga o novo endereço. Não execute simultaneamente duas instâncias com o mesmo ID/volume. Atualize seeds de clientes que apontavam ao endereço antigo. |
| Reinício de uma origem logo após concluir migrações | Sem procedimento especial. Enquanto a réplica local do catálogo do nó reiniciado ainda aponta para ele, um `open` com criação de uma série que já saiu dali é confirmado no líder e redirecionado ao novo dono — nada é recriado no nó reiniciado ([issue #174](#confirmação-do-dono-antes-de-criar-issue-174)). |
| Líder cai durante migração | Restaure maioria e aguarde a nova eleição. Desde a 8.8.0 (issue #178) a eleição compara a fronteira do catálogo por tópico — o sobrevivente que tem o último flip do catálogo lidera — e o novo líder só retoma migrações depois do **fence do catálogo** (réplica local de `ngrrd.catalog` drenada e na fronteira dos peers; até 30 s, `NGRRD_RESUME_FENCE_TIMEOUT` se vencer). Ele então consulta o destino: confirma a troca se a cópia estiver commitada ou tenta reverter a migração. Acompanhe catálogo, erros e backlog; não remova cópias manualmente durante a resolução. |

Com três storage nodes, a queda de um permite manter a maioria de coordenação; com dois,
um único indisponível já impede essa maioria. Isso se refere à coordenação: mesmo havendo
líder, as séries de um storage caído continuam indisponíveis até a recuperação do seu dono.

## 8. Acompanhar e diagnosticar

`status` mostra a visão do líder. A coluna `SERIES` usa o último relatório do volume de
cada nó, enquanto o planejador usa placements do catálogo; durante uma migração, essas
contagens podem divergir temporariamente. `MIGRACOES EM CURSO: 0` isoladamente não comprova
equilíbrio: também pode não haver movimentos elegíveis, haver falhas ou faltar novo ciclo.

| Sintoma | O que conferir / próxima ação |
|---|---|
| Novo nó aparece, mas não recebe séries existentes | Confira estado `ACTIVE`, alcançabilidade, `enabled` no líder e a fórmula do limite. `20 / 20 / 0` com defaults é um resultado esperado. |
| `rebalance` respondeu, mas não mudou a distribuição | Veja se já havia ciclo em andamento, se o plano ficou vazio ou se movimentos falharam. Aguarde os relatórios e consulte os logs antes de redisparar. |
| Drenagem permanece em `DRAINING` | Verifique origem/destinos acessíveis, espaço, erros e limite por ciclo. Com `enabled: false`, faça novos acionamentos após cada ciclo. |
| Série não migra e o log cita `maxSeriesBytes` | Compare o tamanho da imagem com o limite padrão de 64 MiB. Ajuste somente após dimensionar memória e transferência nos participantes; uma imagem maior pode impedir a drenagem completa. |
| Latência ou backlog aumentam na expansão | Confira disco/rede, `bufferedSamples` e latência das confirmações. Dimensione `maxBytesPerSecond` pela folga disponível e reduza a concorrência para limitar memória e I/O das cópias; não é necessário parar a ingestão para rebalancear. |
| `series changed too fast for a bounded cutover` | A cópia incremental acumulou mais de 256 KiB para a troca final. A tentativa preserva a origem. Ajuste banda de migração e concorrência conforme a folga do destino e acompanhe a próxima tentativa; não aumente a carga além da capacidade física disponível. |
| `MIGRATING` dura além do esperado | Confira logs de origem, destino e líder, conectividade e prazos do storage e cliente. Não há duração fixa garantida por série. |
| Administração não responde durante uma queda | Verifique maioria e eleição. `status`, `drain`, `activate` e `rebalance` dependem do líder. O protocolo de métricas do nó é local, mas a descoberta/conexão da ferramenta também precisa funcionar. |
| `WRONG_OWNER` alternando entre nós (issue #177) | Confira `CAT_LAG` no `status`: um destino recém-promovido com lag alto, `sync` ou `boot` responde pela réplica atrasada até confirmar no líder. Compare `REDIRECT_OVERRIDES`/`REDIRECT_CONFIRMATIONS`/`REDIRECT_CONFIRMATION_FAILURES` (`ngrrd_admin metrics <nodeId>`) — `REDIRECT_CONFIRMATION_FAILURES` alto indica líder inacessível ou lento a partir daquele nó; `ownerLookups()` alto em `client.metrics()` (`ClientMetricsSnapshot`) indica dicas contraditórias sendo resolvidas no líder, não um laço quente sem controle — compare com `redirectCycles()` para ver quantas dicas foram classificadas como contraditórias. Ajustar `maxDestinationCatalogLag` para baixo reduz a janela em que um destino atrasado é escolhido, à custa de menos destinos elegíveis por ciclo. |

Métricas úteis por storage: `MIGRATIONS_IN`, `MIGRATIONS_OUT`, `SAMPLES_FAILED`, `SERIES`,
`USED_BYTES`, `CAPACITY_BYTES`, `RECONCILE_MISSING` e, desde a 8.7.0,
`REDIRECT_CONFIRMATIONS`/`REDIRECT_OVERRIDES`/`REDIRECT_CONFIRMATION_FAILURES`/
`REDIRECT_CACHE_HITS`, expostas por `ngrrd_admin metrics <nodeId>`. A coluna `CAT_LAG` do
`status` (`lider`, número, `sync`, `boot`, `?`, `-`) mostra o lag da réplica local do catálogo de
cada nó — ver [seção 3 da referência técnica](ngrrd-cluster.md#3-catálogo).
Capacidade omitida/desconhecida não significa disco livre: `FILL%` não substitui o monitoramento
do filesystem. Pela API, `NodeMetricsSnapshot` também inclui histogramas de latência e erros
por status; a CLI imprime apenas um subconjunto. **`errorsByStatus[NOT_FOUND]` inclui os `OPEN`
sem criar legítimos de uma varredura de catálogo** — um consumidor que consulta muitas chaves
ausentes com `createIfMissing=false` infla essa contagem sem indicar um problema; não trate
sozinha como sinal de degradação.

Na aplicação, acompanhe `client.metrics()`: `bufferedSamples` por destino, `retriesByStatus`,
`samplesSent` e `samplesFailed`. As métricas de um novo cliente administrativo não representam
os buffers dos produtores já em execução.

Nos logs, procure `NGRRD_REBALANCE` (resultado agregado dos ciclos agendados),
`NGRRD_REBALANCE_MOVE` (resultado dos movimentos disparados manualmente; sucesso em nível
`FINE`, falhas/skip em `WARNING`), `NGRRD_NODE_DRAINED` e `NGRRD_NODE_STATUS`.

## Referências de implementação

- [Configuração e defaults](../../nishi-utils-ngrrd-cluster/src/main/java/dev/nishisan/utils/oss/cluster/node/StorageNodeConfig.java).
- [Placement de séries novas](../../nishi-utils-ngrrd-cluster/src/main/java/dev/nishisan/utils/oss/cluster/placement/LeastLoadedPlacementPolicy.java).
- [Gatilhos e ciclos](../../nishi-utils-ngrrd-cluster/src/main/java/dev/nishisan/utils/oss/cluster/rebalance/Rebalancer.java) e [planejamento dos movimentos](../../nishi-utils-ngrrd-cluster/src/main/java/dev/nishisan/utils/oss/cluster/rebalance/RebalancePlanner.java).
- [Comandos administrativos](../../nishi-utils-ngrrd-cluster/src/main/java/dev/nishisan/utils/oss/cluster/admin/NgrrdClusterAdminCli.java) e [API do cliente](../../nishi-utils-ngrrd-cluster/src/main/java/dev/nishisan/utils/oss/cluster/api/NgrrdClusterClient.java).


## Capacidade e distribuição ponderada (issue #167, itens 1 e 2)

A proteção de capacidade vale para placement, rebalance e drenagem, inclusive no modo
`COUNT`. O orçamento admitido é `floor(capacityBytes × 0,95)`: um nó já nesse limite não
recebe novas séries, e uma entrada cuja projeção ultrapasse o limite é recusada. O destino
reserva o tamanho real antes do primeiro chunk; reservas e alocações de novos `OPEN`
compartilham o mesmo orçamento no `BlobStorage`. Saídas só liberam espaço quando a região
local é efetivamente removida. Escritas em regiões existentes continuam disponíveis.

`capacityBytes <= 0` mantém a capacidade declarada desconhecida/sem teto lógico. O storage
consulta também o espaço utilizável do filesystem antes de novas alocações. `usedBytes`
representa regiões vivas, incluindo alinhamento de 4 KiB, e não blocos físicos ocupados no
filesystem. A consulta de espaço livre não reserva blocos contra outros processos nem substitui
o monitoramento de disco; mantenha espaço para WAL, catálogos e demais consumidores.

### Escolha do modo

```yaml
ngrrd:
  volume:
    dir: /var/ngrrd/volume
    name: ngrrd
    capacityBytes: 3500000000000
  distribution:
    mode: CAPACITY
  weight: 1.0
  rebalance:
    enabled: true
    minDelta: 50
    tolerance: 0.10
    maxConcurrentMigrations: 2
    maxMovesPerCycle: 50
```

| Modo | Critério | Padrão/fallback |
|---|---|---|
| `COUNT` | Igualar contagens de séries | Padrão; preserva o limiar histórico |
| `CAPACITY` | Contagens proporcionais a `volume.capacityBytes` | Se algum nó ACTIVE alcançável tiver capacidade desconhecida, todos usam pesos iguais |
| `WEIGHT` | Contagens proporcionais a `ngrrd.weight` | Peso omitido = 1; zero, negativos, NaN e infinito são inválidos |

Todos os participantes devem declarar o mesmo modo. Divergência faz placement e rebalance
usarem `COUNT`, com marker `NGRRD_DISTRIBUTION` e motivo `conflicting_modes`.
Capacidade desconhecida em `CAPACITY` produz o motivo `unknown_capacity`.

Para os SSDs da issue, declarar 3,5 TB, 1,7 TB e 744 GB resulta em participações aproximadas
de **58,9%, 28,6% e 12,5% das séries**, respectivamente. Configure o orçamento realmente
disponível para o volume, descontando outros usos do disco. Uma alternativa é `WEIGHT` com
pesos `3.5`, `1.7` e `0.744`; estes pesos apenas definem proporções, não alteram o teto de bytes.

Placement compara `(seriesCount + pendências) / peso`. Nos modos ponderados, rebalance
calcula `meta = totalDeSeries × peso / somaDosPesos`; um doador precisa superar sua meta em
`max(minDelta, tolerance × meta)`, e cada movimento deve reduzir o desvio total das metas.
A ponderação é por **contagem de séries**; geometrias de tamanhos diferentes continuam
respeitando a admissão exata em bytes. Isso não promete igualar ocupação física em discos com
misturas diferentes de geometrias.

### Catálogo de geometria e recuperação

O mapa replicado e persistente `ngrrd.geometries` guarda uma descrição física por geometria:
versão, hash, step, colunas, archives e tamanhos. O placement referencia essa descrição.
Novos clientes enviam a geometria calculada da definição; o dono confirma a geometria
**efetivamente persistida** depois do `OPEN`. O líder usa `SeriesGeometry.fileTotalBytes()`
e o mesmo alinhamento do storage para projetar as entradas.

Registros antigos são lidos sem conversão destrutiva. Um worker por nó preenche referências
pendentes em lotes de até 256 séries, lendo somente o cabeçalho e os dicionários. Falhas são
retentadas; uma série sem geometria confirmada não é migrada. O novo mapa e as referências
sobrevivem ao reinício e à eleição de outro líder. Alterações de geometria invalidam a
confirmação anterior até que o dono publique o resultado físico.

A migração usa `ngrrd.migrate.prepare` antes dos chunks. A reserva é idempotente por
`migrationId`; commit a consome, abort/falha/timeout a liberam. Após reiniciar o destino, chunks
sem nova preparação são recusados e o coordenador resolve a transferência pendente pelos
caminhos normais de recuperação. Uma recusa de capacidade preserva a origem e aparece no
resultado da migração (`CAPACITY_EXCEEDED` ou `FILESYSTEM_CAPACITY_EXCEEDED`).

O comando `status` mostra `MODE`, `WEIGHT`, `RESERVED` e as capacidades anunciadas por nó
(`CAPABILITIES`), além da carga e do total de `GEOMETRIAS PENDENTES` (ainda sem confirmação do
dono). Uma drenagem sem movimentos admissíveis permanece `DRAINING` e emite
`NGRRD_DRAIN_PENDING`; verifique espaço,
conectividade e confirmação de geometria antes de redisparar. Uma série grande sem destino
não impede o planejamento das menores que ainda cabem.

### Atualização coordenada

1. Interrompa o tráfego, desabilite rebalance automático e espere as migrações em andamento
   terminarem. Não dispare drain/rebalance manual durante a atualização.
2. Atualize **todos os storages e clientes Java** antes de reconectar. O mapa novo precisa ser
   declarado por todos os participantes; esta entrega não suporta operação com versões mistas.
3. Suba os participantes em `COUNT`, confirme consenso e carga dos catálogos. Aguarde a
   confirmação das geometrias antes de depender de rebalance ou drain das séries antigas.
4. Retome o tráfego. Para ativar ponderação, configure uniformemente `CAPACITY` ou `WEIGHT`
   nos storages em uma janela coordenada e reabilite o rebalance.
5. Acompanhe ocupação, reservas, recusas e movimentos. Para voltar à distribuição anterior,
   retorne uniformemente a `COUNT`; a proteção de capacidade permanece ativa.

Reverter o modo não significa fazer downgrade dos binários. Cotas de séries/bytes e regras de
placement são o item 3 da issue, na seção seguinte.

## Cotas e regras de placement (issue #167, item 3)

Cada storage pode declarar uma **cota dura** (`ngrrd.quota.maxSeries`/`maxBytes`) e todos carregam
a mesma lista de **regras de placement** (`ngrrd.placement.rules`). A cota vale só como destino: o
líder não coloca nem migra para o nó uma série além dela, e o próprio nó recusa `MIGRATE_PREPARE`
(`QUOTA_EXCEEDED`) se o líder decidiu com um status defasado. Um nó que já está acima da cota
(adoção, dono preferido, cota reduzida) não é esvaziado à força: o rebalance o trata como fonte que
sempre cede, até voltar à cota.

```yaml
ngrrd:
  quota:                       # opcional; 0/omitido = sem limite
    maxSeries: 200000
    maxBytes: 68719476736
  placement:
    rules:                     # avaliadas em ordem; a primeira que casa vence
      - name: tems-core
        definition: ifaceStats # metadata.name da definição (opcional)
        keyPrefix: "br-sp/"    # prefixo da seriesKey (opcional) — ao menos um dos dois
        pin: [storage-1, storage-2]
      - name: no-lab-on-3
        keyPrefix: "lab/"
        exclude: [storage-3]   # exatamente um de pin/exclude
```

### Dimensionar a cota

- **`maxSeries` pela RAM.** Cada série aberta custa um handle (`SeriesHandleRegistry`, limitado por
  `maxOpenHandles`) mais a página da imagem no *page cache*; o que importa é quantas séries o nó
  consegue manter **quentes** sem trocar página a cada escrita. Regra prática: `maxSeries ≈ (RAM
  disponível para page cache) / (regionBytes da geometria)`, com folga de 20–30 % para o WAL do
  catálogo e o NGrid. Uma série típica de interface (≈ 1,6 MiB) num nó com 64 GiB para cache
  suporta ~30 mil séries quentes; se as escritas chegam a cada 5 min, o cache pode ser bem menor
  que o conjunto total — meça `NGRRD_NODE_STATUS` (checkpoints, latência de escrita) antes de
  apertar.
- **`maxBytes` pelo volume.** Diferente de `volume.capacityBytes` (guarda de 95 % do disco), a cota
  de bytes é um teto **administrativo**: use-a para reservar disco para outra carga na mesma
  máquina ou para limitar o *blast radius* de um nó. O que conta é `usados + reservados` (reservas
  de migrações em curso incluídas) mais os bytes da série a receber.
- **`0` = sem limite.** Não use a cota para "equilibrar" — para isso existem `CAPACITY`/`WEIGHT`.
  Em `CAPACITY`/`WEIGHT` os alvos são limitados pela cota (*water-filling*): um nó pesado com cota
  baixa recebe até a cota e o excedente vai, por peso, para os nós sem teto.

### Mudar regras (reinício coordenado)

As regras são configuração **uniforme**: o líder aplica a cópia dele, e cada nó publica o
fingerprint da sua lista no status. Para mudar:

1. Edite o YAML de **todos** os storages com a lista nova, na mesma ordem.
2. Reinicie os storages um a um (ou em janela): enquanto houver nós com listas diferentes, o líder
   loga `NGRRD_PLACEMENT_RULES divergent leader=<hash> nodes=<id>(<hash|->),…` (uma vez por mudança)
   e a CLI marca os divergentes com `!` — nada é descartado, mas qual lista vale depende de quem é
   o líder naquele momento. Termine a janela com `status` mostrando o mesmo fingerprint em todos.
3. Dispare `rebalance`: a **fase 0** do planejador move as séries que já estão num dono que a lista
   nova não admite (`rule_pinned_elsewhere`/`rule_excluded`), limitada por `maxMovesPerCycle` por
   ciclo.

Regras por `definition` só alcançam séries cujo `definitionName` o catálogo conhece — as criadas por
clientes desta versão em diante, ou as antigas depois de reabertas por um cliente (o `PLACE` preenche
o nome; não há backfill em lote). Para séries antigas que nunca serão reabertas, prefira `keyPrefix`.

### Ler `QUOTA` e `RULES` no `status`

```
LIDER: storage-1
REGRAS: 3f9a1c0e7b2d4e61 (2 regras)
NODE       STATE   REACHABLE SERIES ... RESERVED        QUOTA     RULES CAT_LAG CAPABILITIES
storage-1  ACTIVE  true      184320 ... 0    200000/68719476736  3f9a1c0e   lider ...
storage-2  ACTIVE  true      190011 ... 0    200000/-            3f9a1c0e      12 ...
storage-3  ACTIVE  true       91004 ... 0             -/-        9c02be77!      8 ...
```

- `QUOTA` = `<maxSeries|->/<maxBytes|->` do nó; `-` é sem limite.
- `RULES` = 8 primeiros hex do fingerprint das regras do nó; `-` sem regras; `!` quando difere do
  fingerprint do líder (linha `REGRAS`). Um `!` durante uma janela de reinício é esperado; fora dela,
  procure um YAML diferente (ordem das regras conta; ordem dos nós dentro de `pin`/`exclude` não).
- `rebalance` lista `destino excluído: <nó> (quota_series(<n>/<max>))` ou `(quota_bytes(…))` para
  nós na cota, além dos motivos de réplica atrasada.

### Drain com séries presas

Um drain só move cada série para um destino que a cota e a regra dela admitem. Uma série fixada
(`pin`) só no nó drenado, ou cujos outros nós fixados estão cheios/fora, **fica**: o nó permanece
`DRAINING` (nunca vira `DRAINED` com séries) e o líder loga `NGRRD_DRAIN_PENDING
reason=no_admissible_destination_or_confirmed_geometry_or_quota_or_rules rulesSkipped=<n>`. Amplie o
`pin`/cota com um reinício coordenado, ou `activate` o nó de volta.

## Consultar existência e abrir sem criar (issue #171)

### Ordem de atualização

**Atualize TODOS os storages antes dos clientes que usam `exists`, `find`, `verify` ou `open`
com `createIfMissing=false`.** Diferente da atualização coordenada da seção anterior, esta
entrega tolera um período com versões mistas — mas só na direção storage-primeiro:

1. Um storage novo aceita clientes antigos sem alteração: `OpenRequest.createIfMissing` chega
   `null` de um cliente antigo e o storage trata como `true` (cria), igual a hoje.
2. Um storage antigo (anterior a esta entrega) não conhece `createIfMissing` nem publica
   capacidades no status (`StorageNodeStatus.capabilities`). Um cliente novo detecta a ausência
   da capacidade exigida (`catalog.lookup` no líder para `exists`/`find`/`verify`;
   `open.createIfMissing` no dono para `open` sem criar) **antes de enviar qualquer RPC** e
   falha com `NgrrdClusterException` de código `ErrorCode.UNSUPPORTED_BY_NODE` — nunca `false`,
   nunca cria a série por engano. Como defesa extra, um `OPEN` sem criar que receba `OK` sem a
   confirmação do storage (campo que só um storage desta versão preenche) também vira
   `UNSUPPORTED_BY_NODE` depois do fato — isso detecta um storage antigo que ignorou o pedido,
   mas não desfaz uma criação que ele já tenha feito; o handle somente leitura se fecha.
3. **Enquanto o líder eleito for um storage da versão anterior (8.5.x)**, todo status gravado no
   catálogo passa pelo codec desse líder, que não conhece o campo `capabilities` e o descarta —
   vale para os relatórios periódicos dos storages já atualizados, não só para as regravações de
   `ngrrd.admin.drain`/`ngrrd.admin.activate` (`StorageNodeStatus.withState`). Nesse período as
   APIs novas (`exists`/`find`/`verify`/`open` sem criar) respondem `UNSUPPORTED_BY_NODE` —
   nunca uma resposta incorreta — até o líder ser um storage desta versão e os nós republicarem
   o status no próximo relatório periódico (`statusReportInterval`, default 10 s). Por isso
   atualize todos os storages antes de usar as APIs novas e confirme, na coluna `CAPABILITIES`
   do comando `status`, que todos os nós reportam `catalog.lookup`, `open.createIfMissing` e
   `series.exists.batch` (`-` indica um nó sem capacidades publicadas).
4. Depois que todos os storages reportam capacidades, atualize os clientes normalmente — sem
   necessidade de parar o tráfego, diferente da migração `COUNT`/`CAPACITY`/`WEIGHT`.

### Mudanças de comportamento no caminho que cria

Valem para todos os clientes depois de atualizar os storages, mesmo sem usar as APIs novas:

- `open` durante um `close()` lento do mesmo handle abre um handle novo (a 8.5.0 devolvia o
  handle que estava fechando).
- A reabertura automática de uma série no storage (após fechamento por ociosidade/LRU) nunca
  cria: se o objeto sumiu do volume, o storage responde `NOT_OPEN` e o `OPEN` do cliente recria a
  série — um round-trip a mais nesse caso.
- `PLACE` de séries novas aguarda `placementGraceAfterLeadership` (3 s por padrão) depois que o
  primeiro líder do boot assume. Logo após subir o cluster, a criação das primeiras séries
  atrasa até esse prazo; o cliente retenta `NOT_LEADER` dentro do `retryTimeout`.
- Um `open` sem criar nunca migra nem recria a geometria de uma série: o storage usa
  `OnGeometryChange.FAIL` para ele, qualquer que seja a política pedida, e uma definição
  divergente vira erro ao leitor. Migrações de geometria continuam exigindo um `open` com
  criação (ou o `NgrrdMigrateCli`).

### Custo e limites operacionais

- **`NOT_FOUND` no `OPEN` custa uma leitura forte ao líder.** O storage nunca responde
  `NOT_FOUND` só com base na réplica local do catálogo (pode estar atrasada logo após um
  restart) — confirma antes com uma leitura forte de placement (`placementStrong`) no líder. Uma
  varredura de catálogo com muitas chaves ausentes gera esse RPC extra por chave ausente;
  dimensione o `catalogLookupBatchSize` do lado do cliente (`exists`/`find`/`verify` já são
  paginados e sequenciais) e evite paralelizar `open` sem criar sem controle de concorrência.
- **A confirmação de capacidade pode consumir o prazo da chamada se o líder mudar no meio.** A
  releitura de status ausente usa backoff curto (10 ms a 200 ms) dentro do `retryTimeout`
  restante da operação; numa troca de liderança em curso, esse laço pode não convergir a tempo e
  a chamada falha com `TIMEOUT` (leitura forte que só falhou no transporte) ou
  `UNSUPPORTED_BY_NODE` (nenhum status publicado até o fim do prazo) em vez de completar — trate
  como transitório e retente.
- **`NOT_FOUND` e criação compartilham a confirmação.** A mesma leitura forte vale para o
  `OPEN` com criação quando a série não tem objeto no volume do dono — ver a seção seguinte.

## Confirmação do dono antes de criar (issue #174)

### O que muda

Ao concluir uma migração, a origem marca a série como esquecida e apaga a cópia local. A marca é
só em memória: se a origem **reiniciar** logo após o `finish` com a réplica local do catálogo ainda
em `ACTIVE(origem)`, um `open` com criação (o caminho padrão da ingestão) chegava ali com dono
confirmado pela réplica local e **recriava a série vazia** no dono antigo; as escritas dessa janela
iam para a cópia órfã e se perdiam quando o `LocalReconciler` a removia.

Um storage recém-reiniciado aceita `OPEN` enquanto a réplica do catálogo ainda está em catch-up: o
`NGridNode` não espera a réplica convergir para subir, e a leitura local do catálogo não tem gate de
sincronização. A janela é real e o storage passou a tratar o caso na origem:

- **`OPEN` com criação, série fechada e objeto ausente no volume, dono decidido só pela réplica
  local** → o storage confirma o dono no líder (`placementStrong`) antes de criar. Outro dono →
  `WRONG_OWNER(dono)` (o cliente segue direto para ele); `MIGRATING` → `MIGRATING`; sem placement →
  `WRONG_OWNER` sem dono (o cliente re-resolve no líder); falha da consulta → `ERROR` (nunca cria
  às cegas). Nenhuma mudança de protocolo nem de cliente.
- **Marcas em memória com limite.** A marca de série esquecida sai quando a réplica local já mostra
  outro dono — na própria requisição (a escrita atrasada é redirecionada sem ir ao líder) ou no
  ciclo seguinte do `LocalReconciler` (`forgottenPruned` na linha `NGRRD_RECONCILE`). O `CLOSE`
  explícito do cliente não guarda mais marca por série: descarta a definição em cache, e sem ela a
  reabertura automática não acontece.

### Custo

Série nova e série de origem reiniciada têm a mesma assinatura no dono (placement `ACTIVE(self)`,
objeto ainda inexistente), então **a criação de uma série nova paga até uma leitura forte no líder
além do `PLACE`**. Não paga nada a mais quando a réplica local do dono ainda não recebeu o placement
recém-feito — esse caso já confirmava o dono no líder antes desta versão. Séries já existentes no
volume ou já abertas não pagam nada.

Acompanhe pelas métricas `leaderConfirmations`/`leaderConfirmationLatency` do
`NodeMetricsSnapshot` (também em `NGRRD_NODE_STATUS`: `leaderConfirmations`,
`leaderConfirmationP99us`). Medição em criação em massa:

`BulkCreateLeaderCostClusterTest` (perfil `ngrrd-cluster`): 3 storages in-process, 5 000 séries
novas, 16 `open` concorrentes, JDK 21, uma máquina (NVMe, ext4). Linha de base = `a3f8e1a`
(8.6.0 sem esta correção), 8 execuções seguidas de cada lado:

| | Linha de base | Com a confirmação |
|---|---|---|
| Tempo total (mediana; faixa) | 16,6 s (11,1–59,4 s) | 10,5 s (9,9–51,8 s) |
| `open` p99 (mediana das execuções) | 73 ms | 46 ms |
| `PLACE` por execução | 5 048–5 064 | 5 048–5 064 |
| Retentativas do cliente | nenhuma | nenhuma |
| Confirmações no líder por série nova | — | 0,34–0,36 |
| … feitas no próprio líder (leitura local) | — | ≈ 1 667 por execução, p99 ≤ 6 µs |
| … feitas por RPC de um storage não líder | — | 50–110 por execução (≈ 1–2 % das séries), p50 0,6–1,3 ms, p99 ≤ 9 ms |

Leitura dos números:

- A confirmação só acontece quando a réplica local do dono já tem o placement. No líder isso é
  sempre verdade (foi ele que gravou), mas a leitura forte ali é local. Num storage não líder, o
  `OPEN` que chega logo depois do `PLACE` quase sempre encontra a réplica ainda sem o placement e
  já confirmava no líder pelo hint antes desta versão — por isso só ~1–2 % das séries pagam um RPC
  a mais. A fração depende do atraso de replicação em relação ao `PLACE`→`OPEN` do cliente; com mais
  storages, a parcela do líder (confirmação local) diminui e a dos demais aumenta.
- A variação do tempo total é dominada pelo disco, igual nos dois lados: 2 a 3 de cada 8
  execuções caíram num modo lento (40–60 s, p99 ≈ 1 s). Um dump de threads (incluindo virtual
  threads) tirado durante o modo lento mostrou os handlers de `OPEN` em `fsync` da pré-alocação
  (`MappedShard.forceRange`, `CatalogJournal.append`) e na fila do lock de alocação do volume —
  nenhum na confirmação no líder. As medianas acima não indicam custo mensurável da confirmação.
- Extrapolação para uma carga inicial de ~357 mil séries com 3 storages: ~120 mil confirmações, a
  maior parte local no líder, e da ordem de 4–7 mil RPCs extras ao líder somando os demais
  storages. O `PLACE` (um por série) continua sendo o custo dominante no líder.

Numa carga inicial grande, dimensione a concorrência de `open` do cliente considerando que o
líder atende, além dos `PLACE`, uma leitura forte por série nova.

**Disponibilidade:** a criação passa a depender do líder também no dono. Uma série já colocada mas
ainda sem objeto no volume (o cliente caiu entre o `PLACE` e o `OPEN`, por exemplo) não é criada
enquanto não houver líder alcançável: o `OPEN` responde `ERROR` e o cliente retenta dentro do
`retryTimeout`. Séries com objeto no volume continuam abrindo sem o líder, como antes. Séries novas
já dependiam do líder para o `PLACE`, então nada muda para elas.

**Migração em curso:** uma decisão de dono tomada pelo líder (réplica local vazia, hint do cliente
ou série esquecida) que encontre a série em `MIGRATING` com dono = este nó responde `MIGRATING`,
salvo durante a cópia online da própria origem — mesmo critério que já valia para a réplica local.
Antes, esse caminho respondia `OK` e a série podia ser aberta ou escrita durante a troca de dono.

## Confirmação de redirecionamento no líder e lag do catálogo (issue #177)

### O que muda

Um rebalance com ingestão contínua podia deixar séries presas num `WRONG_OWNER` alternando entre
origem e destino por minutos: o destino, com a réplica local do catálogo ainda atrasada, apontava
de volta para a origem; a origem (que já tinha esquecido a série) consultava o líder e apontava
para o destino. Nenhum dos dois lados confirmava a decisão da réplica local com o líder antes de
responder ao cliente.

Desde a 8.7.0, todo redirecionamento (`WRONG_OWNER`/`MIGRATING`) que um storage derivaria só da
sua réplica local do catálogo é confirmado no líder antes de sair — numa única consulta por
request, com prazo de 2 s — exceto quando o próprio nó já é o líder (nesse caso a réplica dele é a
fonte). Uma confirmação positiva recente (5 s) fica em cache para não repetir a consulta a cada
request da mesma série; o cache nunca autoriza **criar** uma série, só evita reconsultar um
redirecionamento já confirmado. Se o líder estiver inalcançável, o nó volta a responder pela
réplica local (comportamento da 8.6.0), com 1 s de intervalo mínimo entre tentativas de confirmar
de novo — para não pagar o prazo inteiro de 2 s a cada request enquanto durar a degradação.

Do lado do cliente, uma dica de `WRONG_OWNER` que aponte para o próprio nó, para um nó já visitado
no mesmo episódio de redirecionamento, que divirja do dono já confirmado pelo líder, ou que já
tenha 4 saltos, é tratada como **contraditória**: a série pausa sozinha (as demais continuam
fluindo normalmente) e uma consulta coalescida ao líder — uma por vez, não uma por série —
resolve o dono real antes de reenviar. Uma cadeia de redirecionamento legítima e curta continua
sem consulta extra ao líder.

### Ordem de atualização

Mudança aditiva e compatível no protocolo — não há necessidade de parar o tráfego, mas **atualize
os storages antes dos clientes** para colher o lado que mais importa primeiro:

1. **Storages primeiro.** Um storage 8.7.0 já confirma no líder mesmo respondendo a um cliente
   8.6.0 — o cliente antigo simplesmente recebe uma resposta mais confiável, sem saber que ela foi
   confirmada. Isso já resolve o pingue-pongue do lado do storage, que era a origem do incidente
   original.
2. **Clientes depois.** Um cliente 8.7.0 contra storages ainda 8.6.0 não tem a confirmação do lado
   do storage, mas já detecta e resolve dicas contraditórias sozinho (a correção do lado do
   cliente é independente da versão do storage).
3. Mantenha o rebalance automático desabilitado durante a janela de atualização (mesma orientação
   já usada para a cópia online, seção 4) e só o reabilite depois que todos os storages estiverem
   na 8.7.0 — um destino escolhido por um líder 8.6.0 não aplica o gate de lag do catálogo
   (`maxDestinationCatalogLag`).
4. Nós ainda na 8.6.0 não publicam `catalogReplica`: a coluna `CAT_LAG` mostra `-` para eles, e
   `CatalogLagGate` os trata como elegíveis (não bloqueia o rolling upgrade).
5. **Rollback de um storage para a 8.6.0:** apague antes os dados persistidos do mapa `ngrrd.nodes`
   daquele nó. O status gravado pela 8.7.0 carrega `CatalogReplicaStatus` (serialização Java), que a
   8.6.0 não consegue desserializar; a réplica reconverge a partir do líder.

### Custo e limites

- A confirmação no líder só acontece quando o storage já responderia `WRONG_OWNER`/`MIGRATING`
  pela réplica local — não afeta o caminho feliz (réplica concorda com o líder, que é o caso
  comum). O custo extra é a consulta ao líder (até 2 s de prazo) nesse subconjunto de requests,
  amortizado pelo cache de 5 s para requests repetidos da mesma série.
- **Líder indisponível não trava a série indefinidamente**: o storage cai de volta no
  comportamento da 8.6.0 (responde pela réplica local) depois de uma falha, com 1 s de intervalo
  mínimo entre novas tentativas de confirmação — o mesmo trade-off da 8.6.0 entre confiar cegamente
  na réplica local ou bloquear sem líder, só que agora por 1 s em vez de a cada request.
- `maxDestinationCatalogLag` só afeta **quem é escolhido como destino** de uma migração nova; não
  cancela nem pausa uma migração já em andamento, e não impede que a série já exista em qualquer
  nó. Um valor muito baixo (perto de `0`) pode reduzir a quantidade de destinos elegíveis por
  ciclo em clusters com replicação lenta — acompanhe `NGRRD_REBALANCE_DEST_EXCLUDED` antes de
  apertar o limite.

## Purga e quarentena (8.9.0)

Consulte o [runbook de purga e recuperação](ngrrd-cluster-purga.md) para habilitação por capacidades,
exclusão condicional, tratamento de `SERIES_DELETED`/`QUARANTINED` e adoção explícita em todos os
storages depois de perda ou restauração do catálogo. Objetos sem placement são preservados.

## Réplica à frente do líder e atualização para 8.10.1

### O problema (8.8.0 a 8.10.0)

Até a 8.7.0, o handback de afinidade reancorava o incumbente rebaixado com um único valor
escalar (o watermark do último tópico instalado) aplicado a um tópico escolhido arbitrariamente.
Isso podia gravar, por exemplo, o contador de `map:_ngrid-queue-offsets` no contador de
`map:ngrrd.catalog`. O contador contaminado fica persistido no `sequence-state.dat`.

Até a 8.10.0, um líder recém-promovido rotula o snapshot com esse contador cru. O nó que instala o
snapshot renumera o tópico para baixo, e quem ficou de fora passa a estar **à frente** do líder:
- a busca a partir do próprio cursor volta vazia e o lag aparece como 0;
- as operações novas do líder com sequência menor ou igual ao cursor são descartadas como
  duplicadas, sem log;
- o resultado são entradas ausentes ou com valor antigo na réplica.

O líder só registrava `Current leader observes a peer watermark above its own applied ...
retaining`. O reconciliador da 8.8.0 tornava o problema visível por `adopted>0` constante.

### O que a 8.10.1 corrige

- O rótulo do snapshot e o contador do líder usam o maior entre o contador produzido e a
  fronteira aplicada do **próprio** tópico, e o contador é normalizado na promoção.
- O reancoramento do incumbente é feito só por tópico: um valor de um tópico nunca é aplicado a
  outro.
- Seguidor à frente: o líder que já produziu responde com snapshot completo, e o seguidor que vê
  o líder abaixo do próprio cursor de forma persistente arma o bootstrap. Ambos registram
  `NGRID_FOLLOWER_AHEAD_OF_LEADER` (SEVERE no seguidor, WARNING no líder), e a réplica se
  reinstala sozinha.
- No shutdown gracioso, os mapas são drenados para o disco antes de o marcador de shutdown limpo
  ser gravado. Uma drenagem incompleta leva a bootstrap no próximo start.

### Ordem de atualização

- Atualize direto para a 8.10.1; não pare na 8.10.0.
- Não deixe um líder 8.6.x ou anterior com seguidores 8.10.1: o rótulo e o HWM crus do líder
  antigo podem disparar bootstrap repetido no seguidor.
- Um storage por vez, nunca dois parados. Mantenha o rebalance desligado e, se possível, a
  ingestão ativa: com o líder produzindo, o contador dele se corrige.
- Atualize por último o nó de maior afinidade. Com `node.priority` igual, desempata o
  `NodeId` em ordem de string. Para evitar handback na volta dele, suba-o com `node.priority`
  menor que a dos outros (ex.: 50 contra 100) e restaure o valor numa troca planejada.
- Antes de parar o líder, confirme que o sucessor tem `CAT_LAG 0` e não está em bootstrap.

### Reinstalar a réplica de um storage (bootstrap limpo)

Um restart limpo **não** reinstala a réplica: o nó recarrega o WAL e continua do cursor. Até a
8.10.0, o snapshot em chunks pode pular chaves quando há inserts no mapa durante a transferência.
Se o líder que vai servir o snapshot ainda não estiver na 8.10.1, pare a ingestão (o coordenador)
e mantenha o rebalance desligado até o `Sync completed`. Para forçar o snapshot completo do líder:

1. Com o líder estável, pare o storage de forma graciosa. Não faça isso no líder.
2. Remova `<node.dataDir>/replication/relay/.clean-shutdown`. Até 8.10.2, com o nó ainda
   parado, mova `maps/<mapa>/` para backup antes de iniciar a reinstalação (#195).
3. Suba o storage. Ele fica inelegível a líder até concluir o bootstrap.
4. Aguarde `Sync completed for map:<mapa>` de todos os mapas e `CAT_LAG 0` no `ngrrd-admin status`.
5. Até 8.10.2, não reinicie antes de o `mtime` de `snapshot.dat` ficar posterior ao sync
   (até ~5 min). A carga do disco antigo pode sobrescrever chunks recebidos.
   Em 8.11.1, após a validação abaixo, mantenha `maps/` e aguarde `Sync durable for map:<mapa>`;
   não é necessário esperar o snapshot periódico.

**Não** apague só `maps/ngrrd.catalog`: a fronteira em `replication/` continuaria dizendo que
está tudo aplicado, e o nó subiria com o catálogo vazio e lag 0.

Depois de atualizar todos os storages, um bootstrap limpo de cada um, um por vez, elimina
contadores contaminados que tenham ficado em disco. Ele é obrigatório num nó com divergência
comprovada.

### Verificar a réplica

`CAT_LAG`, o fence e a eleição comparam números de sequência e não enxergam buraco de conteúdo.
Para comparar o conteúdo, copie `<node.dataDir>/maps/ngrrd.catalog/` do líder e do nó suspeito
sem parar nada. Carregue as **cópias** com `NMapPersistence.load()` usando o classpath do storage
e compare as entradas campo a campo. Nunca carregue o diretório vivo: `load()` abre o WAL para
escrita e pode truncar o fim.


## Atualização para 8.11.1

A 8.11.1 incorpora as correções da revisão da PR #196. Interrupções dos appliers no
encerramento não fecham o WAL compartilhado durante a escrita ou fsync; a drenagem final
continua obrigatória, com propagação de falhas reais de persistência. A 8.11.0 já foi publicada com
regressões de persistência e não deve ser usada como destino de implantação. As correções
de #195/#190 continuam presentes: o disco é carregado antes do registro do handler, e a instalação
completa é persistida antes do cutover. `Sync completed for ...` permanece com o texto conhecido;
`Sync durable for map:<mapa>` confirma checkpoint e cutover de mapas persistentes. Filas e
mapas sem persistência não emitem esse marcador. O controle transacional de rollback e
bloqueio de promoção é exclusivo dos mapas, inclusive em memória; filas mantêm o failover
e o drain anteriores, sem adquirir uma garantia de rollback ou checkpoint durável. A API pública
`NMapPersistence.forceSnapshot()` foi introduzida na 8.11.0, é síncrona e pode lançar `IOException`; o controle
`setSnapshotsSuspended(boolean)` serve à infraestrutura de instalação. Não há mudança nos
records públicos de métricas. Também há um overload de construtor que recebe o `ReentrantLock`
compartilhado com os mutadores do mapa; o construtor anterior continua disponível.
Integrações diretas que alteram o mapa concorrentemente devem compartilhar esse lock através
da mutação e admissão no WAL, inclusive para snapshots periódicos. `NMap` e `MapClusterService`
já fazem isso; usuários do construtor antigo precisam interromper mutações durante snapshots.
O consumidor tems deve ser avisado dessas alterações.

### Piloto e retirada do contorno

1. Confirmar backup, líder estável e maioria disponível. Atualizar um storage seguidor, mantendo
   as prioridades existentes (no CTP, .79 e .209 continuam em 50 durante esta etapa).
2. Executar o bootstrap intencional retirando apenas o marcador de shutdown limpo com o nó
   parado, **mantendo `maps/` não vazio**. Confirmar bootstrap pendente e `Sync durable` de todos
   os mapas persistentes. Não executar simultaneamente em dois storages.
3. Comparar conteúdo com o líder numa fronteira estável; `CAT_LAG 0` sozinho não basta.
   Usar cópias consistentes/offline e nunca abrir o diretório vivo com `NMapPersistence.load()`.
4. Reiniciar imediatamente, sem esperar cinco minutos, e repetir a comparação. Confirmar que
   nenhum valor antigo ou chave ausente voltou do disco.
5. Validar handback com checkpoint, heartbeats e ausência de abortos recorrentes; observar uma
   virada de hora e a compactação do journal. Só então expandir o deploy, um nó por vez.
6. Retirar o contorno de mover `maps/` e aguardar o snapshot periódico somente nos nós
   atualizados e validados. Os nós antigos e divergências previamente existentes continuam
   exigindo o procedimento de recuperação e comparação de conteúdo.

O handback já possui prazos próprios: GRANT `handoverRequestTimeout=30s`, instalação
`handoverSnapshotTimeout=120s` e máximo do líder `handoverMaxDuration=120s`, contados desde o
início da tentativa conforme o código existente. Transferência e checkpoint consomem esse
orçamento. O checkpoint não roda na thread de transporte nem nos schedulers. Não aumentar
prazos para mascarar falhas sem medir o catálogo real e a pausa de escrita do líder. Desde a 8.16.0
os dois prazos de 120 s têm uma chave, `ngrrd.handback.timeout`; ver
[Prazo da devolução de liderança](#prazo-da-devolução-de-liderança-ngrrdhandbacktimeout).

### Folga de heap durante bootstrap ou handback

Para permitir o rollback, a instalação de um mapa retém em memória a imagem anterior até o
cutover, enquanto a imagem nova é carregada. Antes da 8.11.1, o reset liberava os valores
antigos. Por isso, durante um bootstrap ou handback, o catálogo ocupa temporariamente cerca do
dobro da memória.

Medição local com 900 mil `SeriesPlacement`:

- o mapa vivo ocupa cerca de 280 MB;
- durante a instalação, os valores antigos (cerca de 280 MB) continuam retidos enquanto a
  imagem nova, de tamanho semelhante, é carregada;
- a cópia estrutural do mapa usada no rollback acrescenta cerca de 39 MB;
- o pico fica, portanto, cerca de **+320 MB** acima do regime normal;
- a esse pico somam-se a cópia feita pelo checkpoint (`forceSnapshot`) e a tabela de handles
  da serialização.

Dimensione o heap dos storages com folga de **cerca de 2× o tamanho do catálogo** em memória,
e confira o pico no piloto, durante o bootstrap intencional e o handback. Se o heap se esgotar
nessa janela, o processo deixa de ser confiável: pare o nó e siga o procedimento de falha de
checkpoint descrito abaixo.

### Compatibilidade e rollback

O journal de séries conserva o formato da 8.10.2; `ACTIVE` aceita `placement=null`. Fases de
exclusão conservam seu placement. Os arquivos de snapshot/WAL completos mantêm o formato
anterior, mas uma rotação interrompida deixa `snapshot.pending`. Nesse caso, completar a
recuperação com 8.11.1 antes de downgrade; leitores antigos não reconhecem esse marcador.
O marcador vazio da 8.11.0 pode representar uma tentativa interrompida ambígua: a 8.11.1
recusa recuperação sem evidência suficiente e conserva os arquivos. Nesse caso, seguir o
procedimento de falha abaixo, sem apagar o marcador ou o WAL antigo.
Em caso de falha de checkpoint, não interpretar `Sync completed` isoladamente como permissão
para restart limpo ou promoção. Não remover manualmente marcadores de recuperação.

### Falha de checkpoint ou snapshot corrompido

Uma falha de persistência bloqueia a confirmação de shutdown limpo. Um snapshot corrompido
ou checkpoint ambíguo impede a publicação do handler do mapa. O nó não deve servir um mapa
vazio como se tivesse carregado o disco com sucesso.

1. Parar o nó afetado e preservar uma cópia completa do diretório de dados, incluindo mapas,
   WALs, temporários e marcadores. Não abrir o diretório vivo com ferramentas de recuperação.
2. Corrigir a causa de I/O (espaço, permissões ou armazenamento) e tentar a recuperação pela
   8.11.1. Não remover `snapshot.pending`, `snapshot.dat.tmp` ou `wal.log.old` manualmente.
3. Se a abertura continuar recusada por corrupção ou ambiguidade, verificar uma réplica de
   referência íntegra e maioria disponível, usando comparação de conteúdo. Sem uma cópia
   confiável, manter os arquivos e encaminhar para recuperação offline.
4. Com uma referência confiável, manter o nó afetado como seguidor. Guardar `maps/<mapa>/`
   em backup, preparar uma nova cópia local e forçar bootstrap retirando o marcador de
   shutdown limpo **com o nó parado**. Esse procedimento excepcional continua necessário
   para corrupção existente; não significa retirar o contorno geral antes do piloto.
5. Confirmar `Sync durable for map:<mapa>`, comparar conteúdo, reiniciar imediatamente e
   comparar novamente. Somente depois liberar o nó para a troca planejada de liderança.

Não tentar sucessivos checkpoints no mesmo processo após uma falha. A nova implementação
preserva a evidência para recuperação no restart; um `destroy` explícito continua removendo
os arquivos após encerramento efetivo, mas não é um procedimento de reparação de conteúdo.

### Medição local da correção de persistência

Comparação no mesmo computador (JDK 21.0.12.1, ext4 sobre NVMe), usando o bytecode publicado
na 8.11.0 e a implementação corretiva. Cada rodada de admissão executa 20 mil `put` numa
thread, após aquecimento, com valores `SeriesPlacement`; snapshots automáticos são desativados
nessa etapa. Os valores são latência de **admissão assíncrona**, não confirmação em disco.

| Medição | 8.11.0 publicada | Correção 8.11.1 |
| --- | --- | --- |
| Admissão com fsync, média de cada uma das três rodadas | 129–225 µs/put | 0,41–1,23 µs/put |
| Admissão sem fsync, média de cada uma das três rodadas | 5,99–6,23 µs/put | 0,20–0,46 µs/put |
| Snapshot periódico, 900 mil placements, duração completa (duas rodadas) | 1,77–1,87 s | 1,89–1,97 s |
| Maior latência de mutação durante o snapshot, em cada rodada | 1,77–1,86 s | 72–122 ms |
| Mutações admitidas durante cada snapshot, amostradas a cada 1 ms | 1 | 1.607–1.669 |

A imagem mede 104.068.386 bytes. A correção conserva uma pausa para copiar o estado e separar
o WAL; não promete ausência de I/O sob lock. A serialização, o fsync da imagem e o cálculo de
integridade ocorrem fora do lock de mutação. O writer pode acumular admissões enquanto ele
mesmo produz o snapshot periódico, e `close()` precisa concluir esse trabalho e drenar a fila.
O benchmark espera o término do checkpoint, além da existência do arquivo renomeado.

Esses resultados não medem TCP, Kafka ou latência de escrita durável no CTP. Não foi usado
HDD ou SSD comum; medir no piloto o catálogo real, a pausa residual e o backlog de persistência.
O teste é opt-in e não impõe limites de tempo dependentes do hardware:

```bash
JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 \
PATH=/usr/lib/jvm/java-21-openjdk-amd64/bin:$PATH \
flock /tmp/nishi-utils-maven.lock mvn -B -pl nishi-utils-ngrrd-cluster -am test \
  -Dtest=NMapCatalogPersistenceBenchmarkTest -Dsurefire.failIfNoSpecifiedTests=false \
  -Dngrrd.catalog.benchmark=true -DargLine=-Xmx3g
```

### Medição antes de outra mudança de desempenho

`NGRRD_LIFECYCLE_COMPACT` (INFO) informa `entries`, `beforeBytes`, `afterBytes` e
`lockHeldNanos`. A compactação continua síncrona nesta entrega. Se o tempo sob lock superar
2 s em duas compactações representativas com entradas menores, reabrir a implementação
assíncrona com snapshot + buffer de mutações confirmadas, limitado a 64 MiB; overflow aborta a
compactação e preserva o WAL original. Medir também o fsync final e a memória adicional.

Habilitar FINE temporariamente apenas nas classes `SeriesLifecycleJournal` e
`StorageRequestHandler` por configuração JUL, depois voltar ao nível anterior. Os eventos
`NGRRD_LIFECYCLE_FSYNC` mostram duração do force e número de entradas; `NGRRD_WRITE_BATCH_TOTAL`
mede o processamento completo no handler do storage, incluindo locks, ownership, receipts
e handles. Não inclui a ida/volta TCP nem o tempo do poll Kafka no cliente; correlacione
também a duração completa da chamada no tems para avaliar o p99 de ponta a ponta. O campo
`lifecycleFsyncDelta` é a variação **global do journal durante a requisição**: com concorrência,
não atribuir todos esses fsyncs ao lote. A proporção exata de lotes com force requer correlação
por thread na coleta temporária, por exemplo via profiler. Os eventos são diagnósticos, sem
mudança da forma dos records de métricas.

Reabrir group commit se o p99 do WRITE_BATCH completo superar 200 ms em duas viradas de hora e
o fsync explicar ao menos metade da latência dos lotes lentos. Registrar a proporção de lotes
com fsync; 40% isoladamente não decide a mudança. `writeBatchP99us` atual é por handle e não
substitui essa medição. Não atribuir o campo `barrier` do tems ao journal: ele mede processamento
do lote retornado pelo poll Kafka, incluindo contenção no `NgrrdHandleCache.mapLock`.


#### Experimento local de tamanho e compactação

Em JDK 21.0.12.1/ext4, `SeriesLifecycleJournalSizingBenchmarkTest` usou 500 mil séries com
chaves e placements representativos. O formato 8.10.2 estimado pelo mesmo JSON e cabeçalho
ocupou 267.784.720 bytes; o journal reduzido medido ocupou 107.284.720 bytes: redução de 2,496×.
Duas compactações após avanço de receipts reduziram 214.569.440 para 107.284.720 bytes,
com aproximadamente 605 e 606 ms sob lock.

O teste usa um único fsync por rodada de 500 mil entradas, diferente dos lotes reais. Esses
números não estimam a pausa do CTP e não substituem as duas medições em produção. Execução:

```bash
JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 \
PATH=/usr/lib/jvm/java-21-openjdk-amd64/bin:$PATH \
flock /tmp/nishi-utils-maven.lock mvn -B -pl nishi-utils-ngrrd-cluster -am test \
  -Dtest=SeriesLifecycleJournalSizingBenchmarkTest \
  -Dsurefire.failIfNoSpecifiedTests=false -Dngrrd.journal.benchmark=true -DargLine=-Xmx1g
```

## Atualização para 8.11.2

### O que a 8.11.2 corrige

Incidente no CTP (2026-10-05): a storage de maior afinidade reiniciou e, com o catálogo ainda
carregando do disco, pediu e recebeu o handback com um conjunto parcial de handlers. Instalou só
`_ngrid-queue-offsets`, declarou o cutover e enviou ao incumbente as fronteiras de disco dos
tópicos que não instalou; o incumbente renumerou `ngrrd.nodes` para baixo. Só não houve perda no
catálogo porque o coordenador estava parado. O defeito existe desde a 8.8.0.

Na 8.11.2 o handback é seguro nas duas pontas:

- o GRANT nomeia só os tópicos que o incumbente **serve** (mapas com handler registrado); um mapa
  removido da configuração, que só existe no `sequence-state.dat`, fica de fora e não trava mais o
  handback;
- o candidato instala exatamente esses tópicos e só conclui o cutover com **todos** instalados; se
  não tiver o handler de um deles (os storages precisam declarar os mesmos mapas), aborta **na
  hora** com o log `GRANT names topics this node has no handler for [...]` e tenta de novo após o
  cooldown — corrija a configuração do candidato, pois cada tentativa congela a produção do líder por
  alguns milissegundos; o prazo de `handoverSnapshotTimeout` (120 s por padrão; desde a 8.16.0,
  configurável por `ngrrd.handback.timeout`) só se aplica a um snapshot que não termina a tempo;
- o nó não anuncia fronteira, não é elegível e não pede nem aceita handback enquanto `start()` não
  registrou o último mapa configurado (log `Replication handlers ready`);
- o incumbente só reancora um tópico do seu vetor congelado, e só quando o cutover recebido é igual à
  fronteira que congelou; caso contrário mantém fronteira, contador, op-log e relay e emite o
  marcador abaixo.

### Ordem de deploy

1. Pare o coordenador (único escritor do catálogo) durante a janela.
2. Troque o jar dos storages **um por vez**, com restart gracioso, e espere `NGRRD_STORAGE_NODE_STARTED`
   e `Replication handlers ready` antes do próximo. Comece pelos de menor `priority`.
3. Deixe o storage de maior afinidade (maior `priority`) **por último**: é ele que pede o handback
   ao voltar. Confirme no log dele `Affinity handback: cutover complete` e, no incumbente,
   `demoted incumbent re-anchored per topic` com os três mapas (`ngrrd.catalog`, `ngrrd.nodes`,
   `ngrrd.geometries`) e `_ngrid-queue-offsets`, sem o marcador de divergência.
4. Compare o conteúdo do catálogo entre os três nós (diff de valores, como na seção da 8.10.1) e só
   então religue o coordenador.

### Retirar a mitigação de `priority`

A mitigação adotada no incidente — deixar o storage reiniciado com `priority` igual ou menor que a
do incumbente para evitar o handback — só pode ser retirada com **todos** os nós na 8.11.2: um
incumbente anterior ainda aceita o REQUEST de um candidato parcial e faz o SET incondicional do
vetor; um candidato anterior ainda conclui o cutover com instalação parcial. Com o cluster inteiro
na 8.11.2, restaure as prioridades originais um nó por vez, com restart gracioso, e confirme o
handback pelos logs acima.

### Marcador `NGRID_HANDBACK_VECTOR_MISMATCH`

Emitido em SEVERE pelo incumbente rebaixado quando uma entrada do `HANDBACK_COMPLETE` difere da
fronteira congelada ou nomeia um tópico fora do vetor congelado (`topic=`, `cutover=`, `frozen=`,
`peer=`; `frozen=<not served>` no segundo caso). Significa que o candidato não instalou o snapshot
deste nó para o tópico — com todos os nós na 8.11.2 não deve ocorrer; aparece só com versões
misturadas. A validação **não repara** a divergência: o novo líder lidera com um estado mais antigo
do tópico e, quando a autocura de seguidor à frente convergir este nó a ele, as operações entre o
rótulo antigo e a fronteira congelada se perdem no tópico. Por isso, ao ver o marcador: pare a
escrita no tópico, verifique as versões dos dois nós, compare o conteúdo entre eles e force o
handback de volta (restart gracioso do novo líder, com o nó que emitiu o marcador servindo o
snapshot) antes de aceitar escrita de novo.

## Checkpoint local e fim do comboio do FLUSH (8.14.0)

### O que muda

- **`FLUSH`/`CHECKPOINT` remotos sem comboio.** O storage node enfileira o checkpoint sob o stripe e
  o lock da série, solta os dois e só então espera o writer. Um `WRITE_BATCH` que cai no mesmo
  stripe, ou escreve na mesma série, deixa de esperar o `fsync` de um checkpoint em curso. Vale com
  ou sem o checkpoint local e não exige configuração. `checkpointLatency` passa a medir o checkpoint
  de ponta a ponta, então o p99 pode subir no painel sem piora real.
- **Checkpoint local (`ngrrd.checkpoint`, opt-in).** O nó faz o checkpoint das séries sujas a cada
  `interval`, sem depender do flush remoto. Desligado por padrão. Referência completa na
  [seção 6.7 da referência técnica](ngrrd-cluster.md#67-checkpoint-local-8140).

```yaml
ngrrd:
  checkpoint:
    enabled: true
    interval: 300s      # default 300s
    maxInFlight: 8      # default min(8, max(2, nCPU))
```

### Com o checkpoint local ligado

- **Desligue o flush periódico remoto no coordinator.** Com o checkpoint local cuidando da
  durabilidade, o `flush()`/`checkpoint()` periódico por série da aplicação (o modo de flush periódico, nas aplicações clientes)
  só gera RPC. Use `flushMode onShutdown`: o `CLOSE` remoto de cada série, no desalojamento do cache
  ou no shutdown do coordinator, já faz checkpoint + close no nó. O commit no modo janela das marcas
  ([seção 5.2](ngrrd-cluster.md#52-marcas-de-escrita-8120)) não depende do flush remoto.
- **Janela de perda.** Com durabilidade `FSYNC`, uma escrita confirmada pelo dono fica durável no próximo ciclo
  local. Com `OS_CACHE`, o ciclo **não** faz `fsync` e não torna a escrita durável: ver
  [o que se perde numa queda](#queda-com-fsync-e-com-os_cache-o-que-se-perde). O próximo ciclo sai,
  tipicamente em até ~1,8 × `interval`: a pausa entre ciclos mais a fração `spreadFraction` do intervalo
  (80% por padrão, desde a 8.15.0 configurável) que o ciclo leva para espalhar os disparos. Uma série ocupada no disparo (`skippedBusy`), um checkpoint que
  falhou ou um ciclo com overrun fica para o ciclo seguinte, e aí a janela passa de ~2,8 × `interval`.
  Um `CLOSE` ou um fechamento por ociosidade antecipa o checkpoint. Escolha o `interval` pela perda
  aceitável num crash abrupto do nó.
- **Falha no checkpoint do `CLOSE`.** O nó só loga a falha (`WARNING`, `closeQuietly`) e responde
  `OK`, e o cliente não recebe o erro. Se a aplicação precisa da confirmação, peça `CHECKPOINT`
  antes do `CLOSE`. Essa confirmação só vale como `fsync` em série `FSYNC`.

### Queda com `FSYNC` e com `OS_CACHE`: o que se perde

A durabilidade de uma série vem do `durability` pedido no `open` do cliente e, sem ele, de
`ngrrd.defaultDurability` no nó (padrão `FSYNC`). No cluster, o `spec.storage.durability` do YAML da
definição não é consultado.

Com `OS_CACHE`, o checkpoint local e o `CHECKPOINT`/`FLUSH` remotos gravam no cache de páginas do
sistema operacional e **não** chamam `fsync`. Continuam fazendo `fsync`: o fechamento do handle
(`CLOSE`, ociosidade, despejo LRU, shutdown do nó) e a imagem instalada no destino de uma migração.

Uma amostra confirmada passa por duas camadas antes de chegar ao disco:

1. **Memória do processo** (inclui a fila do writer e o ponto em consolidação). A série vai para o cache
   do sistema quando uma amostra cruza o passo do arquivo mais fino ou quando passa o checkpoint. O teto é
   o menor entre esse passo e ~1,8 × `interval`.
2. **Cache do sistema.** Sem `fsync`, o kernel começa a gravar a página suja entre ~30 e 35 s depois
   (`dirty_expire_centisecs` 3000 mais `dirty_writeback_centisecs` 500, padrões do Linux). A passada de
   gravação ainda leva o tempo `T` para descer os dados sujos.

A tabela vale para os dois `writeMode` do volume, com checkpoint local ligado. `passo` é o do arquivo
mais fino (em geral o passo-base) e o valor é a idade máxima da amostra que pode se perder:

| Queda | `FSYNC` | `OS_CACHE` |
|---|---|---|
| (a) Só do processo | menor(`passo`, 1,8 × `interval`) | menor(`passo`, 1,8 × `interval`) |
| (b) Da máquina | menor(`passo` + 35 s + `T`, 1,8 × `interval`) | menor(`passo`, 1,8 × `interval`) + 35 s + `T` |

Na queda só do processo, o cache do sistema sobrevive. Na queda da máquina com `FSYNC`, o checkpoint
seguinte força o que o kernel ainda não gravou, e por isso o total não passa de 1,8 × `interval`. Com
`OS_CACHE` não há esse limite: ele depende de `T`.

O `writeMode` não muda a camada do processo nem o momento em que o kernel começa a gravar. Muda `T`, que
tende a ser maior em `mmap` (o padrão), porque uma escrita via mmap pode sujar uma faixa bem maior que os
bytes escritos ([blob volume §10.1](ngrrd-blob-volume.md#101-modo-de-escrita-writemode-8130)). **`T`
não tem limite conhecido sem medição** no disco e na carga do nó.

Exemplo com `interval` de 300 s (o padrão), em que 1,8 × 300 = 540 s:

| `passo` | (a) processo, os dois modos | (b) máquina, `FSYNC` | (b) máquina, `OS_CACHE` |
|---|---|---|---|
| 60 s | menor(60, 540) = 60 s | menor(60 + 35 + `T`, 540) = 95 s + `T`, até 540 s | menor(60, 540) + 35 = 95 s + `T` |
| 300 s | menor(300, 540) = 300 s | menor(300 + 35 + `T`, 540) = 335 s + `T`, até 540 s | menor(300, 540) + 35 = 335 s + `T` |
| 900 s | menor(900, 540) = 540 s | menor(900 + 35 + `T`, 540) = 540 s | menor(900, 540) + 35 = 575 s + `T` |

São tetos. Com uma única amostra por passo, cada amostra já cruza o passo e vai para o cache do sistema
ao ser aplicada; o teto do processo é atingido quando chegam amostras mais frequentes que o passo.

Os valores supõem:

- valores padrão do kernel para a gravação de páginas sujas;
- disco respondendo até o momento da queda;
- série não pulada (`skippedBusy` ou falha) e ciclo sem atraso, senão o termo 1,8 × `interval` passa a
  ~2,8 × `interval`.

Sem `fsync` também não há ordem garantida entre as páginas: depois de uma queda da máquina, a série em
`OS_CACHE` pode ficar com parte das escritas recentes e sem outras anteriores a elas.

**Como conferir.** Em `ngrrd-admin metrics <nó>`, `localCheckpoint.checkpointed` crescendo com
`localCheckpoint.forceMsMax` em 0 é o sinal de checkpoint sem `fsync`. É um indício, não prova: o valor é
em milissegundos truncados (um `fsync` abaixo de 1 ms também aparece como 0) e cobre só os últimos 60 a
120 s (cai a 0 na pausa entre ciclos). Leia durante um ciclo e confirme pela configuração
(`ngrrd.defaultDurability` e o `durability` usado pelos clientes).

### Ordem de deploy

1. Atualize os **storage nodes primeiro**, um por vez, com o checkpoint local ainda desligado. A
   correção do escopo de lock já entra nesse passo. Clientes 8.13.x funcionam sem mudança, porque o
   protocolo não muda.
2. Ligue `ngrrd.checkpoint.enabled: true` nos nós, com restart gracioso de um por vez. Confirme o
   `NGRRD_LOCAL_CHECKPOINT started` no log e, depois do primeiro `interval`, `lcCycles` maior que 0 na
   linha `NGRRD_NODE_STATUS`.
3. Só então mude o coordinator para `flushMode onShutdown`. Na ordem inversa, as séries ficariam sem
   checkpoint periódico até o `CLOSE`.

### Acompanhar

| Métrica (`ngrrd-admin metrics <nodeId>`) | Leitura |
|---|---|
| `localCheckpoint.dirtySeries` | Séries com escrita ainda não coberta por checkpoint. Oscila com a ingestão. Desde a 8.15.0, com o checkpoint local ligado, é um **limite superior atrasado em um ciclo** (tamanho do índice de sujas): uma série limpa só sai na poda seguinte, então o valor não cai a zero entre ciclos. Crescer sem parar indica ciclo que não dá conta. |
| `localCheckpoint.lastCycleMs` / `.lastCycleSeries` | Duração e tamanho do último ciclo. Pela cadência, o normal é ~`spreadFraction` (80% por padrão) do `interval`. Desde a 8.15.0, `lastCycleSeries` conta **candidatas** (sujas e limpas ainda no índice); `localCheckpoint.lastCycleStarted` traz quantos checkpoints o ciclo de fato enfileirou. |
| `localCheckpoint.overruns` | Ciclos mais longos que o `interval`, cada um com `NGRRD_LOCAL_CHECKPOINT_OVERRUN` em `WARNING`. Aumente `maxInFlight` se o disco tiver folga, ou o `interval`. |
| `localCheckpoint.skippedBusy` | Séries puladas porque o lock estava ocupado (escrita ou leitura em curso). Voltam no ciclo seguinte. Um valor alto e constante para as mesmas séries merece investigação. |
| `localCheckpoint.failures` | Checkpoints que falharam. A série segue suja e entra no próximo ciclo. O log de `WARNING` sai no máximo uma vez por minuto. |

### Rollback

Volte o coordinator para o flush periódico **antes** de desligar o checkpoint local ou de voltar o
jar dos nós. O formato em disco não muda.

## Atualização para 8.15.0

A 8.15.0 reúne a liberação de séries entre clientes (`release`), um pool dedicado para o `fsync` do
checkpoint, o crescimento do shard sem *probing*, o TTL de ociosidade por série e métricas novas para
enxergar fill, `NOT_OPEN`, exclusões e latência. Referência técnica em
[`ngrrd-cluster.md`](ngrrd-cluster.md) (seções 5.3, 6.3, 6.5, 6.7 e 10) e em
[`ngrrd-blob-volume.md`](ngrrd-blob-volume.md) (seções 8, 10.0 e 11).

### O que muda

- **`release` no cliente** (API nova, por chamada, sem chave de YAML): entrega de séries entre
  clientes. Quem não chama `release` não percebe diferença, a não ser pela correção do vazamento de rotas
  de escrita (`routes`/`routesRemoved`) e pelo interning de definições (`internedDefinitions`), que não
  têm botão.
- **TTL de ociosidade por série (muda o comportamento por padrão).** `ngrrd.handleIdleTtlStepFactor`
  (padrão `2`) estende o TTL de uma série para `max(handleIdleTtl, 2 × baseStepSec)`. Séries de passo
  longo (ex.: 900 s com TTL de 15 min) deixam de ser fechadas e reabertas a cada passo e **deixam de ganhar
  o checkpoint incidental do fechamento por ociosidade**. Se a durabilidade delas dependia disso, ligue o
  checkpoint local. Em `OS_CACHE` isso não basta, porque o checkpoint local não faz `fsync` e o fechamento faz
  ([o que se perde numa queda](#queda-com-fsync-e-com-os_cache-o-que-se-perde)). `0` restaura o TTL global.
- **Crescimento de shard sem *probing*.** A série sempre vai para o shard calculado pelo hash; o shard
  cresce em passos de `segmentBytes`. Nada muda em disco. O tempo de cada crescimento é medido
  (`volume.shardGrow*`).
- **Pool de force do checkpoint (opt-in).** `ngrrd.checkpoint.threads` tira o `fsync` da fila do writer.
- **Recuperação de exclusões** com índice de pendentes e backoff (menos carga no líder e fim da
  inflação de `seriesDelete.ERROR`). O reenvio do participante é limitado por geração, e as entradas
  `FINISHED` já resolvidas não leem o catálogo a cada ciclo (reconferência a cada ~10 a 12 min).
- **Writer abandonado.** Um force preso no fechamento passa a ser tratado como abandono controlado em
  vez de travar o fechamento: a espera pelo checkpoint prévio e o `close()` do writer têm 20 s cada (pior
  caso ~40 s por série presa), ver abaixo.

### Chaves e padrões

| Chave (YAML do storage node) | Tipo / faixa | Padrão | Efeito do padrão |
|---|---|---|---|
| `ngrrd.checkpoint.threads` | inteiro `>= 0` | `0` | force inline no writer, como na 8.14 |
| `ngrrd.checkpoint.spreadFraction` | número em `(0, 1]` | `0.8` | igual à constante de antes (80% do `interval`) |
| `ngrrd.handleIdleTtlStepFactor` | inteiro `>= 0` | `2` | **muda** para séries com `baseStepSec > handleIdleTtl / 2`; `0` = TTL global |

```yaml
ngrrd:
  handleIdleTtlStepFactor: 2     # 0 volta ao TTL global
  checkpoint:
    enabled: true
    interval: 300s
    maxInFlight: 8
    threads: 2                   # 0 = force inline (padrão)
    spreadFraction: 0.8
```

Valor inválido falha a subida do nó com o nome da chave. O `ReleaseOptions` do cliente
(`checkpoint=false`, `closeOnNode=false`, `timeout=closeTimeout`, `maxConcurrentPerNode=32`) é por
chamada. Nenhuma chave nova no YAML do cliente.

### Ordem de deploy

A atualização é compatível nos dois sentidos: os campos novos de métrica são aditivos (o cliente 8.14.2
ignora os campos que não conhece; um nó 8.14.2 devolve os novos zerados ou ausentes), nada muda em
disco e não há comando novo no protocolo. O `release` usa os `CHECKPOINT`/`CLOSE` que já existem.

1. **Storage nodes, um por vez** (rolling), com os padrões. Confira `openHandles` contra
   `maxOpenHandles` antes: o TTL estendido deixa mais handles abertos.
2. **Clientes** depois. É a ordem de menor ruído de métrica, não uma exigência.
3. Só então, se for o caso, ligue `ngrrd.checkpoint.threads` (um nó por vez, com restart gracioso) e
   passe os consumidores a usar `release`.

### Como ler as métricas novas

| Sinal | Como ler |
|---|---|
| `fillDeclared=` no `NGRRD_NODE_STATUS` e `blobStats.fillOfDeclaredCapacity` | `(live + reservado) / capacidade declarada`: a mesma conta da recusa de criação. Pode passar de 1,0 se `capacityBytes` foi reduzido com dados no volume. **`0` significa capacidade desconhecida**, não volume vazio. Alerte sobre este valor, **não** sobre `maxFillRatio` (dente de serra: cai a cada crescimento de shard). |
| `NGRRD_VOLUME_FILL level=WARN\|CRITICAL\|REFUSING` | Faixas 80/90/95%, emitidas só na mudança (`WARNING` ao subir, `INFO level=NORMAL` na volta, com histerese de 1 ponto). A 95% a criação de séries novas passa a ser recusada. Os limiares não são configuráveis. Ação: aumente a capacidade ou redistribua séries antes de `REFUSING`. |
| `volume.shardGrows` / `volume.shardGrowMsMax` / `volume.shardGrowMsLast` | Crescimentos de shard e o tempo que cada um **bloqueou todas as criações** do volume (ms truncados). Um máximo de segundos indica disco lento no `setLength`/`fsync`; considere `initialShardCapacityBytes` maior para crescer menos vezes. |
| `notOpen.restart` | `NOT_OPEN` porque a definição é desconhecida neste processo: reinício do nó ou série nunca aberta ali. Sobe depois de um restart até os clientes reabrirem as séries. |
| `notOpen.clientClosed` | `CLOSE` explícito de um cliente. O `release` com `closeOnNode=true` conta aqui; o padrão (`false`) evita isso. |
| `notOpen.migrated` / `notOpen.frozen` | Série recém-migrada para o nó e série congelada pela migração em curso. Esperado durante rebalance. |
| `notOpen.reopenFailed` | A definição era conhecida mas a reabertura falhou. **É o que merece investigação** (disco, quarentena, objeto sumido). Também conta o `NOT_OPEN` transitório de uma reabertura recusada com a troca de definição ainda em commit: o cliente refaz o `OPEN` de forma transparente e registra um `WARN` com limite de frequência. |
| `handles.idleClosed` / `handles.evicted` / `handles.selfHealed` | Churn de handles. Fechar por ociosidade ou despejar **não** gera `NOT_OPEN`; o custo de um TTL curto aparece aqui (fechar, reabrir pela autocura). `evicted` alto indica `maxOpenHandles` pequeno. |
| `handles.idleTtlExtended` | Entradas abertas com TTL maior que o global (efeito do `handleIdleTtlStepFactor`). |
| `handles.writerAbandoned` e `NGRRD_WRITER_ABANDONED` | Writers abandonados com force preso. Qualquer valor acima de 0 é incidente de disco: ver abaixo. |
| `handles.abandonedCheckpointRejected` | `CHECKPOINT`/`FLUSH` remotos recusados por serem o primeiro da série depois de um abandono (no cliente, `REMOTE_ERROR`, sem retentativa). No máximo um por abandono; vale 0 sem `handles.writerAbandoned`. |
| `seriesDelete.requests.<STATUS>` | Respostas devolvidas a pedidos de exclusão de **clientes**. |
| `seriesDelete.completed` / `.cancelled` | Exclusões concluídas e reservas canceladas, uma por operação. |
| `seriesDelete.attemptFailed.{NO_LEADER,TIMEOUT,PARTICIPANT,STALE,OTHER}` | Tentativas que falharam, por causa. Cresce com líder instável (`NO_LEADER`), rede ou nó lento (`TIMEOUT`) ou nó participante recusando (`PARTICIPANT`). |
| `seriesDelete.recoveryAttempts` / `seriesDelete.pending` | Reenvios feitos pela recuperação e exclusões pendentes agora. `pending` sempre > 0 por minutos indica exclusão presa; o líder emite `NGRRD_DELETE_PENDING count=... oldestOperationId=...`. |
| `seriesDelete.<STATUS>` (sem prefixo) | **Obsoleto** (sai na 9.0): conta tentativas, inclusive as da recuperação. Migre alertas para as chaves acima. |
| `rpcLatencyByCommand` / `recentMaxMicros` | No cliente, latência por comando. `recentMaxMicros` é o máximo dos últimos 60 a 120 s; use-o para pico recente e o `maxMicros` só como histórico desde a subida. O `rpcLatency` agregado é obsoleto. |
| `routes` / `routesRemoved` / `internedDefinitions` | No cliente, rotas de escrita ativas, rotas removidas por ociosidade e definições YAML internadas. `routes` deve acompanhar o número de séries com handle gravável aberto; se cresce sem parar com séries rotativas, há handle sem `close`/`release`. |

### Guia de `ngrrd.checkpoint.threads`

- **Quando ligar:** discos em que o `fsync` do checkpoint é lento e segura a fila do writer, e o
  `ngrrd-writer-pool` inteiro por tabela. Sintomas: `localCheckpoint.forceMsP99`/`.queueWaitMsP99`
  altos, ou `WRITE_BATCH` e checkpoints remotos com latência alta em horários de checkpoint.
  `lcQwP99=` e `lcForceP99=` no `NGRRD_NODE_STATUS` mostram os dois.
- **Valor inicial:** `2` a `4`. O pool é fixo e de fila sem limite (a entrada já é limitada por
  `maxInFlight` e pela concorrência de RPC); mais threads só ajudam se o dispositivo aguenta
  `fsync`s em paralelo. Aumente se `queueWaitMsP99` seguir alto com o disco ocioso; reduza se o
  `forceMsP99` subir junto com as threads (o disco é o gargalo).
- **Como ler:** `queueWaitMs*` é o tempo do enfileiramento até o início do force (fila FIFO da série,
  pool de writers, materialização e fila do pool de force) e `forceMs*` é a duração do force. Valores
  em **ms truncados**: abaixo de 1 ms aparece `0`. Os `*Max` são o **máximo recente** (60 a 120 s).
  `coalesced` conta checkpoints sem amostra nova, que não fizeram force.
- **Vale com ou sem `ngrrd.checkpoint.enabled`**: o pool também atende o `CHECKPOINT`/`FLUSH` remoto e a
  migração. Medem só o checkpoint **local** as métricas `localCheckpoint.*` acima; o checkpoint remoto
  continua em `checkpointLatency`.
- **Encerramento:** o pool é parado depois do fechamento do registry. Se forces em voo não terminarem
  em 5 s, o nó registra `NGRRD_CHECKPOINT_FORCE_POOL ... dropped=N`.
- **Antes de ligar:** o padrão `0` preserva a 8.14. Ligue num nó, compare `forceMsP99`, a latência
  de `WRITE_BATCH` e o `lcCycles`, e só então estenda.

### Writer abandonado (force preso)

Se o `fsync` de uma série não terminar durante o fechamento do handle (disco travado, NFS preso), o
writer **não** espera para sempre. O fechamento do registry (ociosidade, despejo, migração, `CLOSE`
remoto, shutdown) espera o checkpoint prévio por no máximo 20 s e segue para o `close()` do writer, que
tem teto próprio de 20 s: **pior caso ~40 s por série presa**, com o lock da série tomado (operações da
mesma série esperam). Depois disso o writer é abandonado sem o checkpoint final. O nó registra `SEVERE`
com `NGRRD_WRITER_ABANDONED seriesKey=...`, incrementa `handles.writerAbandoned`, remove a série do
registry e a **reabre do disco** no próximo acesso.

- **Perda possível:** amostras confirmadas desde o último checkpoint concluído daquela série.
- **Durabilidade não é confirmada em falso:** o **primeiro `CHECKPOINT`/`FLUSH` remoto** da série depois
  do abandono é **recusado** (status `ERROR` no nó; no cliente, `REMOTE_ERROR`, **sem retentativa**) e
  conta em `handles.abandonedCheckpointRejected`; o seguinte volta ao normal. A marca sai no primeiro
  `CHECKPOINT`/`FLUSH`, na exclusão da série ou por despejo do LRU (65.536 chaves) e sobrevive a `CLOSE` e
  à reabertura. O cliente deve tratar a falha como checkpoint não confirmado e reenviar o que ainda não
  tiver como perdido.
- **Logs de falha de fechamento.** Falhas comuns (que não são abandono) saem em `WARNING` agrupado nas
  varreduras do registry (ociosidade, despejo, `close()`): no máximo um a cada 10 s, com a contagem de
  suprimidas; em `discard` e migração o `WARNING` é direto. Uma série cujo fechamento falhou só é
  tentada de novo pelas varreduras depois de 60 s.
- **Migração.** O checkpoint de corte e o snapshot da cópia online também têm prazo de 20 s; estourado, a
  migração falha e é refeita depois.
- **Ação:** investigue o dispositivo (`iostat`, `dmesg`, montagem de rede). Qualquer abandono é incidente.
  As escritas depois dele seguem o fluxo normal.

### Entrega de séries entre clientes (`release`)

Resumo operacional (protocolo completo na [seção 5.3](ngrrd-cluster.md#53-liberação-de-séries-e-entrega-entre-clientes-8150)):

- No callback de revogação de uma partição, **pare de escrever**, chame `release(séries).join()` e só
  confirme o offset se `allReleased()`.
- O `timeout` do `release` precisa ser **menor** que o prazo do grupo para o callback.
- O padrão não faz checkpoint (ACK do dono, sem fsync) nem manda `CLOSE`. Com `checkpoint: true` a
  garantia é fsync no dono, ao custo de uma RPC por série (só em série `FSYNC`: em `OS_CACHE` o checkpoint
  não faz `fsync`). O `ngrrd.checkpoint` limita a janela de perda do padrão **só se estiver ligado no nó** (vem
  desligado); em `OS_CACHE`, ver [o que se perde numa queda](#queda-com-fsync-e-com-os_cache-o-que-se-perde).
- Marcas criadas depois do início do release não colhem as falhas da série liberada; só uma marca aberta
  antes pode tê-las colhido, e então elas não aparecem no `ReleaseResult`. Se outro handle gravável do
  mesmo cliente segura a rota da série, o release só drena (não a aposenta nem fecha o handle alheio).
- `CHECKPOINT_FAILED` com `errorCode` `CLOSED` significa checkpoint **não executado** (sem handle gravável
  deste release): não confirme o progresso.
- `maxConcurrentPerNode` vale por chamada de `release`; a espera pelo lock de abertura de um `open()`
  concorrente da mesma chave fica fora do `timeout`.
- **Limite:** sem cerca contra "zumbi" até a 8.16: um cliente que estourou o prazo e segue escrevendo
  depois da reatribuição disputa a série (vale o último escritor).

### Rollback

- **Nó:** os padrões preservam a 8.14, exceto o TTL. Para voltar a ele sem trocar o jar:
  `ngrrd.handleIdleTtlStepFactor: 0` (TTL global), `ngrrd.checkpoint.threads: 0` (force inline) e
  `spreadFraction: 0.8`. Voltar ao jar 8.14.2 também é seguro: o formato em disco não muda. Um nó 8.16
  volta para a 8.15 com segurança, porque o journal de lifecycle ignora os campos que a 8.16 acrescenta.
- **Cliente:** voltar ao jar 8.14.2. Quem já chama `release` precisa voltar ao `close()` por handle
  e ao `flush`/`checkpoint` por série; as métricas novas desaparecem do snapshot.
- Alertas baseados em `seriesDelete.<STATUS>` ou em `rpcLatency` continuam funcionando na 8.15.x e
  precisam migrar antes da 9.0.

## Atualização para 8.16.0

A 8.16.0 reúne a reabertura das séries pelo próprio nó depois de um restart (definição persistida), a cerca
por escritor (`FENCED`) com época fornecida pela lib (`acquireWriterEpoch`), a manutenção de nó, o buffer por
amostras, bytes ou tempo com a política `SPILL`, a custódia durável da migração (marca "cedida") e, no NGrid, o
hold de tópico contra um líder que não tem o tópico. Referência técnica em [`ngrrd-cluster.md`](ngrrd-cluster.md)
(seções 10, 11 e 13) e, para o NGrid, em [`arquitetura.md`](../ngrid/arquitetura.md#tópico-segurado-contra-um-líder-sem-o-tópico-8160).

### Mudanças de operação (leia antes do deploy)

- **`forget-node` de um nó parado num cluster que nunca rodou `writer-epoch-init` passa a exigir
  `--assume-uninitialized`.** Todo cluster vindo da 8.15 está nessa situação até alguém rodar o `init`. Sem a
  flag, o líder recusa e explica as duas saídas (ver [Registrador de época](#registrador-de-época-do-escritor)).
- **`forget-node` de um votante do registrador decide com a maioria da configuração.** Se a leitura do
  registrador fica sem resposta, o líder recusa e **não** remove o nó do catálogo (antes removia).
- **Rollback só para a 8.15.** Todo registro do journal da 8.16 leva o carimbo `w`; a 8.15 o ignora, as versões
  anteriores rejeitam campo desconhecido. Quem está abaixo da 8.15 atualiza **primeiro para a 8.15** e só depois
  para a 8.16.
- **`CLOSE` não revoga mais a reabertura automática** da série no nó.
- **Um nó em manutenção não recebe séries novas nem entra no rebalanceamento**, e `drain` num nó em manutenção é
  recusado até o `maintenance <nó> --off`.

### Pré-requisitos

1. **Todos os storage nodes e clientes na 8.15.x.** Abaixo dela, passe pela 8.15 primeiro.
2. **Nenhum nó sem tópico do NGrid.** Antes de começar, procure nó com lag de replicação que não baixa (alerta
   `HIGH_REPLICATION_LAG` do NGrid, ou `CAT_LAG` no `ngrrd-admin status` que não volta a valores pequenos). Um nó
   assim pode não ter recebido um tópico inteiro (`map:ngrrd.catalog` ou `map:ngrrd.nodes`). Na 8.16 ele ainda pode
   ser eleito (a guarda que o vetaria não entrou nesta versão), e o que a 8.16 faz é segurar os outros em hold.
   Reinstale a réplica dele antes do rolling ([bootstrap limpo](#reinstalar-a-réplica-de-um-storage-bootstrap-limpo)).
   Este passo é **obrigatório**, não precaução.
3. **Clientes preparados para a parada de cada nó:** `bufferFullPolicy: SPILL` com `dataDir` explícito, ou um
   buffer por tempo que cubra a parada; e `client.maintenanceTimeout` (padrão `15m`) maior que o restart esperado.
   Não reinicie um cliente com amostras no spill sem poder reenviá-las: o spill não sobrevive ao reinício do cliente
   (ver "O spill não sobrevive ao reinício do cliente", adiante).
   Esses ajustes só valem depois que os clientes estão na 8.16; no primeiro rolling, com clientes 8.15, o
   comportamento na parada é o da 8.15.

### Ordem do rolling

A proteção do hold de tópico (seção [Hold de tópico do NGrid](#hold-de-tópico-do-ngrid-runbook)) age no nó que
**tem** o tópico e só existe nos nós já na 8.16. Por isso a ordem importa:

1. Os nós com **menor chance de liderar** primeiro (menor `node.priority`; com prioridade igual, desempata o
   `NodeId` em ordem de string).
2. Depois os demais seguidores.
3. O nó de **maior afinidade** só depois de todos os outros seguidores: a volta dele dispara o handback, e a
   essa altura as guardas já estão nos demais. Enquanto ele for 8.15 e o líder não tiver um tópico, o handback
   ainda zera o tópico nele. Para evitar o handback na volta, suba-o com `node.priority` menor e restaure o valor
   numa troca planejada.
4. O **líder corrente por último**, com parada graciosa. Antes, confira que o sucessor tem `CAT_LAG 0` e não está
   em bootstrap.

Por nó, um de cada vez: pare o processo (`SIGTERM`), troque o jar, suba de novo e espere
`NGRRD_STORAGE_NODE_STARTED`.

#### Espere a devolução da liderança

Com `affinityHandbackMode` ligado (o padrão nos storage nodes), o nó de maior afinidade pede a liderança de volta
assim que sobe. O líder interino congela a escrita do NGrid (catálogo e demais mapas) enquanto o preferido instala a
cópia; com catálogo grande isso leva minutos. **Não pare nem reinicie outro nó nesse intervalo.** Até a 8.15, se o
interino perdesse a liderança e fosse reeleito durante a cópia, o preferido assumia com o estado antigo e as escritas
confirmadas nesse meio-tempo podiam se perder. A 8.16 desfaz a devolução nesse caso, mas a proteção completa exige os
dois nós na 8.16.

Depois de subir o nó de maior afinidade, siga para o próximo só quando aparecer, no líder interino:

```
Affinity handback: candidate <nó> completed cutover at <W> (epoch <N>); demoting
```

Essa linha não sai quando o interino desce pelo heartbeat do novo líder, antes de o aviso de conclusão chegar. No lugar
dela aparece, no interino, `Affinity handback: demoted incumbent re-anchored per topic {...}`, sem `aborted` antes.

E, no nó que voltou, `Affinity handback: cutover complete at <W>`; e quando os seguidores estiverem em dia (`CAT_LAG`
pequeno e `ngridBootstrapPending=0`). A ordem dos nós continua a da lista acima.

Se quem concede a devolução ainda é um nó 8.15 (a linha `granting handover to` no log dele), a proteção é parcial: não
reinicie **nenhum** nó, nem ele, até a devolução terminar (linha acima) ou ser abortada (`Affinity handback aborted by
peer`, ou `aborting and retaining leadership`).

Se aparecer `Affinity handback aborted by peer ...: incumbent lost leadership` ou `NGRID_HANDBACK_GRANT_EXPIRED` no nó
que voltou, a devolução foi desfeita: ele não assumiu com cópia velha, segue como seguidor e pede de novo em 60 s.
Espere as linhas acima antes de seguir. O aviso repetido a cada tentativa indica que o interino perde a liderança
durante a cópia: siga o runbook [Líder instável](../runbooks/unstable_leader.md).

Essa conferência só olha para quem concedeu. Um terceiro nó, de prioridade maior, que estava parado e acorda no meio da
devolução é contido por outra regra, descrita a seguir, e só quando ele está na 8.16. Um nó 8.15 nessa situação se
elege, e a devolução conclui e apaga o que ele confirmou.

##### Devolução que não cabe no prazo

Cada tentativa de devolução congela a escrita e começa do zero. Se ela não termina a tempo, o interino volta a servir,
nada confirmado se perde, e ele registra uma destas linhas:

```
NGRID_HANDBACK_DEADLINE_MISSED candidate=<nó> consecutive=<n> spentMs=... nextAttemptInMs=... reason=copy <prazo> served={...} notFullyServed=[...]: ...
NGRID_HANDBACK_DEADLINE_MISSED candidate=<nó> consecutive=<n> spentMs=... nextAttemptInMs=... reason=copy-not-started <prazo>: ...
NGRID_HANDBACK_DEADLINE_MISSED candidate=<nó> consecutive=<n> spentMs=... nextAttemptInMs=... reason=local-applies <prazo> pendingByTopic={...}: ...
NGRID_HANDBACK_DEADLINE_MISSED candidate=<nó> consecutive=<n> spentMs=... nextAttemptInMs=... reason=preparation <prazo>: ...
```

- A espera até aceitar outro pedido **do mesmo nó** dobra a cada estouro seguido: 60 s, 2 min, 4 min, até 1 hora. O nó
  preferido termina a cópia como seguidor, com a escrita já liberada, e depois volta a pedir a cada 60 s; a recusa
  (`handback cooling down`) não congela a escrita nem refaz a cópia.
- Uma cópia que recomeça dentro da devolução continua sendo a mesma tentativa, com o mesmo prazo, e conta um estouro só.
- Só o estouro do prazo conta. As outras causas de aborto mantêm a espera de 60 s.
- A contagem volta ao início quando uma devolução conclui, quando o interino perde a liderança ou é reiniciado, e
  quando outro nó recebe a devolução. Ela fica só na memória do interino: reiniciar o nó preferido não a zera.
- A partir do terceiro estouro seguido a linha sai como `SEVERE`.
- `<prazo>` é o que venceu: `handoverMaxDurationMs=...` (o do interino), `grantDeadlineMs=...` (o de esvaziar a fila de
  aplicação antes de conceder) ou `candidateDeadline=...`, quando quem desistiu foi o nó preferido. Ele não diz qual dos
  prazos dele venceu: antes da concessão só pode ser o do pedido; depois dela, a linha cita os dois possíveis.
- `reason=copy`: a cópia não coube no prazo. Aumente o prazo da devolução (`ngrrd.handback.timeout`) em **todos** os
  nós, ou baixe a prioridade do nó que não consegue recebê-la. `served` mostra quantos blocos de cada tópico saíram, e
  `notFullyServed`, os tópicos que não terminaram. `notFullyServed=[]` quer dizer que o último bloco já tinha saído e o
  nó preferido ainda gravava a cópia: olhe o disco dele. Os números são os da última volta da cópia. Antes de aumentar o
  prazo, confira no log do nó preferido se ela recomeçou: `stuck without a chunk` (resposta perdida, 15 s sem receber
  nada), `Failed to install snapshot chunk` ou `Cannot schedule snapshot chunk`. Nesses casos corrija a causa; um prazo
  maior só alonga a pausa.
- `reason=copy-not-started`: a devolução foi concedida, mas nenhum bloco da cópia tinha sido servido. Ou o interino demorou
  a capturar o primeiro bloco, ou a concessão ou o pedido de cópia se perdeu ou atrasou. Olhe a carga e o disco do
  interino, a rede entre os dois e o log do nó preferido. Aumentar o prazo não é o primeiro passo.
- `reason=preparation`: o interino ainda preparava a devolução. Em geral é a aplicação demorando em
  `HandoverListener.onHandoverPrepare`.
- `reason=local-applies`: antes de conceder, o interino precisa terminar de aplicar as escritas que já aceitou, e não
  terminou. Aumentar o prazo da devolução **não** resolve. `pendingByTopic` mostra em que tópicos e quantas operações
  faltavam: reduza a escrita neles, ou corrija o disco ou o handler lento do interino.

##### Líder que ficou parado

Um nó parado por mais que o prazo de heartbeat (processo parado, pausa longa de GC, máquina sem CPU) registra ao acordar
as linhas abaixo. A segunda só sai se ele pode liderar e há outro votante elegível configurado.

```
NGRID_NODE_WAS_PAUSED node=<nó> pausedMs=... heartbeatTimeoutMs=... leader=...
NGRID_SELF_ELECTION_HELD node=<nó> heldMs=...: ...
```

- Se era o líder, desce antes de anunciar qualquer coisa e recusa escritas; o cliente as repete no líder em vigor. A
  exceção depende do caminho. A escrita local de um `DistributedMap` no próprio líder lança
  `IllegalStateException("Leader lease expired, cannot accept writes")`; uma fila no próprio líder lança
  `LeaseExpiredException`, que **não** é uma `IllegalStateException`. Quem escreve a partir de outro nó recebe
  `IllegalStateException` com a mensagem da recusa, depois das retentativas da biblioteca.
- Uma escrita que estava em andamento durante a parada falha quando o nó volta, mas pode ter sido aplicada. Repetir um
  `offer` nesse caso pode duplicar o item, como já acontecia em qualquer perda de liderança com escrita em andamento.
- Uma resposta que chega ao cliente logo depois de o nó acordar não quer dizer que ele voltou a aceitar escritas. A
  escrita foi concluída antes da parada e só a resposta ficou presa no processo. Como em qualquer queda do líder, o que
  ele concluiu pouco antes de parar e não chegou a replicar se perde.
- Ele não se elege pelos dois heartbeats seguintes. Se outro nó assumiu, passa a segui-lo e pede a devolução. Se
  ninguém assumiu, volta a liderar no fim da espera.
- O nó único e o par que está sozinho também descem numa parada longa. O nó único volta em até um heartbeat; o par, que
  tem outro votante configurado, espera os dois.
- O que conta é o batimento periódico, e ele roda na thread do coordenador. Um líder saudável com essa thread presa por
  mais que o prazo de heartbeat, por exemplo num ouvinte de liderança que demora, também desce quando ela se solta. Antes
  o que decidia era o lease.
- **Cluster misto.** A proteção vale para o nó que acorda, então só existe nos nós que já estão na 8.16. Durante o
  rolling, um líder 8.15 que pare e volte ainda se reelege por cima do substituto.
- `NGRID_NODE_WAS_PAUSED` repetido no mesmo nó pede investigação da máquina (memória, CPU, migração de VM, GC). Se ele
  é o preferido, cada parada longa termina numa devolução, com a escrita congelada durante a cópia: baixe a prioridade
  dele até resolver.

##### Escrita recusada no instante da promoção

Um nó que assume a liderança já se diz líder cerca de 1 ms antes de a replicação dele ser avisada. O que acontece com uma
escrita feita no próprio nó, ou que chega a ele, nesse instante:

- **Na 8.15.0** ela era aceita e confirmada.
- **Na 8.16** ela é aceita se receber a posição antes do aviso. Se o aviso chega enquanto ela espera a vez, é recusada com
  `LeaseExpiredException("Leadership or its lease was lost while the write was being accepted, ...")`. Nada foi gravado:
  pode repetir sem risco de duplicar.

Medido em 150 promoções por caso, num coordenador com pares simulados e o tópico ainda sem op-log, o que tende a
alongar a espera: com um só escritor, a recusa aparece em cerca de 3% das promoções; com 4 ou 8 escritores ao mesmo tempo,
em quase todas, em média 3 a 4 escritas por promoção. Na 8.15.0 não apareceu nenhuma.

Logo depois do aviso, o nó recusa com `LeaderSyncingException` até aplicar o que já tinha recebido do líder anterior. Isso
acontece em quase toda promoção e já era assim na 8.15.0. Quem escreve no próprio líder deve tratar as duas exceções do
mesmo jeito: esperar um pouco e repetir. Quem escreve a partir de outro nó já conta com as retentativas da biblioteca.

**Reverter estas correções.** A da retomada pode ser revertida sozinha: volta a reeleição em milissegundos do líder que
parou e, com ela, a perda do que o substituto confirmou. A da devolução vencida (`NGRID_HANDBACK_GRANT_EXPIRED`) não deve
ser revertida sozinha: com a retomada no lugar, toda parada longa do nó preferido termina em devolução, e uma concessão
vencida voltaria a ser aceita. Reverta antes a retomada, ou desligue `affinityHandbackMode`.

- **Manutenção no rolling.** `maintenance` é atendido pelo **líder** e exige dele a capacidade `node.maintenance`;
  o efeito no cliente (retenção sem `WARNING` e prazo estendido) só existe em cliente 8.16. Neste rolling, com o
  líder e os clientes ainda na 8.15, o comando falha com `UNSUPPORTED_BY_NODE` e a parada de cada nó se comporta
  como na 8.15 (as séries do nó ficam indisponíveis e os clientes retentam). A partir da 8.16, nas próximas
  atualizações, envolva cada parada assim:

  ```bash
  ngrrd_admin maintenance storage-2 --reason "upgrade"   # status: STATE ... (MAINTENANCE)
  # pare, atualize, suba e espere NGRRD_STORAGE_NODE_STARTED
  ngrrd_admin maintenance storage-2 --off                # use --off, não activate: activate cancela um drain
  ```

- Entre um nó e outro, espere o nó assentar: `notOpen.restart` do nó para de crescer, `CAT_LAG` pequeno e
  `ngridHeld=0`/`ngridBootstrapPending=0` no `NGRRD_NODE_STATUS`; com clientes 8.16, também `spillSamples` do nó em
  `bufferByNode` de volta a `0`.
- **Última tempestade de `NOT_OPEN`.** O restart que leva o nó para a 8.16 ainda gera uma rodada de reaberturas
  pelos clientes, porque o journal da 8.15 não tem os vínculos de definição. A partir do restart seguinte,
  `notOpen.restart` tende a zero: o nó reabre as séries sozinho depois de confirmar o dono no líder.
  `client.reopenParallelism` (padrão `4`) acelera essa rodada.
- Com um nó 8.15 ainda no cluster, o risco antigo continua nele: ele ainda instala o snapshot vazio de um líder
  sem o tópico e, se liderar, não tem as guardas.

Depois de todos os nós:

1. **Clientes**, um a um ou por grupo. Ative `WriterOptions` e `acquireWriterEpoch` só com todos os nós
   anunciando `write.fencing` e `writer.epoch.acquire`, e com o registrador formado (próximo item).
2. **Registrador de época** (só se for usar `acquireWriterEpoch`): `writer-epoch-init --expect <todos os
   storages>` uma vez, com todos alcançáveis. Ver a [seção](#registrador-de-época-do-escritor).

Sequência completa:

![Rolling upgrade para a 8.16.0](https://uml.nishisan.dev/proxy?src=https://raw.githubusercontent.com/nishisan-dev/nishi-utils/main/doc/oss/diagrams/rolling_upgrade_sequence.puml)

### Rollback

- **Nó 8.16 → 8.15:** só subir a 8.15. A 8.15 lê o journal com os campos novos ignorados e não toca
  `definitions/`, `writer-epoch.state` nem `custody-fences.wal`. Abaixo da 8.15 o rollback **não é suportado**:
  os leitores anteriores rejeitam o carimbo `w`.
- **O que não atravessa o rollback:**
  - **Época de escritor.** A 8.15 regrava as entradas que toca sem o epoch. Na volta à 8.16, essas séries recomeçam
    o epoch em 0. **Suba o epoch de todos os escritores no próximo assign** (com `acquireWriterEpoch`, isso já
    acontece a cada assign).
  - **Vínculo de definição.** As séries regravadas pela 8.15 voltam a precisar de um `OPEN` do cliente, uma vez.
  - **Custódia da migração.** Na volta à 8.16, um registro gravado pela 8.15 depois de um registro carimbado (ou um
    journal compactado pela 8.15) invalida a custódia do nó inteiro (`NGRRD_CUSTODY_INVALIDATED
    motivo=foreignWriter`); uma marca cuja imagem a 8.15 alterou fica `AMBIGUOUS` até o admin.
- **Cliente 8.16 → 8.15:** voltar o jar. Quem usa `WriterOptions` precisa antes parar de passá-lo (um cliente 8.15
  não manda epoch e, contra série cercada, recebe `ERROR` com a mensagem `FENCED`).

### Registrador de época do escritor

`acquireWriterEpoch(scope)` devolve uma época monotônica e durável para o cliente cercar o escritor anterior. Ela
vem de um registrador próprio, gravado em cada storage node em `<volume.dir>/<volume.name>/writer-epoch.state`, com
a configuração de votantes guardada no próprio registrador (o catálogo só espelha a marca `writerEpochVoterSince`).
Não há formação nem admissão automáticas: o operador forma e muda a configuração por comando, sempre pelo líder.

| Comando | Quando |
|---|---|
| `writer-epoch-init --expect <n1,n2,..> [--absent <x,y>]` | Primeira formação, ou depois de um `reset`. `--expect` lista os votantes; `--absent` lista nós do catálogo **parados para sempre**. |
| `writer-epoch-admit <nó> [--force]` | Nó novo, ou membro que voltou com o arquivo recriado (encarnação nova). Um por vez. `--force` só dispensa a checagem de que os membros estão alcançáveis; não dispensa a maioria. |
| `writer-epoch-reset --expect <n1,..>` | Apaga o registrador desses nós para um novo `init` (o teto é preservado; a encarnação muda). |
| `forget-node <nó> [--assume-uninitialized]` | Tira um nó parado do catálogo e, se ele for votante, da configuração (decidido com a maioria). |

A saída de sucesso é `<comando> OK: <ação> pelo líder <id>`, com `LINHAGEM`, `MV` e `VOTANTES`. Um aviso sai em
`stderr` com código `0`. Qualquer recusa sai como `erro (<código>): <motivo>` e código `1`, e o motivo já traz o
comando de saída.

**Regras do operador (a segurança da cerca depende delas):**

- **O1, formação.** `init` só na primeira formação ou depois de um `reset`. No `init`, todo storage node que tenha
  registrador de alguma linhagem está alcançável **ou parado para sempre** (e então em `--absent`, ou resetado antes
  de voltar). Isso inclui nó fora do catálogo e fora da malha: se ele estiver vivo, a regra foi violada, e nada no
  protocolo cobre um quórum misto com ele. Dois `init` concorrentes só com `--expect` que se intersectam. O `init`
  recusa sozinho o que consegue detectar (nó inalcançável fora de `--absent`, nó em `--absent` alcançável, nó de
  versão anterior, registrador já formado, teto corrompido).
- **O2, backup.** Ao restaurar o volume de um storage a partir de backup, **apague o `writer-epoch.state` antes de
  subir o nó** e depois rode `writer-epoch-admit <nó>`. Um arquivo restaurado traz encarnação e teto antigos, e o
  código não detecta a restauração: só o piso de tempo (`now × 1000`) protege.

**Situações e saídas:**

- **Antes do `init`.** `acquireWriterEpoch` falha com `UNSUPPORTED_BY_NODE` ("registrador de época não
  inicializado; rode writer-epoch-init --expect <storage nodes>"), ou com `TIMEOUT` se algum storage não responde à
  leitura (não dá para saber se o registrador foi formado).
- **`forget-node` antes do `init` (cluster vindo da 8.15).** O nó esquecido está parado por exigência do comando,
  então a leitura dele nunca responde, e o líder recusa: "nenhum registrador de época formado entre os que
  responderam, mas sem resposta de [X] ...". A recusa traz as duas saídas:
  - se o cluster **nunca rodou** `writer-epoch-init`: `forget-node X --assume-uninitialized`. O líder registra
    `NGRRD_WRITER_EPOCH_FORGET_ASSUMED_UNINITIALIZED` (`WARNING`) e soma `writerEpoch.forgetAssumedUninitialized`;
  - se o registrador pode ter sido formado: suba X e repita, ou, com X parado para sempre,
    `writer-epoch-init --expect <vivos> --absent X`.

  A flag vale só pela afirmação do operador. A única conferência do líder é a marca `writerEpochVoterSince` do
  próprio alvo no espelho do catálogo: com ela, a flag é recusada ("--assume-uninitialized não basta"). Sem a marca,
  um registrador formado que perdeu o espelho passaria; por isso **não use a flag depois de qualquer `init`**.
- **Votante parado e sem maioria.** As chamadas (inclusive `forget-node` e `writer-epoch-admit`, que decidem com a
  maioria da configuração) recusam com "sem maioria possível (maioria N de M) ... saída: suba X". Só se X não
  voltar nunca mais: `writer-epoch-reset --expect <vivos>` e `writer-epoch-init --expect <vivos> --absent X`. Quem
  fica em `--absent` só volta com `writer-epoch-reset --expect <nó>` seguido de `writer-epoch-admit <nó>`. Uma falta
  só transitória responde `TIMEOUT` ("sem maioria nesta onda ... tente de novo").
- **Membro com arquivo recriado** (perdido ou corrompido). O líder loga `NGRRD_WRITER_EPOCH_MEMBER_REINCARNATED
  ... acao="writer-epoch-admit X"`, o `status` mostra `EPOCA PENDENTE DE ADMIT: X` e `writerEpoch.pendingAdmit`
  sobe. Rode `writer-epoch-admit X` (com os outros membros utilizáveis). Arquivo ilegível é renomeado para
  `writer-epoch.state.corrupt-<ms>` (`NGRRD_WRITER_EPOCH_STATE_CORRUPT`, saída `writer-epoch-reset --expect X`).
- **Falha de gravação** do arquivo (`NGRRD_WRITER_EPOCH_STATE_WRITE_FAILED`, `writerEpoch.failed=1`): o nó fica fora
  do registrador até reiniciar.
- **Resíduo da M-4 (configuração travada depois de um `init` abortado).** Condição exata: a configuração tem
  **um** votante (A), o operador admite Y, e um `PREPARE{1}` de um `init` anterior abortado, ainda em trânsito,
  chega a Y entre a releitura do admit e o SYNC. A configuração `{A,Y}` fica escolhida com Y cercado, e o
  registrador não aloca. Sintoma: `acquireWriterEpoch`, `admit`, `forget-node` e as chamadas seguintes recusam com a
  mesma saída, e o líder loga `NGRRD_WRITER_EPOCH_ADMIT_FENCED node=Y ... acao="writer-epoch-reset --expect A,Y;
  writer-epoch-init --expect A,Y"`. Saída:

  ```bash
  ngrrd_admin writer-epoch-reset --expect storage-a,storage-y
  ngrrd_admin writer-epoch-init --expect storage-a,storage-y
  ```

  Com mais de um votante, a configuração vale sem Y e a saída é mais leve: `writer-epoch-reset --expect Y` e
  `writer-epoch-admit Y` (a própria `acao=` traz o comando certo).
- **Duas linhagens** (`NGRRD_WRITER_EPOCH_FOREIGN`, ou `NGRRD_WRITER_EPOCH_LINEAGE_TIE` em `SEVERE`): a O1 foi
  violada. Siga a `acao=` do marcador (`writer-epoch-reset --expect <nós>`).

Métricas, em `metrics <nó>`: por nó, `writerEpoch.ceiling`, `.mv`, `.usable` e `.failed`; no líder,
`writerEpoch.acquired`, `.rounds`, `.roundMs`, `.rejectedRounds`, `.timeouts`, `.decides`, `.cacheInvalidations`,
`.configMv`, `.configVoters`, `.pendingAdmit` e `.forgetAssumedUninitialized`. Não entram na linha
`NGRRD_NODE_STATUS`.

### Cerca por escritor (`WriterOptions`, `FENCED`)

- **Uso:** `long epoch = client.acquireWriterEpoch(scope)` a cada assign e `client.open(yaml, tags, options,
  WriterOptions.epoch(epoch))`. O nó guarda o maior epoch por série e geração e responde `FENCED` a escritas e
  `OPEN`s de epoch menor. `FENCED` é terminal para as amostras daquele epoch e para o handle; só um `open` com epoch
  maior ou igual ao do dono limpa a série. Num `OPEN` com `FENCED`, readquira e tente de novo (até 3 vezes).
- **Contrato: `FENCED` vale enquanto o dono da série não regride nem diverge no catálogo.** O epoch fica só no nó
  dono, por geração. O catálogo é replicado de forma assíncrona e um líder novo pode assumir com a réplica atrasada:
  um placement antigo pode, então, levar a escrita a um nó que não viu o epoch maior (dono anterior ou cópia velha),
  e ela é aceita. A marca "cedida" da migração fecha o caso da origem de uma migração concluída; os demais seguem
  na lista de limitações abaixo. Depois de um rollback do nó, o epoch das séries regravadas também recomeça.
- **Época manual** (`WriterOptions.epoch(n)` com valor próprio) continua permitida, mas precisa ser durável e nunca
  reiniciar. Não misture épocas manuais e da lib na mesma série: as da lib partem de `now × 1000` e cercariam para
  sempre um escritor manual de números pequenos.
- **`WriterOptions` exige handle gravável.** `open` com `WriterOptions` e `createIfMissing=false` é recusado no
  cliente, antes de qualquer RPC, com `IllegalArgumentException` ("WriterOptions exige handle gravável
  (createIfMissing=true) ..."): uma vista somente leitura não leva epoch nem cerca o escritor.
- **Nó sem a cerca.** O `open` do chamador com `WriterOptions` exige `write.fencing` do dono e falha com
  `UNSUPPORTED_BY_NODE` sem ela. Na reabertura automática, num lote sem o eco da cerca ou num redirecionamento, o
  cliente marca a série como **não cercada**: `NGRRD_WRITER_UNFENCED nó= série= epoch= via=OPEN|WRITE_BATCH|REDIRECT
  requireFencing= suprimidos=` (`WARNING`, no máximo um por nó a cada 60 s) e o gauge `writerEpoch.unfencedSeries`.
  Com **`client.requireFencing: true`** (padrão `false`) a rota passa a terminal com `UNSUPPORTED_BY_NODE` em vez de
  seguir sem cerca. Um redirecionamento para um dono que confirmadamente não honra a cerca é recusado nos dois modos.
- **Limite do `client.requireFencing`: ligue só com todos os storage nodes na 8.16.** O cliente descobre pela resposta
  que o nó não aplica a cerca. O lote que revelou isso, ou um lote cuja resposta se perdeu, já pode ter sido gravado sem
  cerca por um nó 8.15, mesmo que outro escritor já tenha a série com epoch maior. As amostras do lote respondido com
  `OK` contam como enviadas. A opção interrompe as escritas seguintes daquela série, e cada série passa pela própria
  detecção. O mesmo vale se um nó voltar para a 8.15 com a opção ligada. Com todos os nós na 8.16, continua valendo
  o contrato do `FENCED` acima.
- **Escrita sem epoch numa série cercada** segue `ngrrd.fencing.unfencedWrites` do nó (padrão `REJECT`: `FENCED`
  para cliente 8.16, `ERROR` para cliente 8.15; `ACCEPT` aceita).
- **Custo do `OPEN` que sobe a época (desenho, não defeito).** O `OPEN` com época maior que a durável só recebe o OK
  depois de um `fsync` do journal de lifecycle que torne a época durável: sem isso, uma queda logo após o OK
  permitiria que o escritor anterior voltasse a ser aceito. Esse `fsync` é agrupado pelo commit em janelas do nó,
  então vários `OPEN`s concorrentes dividem o mesmo `fsync`, mas cada `OPEN` espera pelo menos um. O custo é
  proporcional à latência de `fsync` do volume do nó (o journal fica no diretório do volume e não é configurável à parte). Numa troca de posse em massa (milhares de séries subindo a
  época de uma vez, por exemplo quando um novo escritor assume todas as suas séries), cada série paga essa espera uma
  vez, agrupada em janelas, e o tempo total da rajada cresce com a latência de `fsync` do volume. A criação de uma
  série nova com cerca não paga essa espera extra: a época já nasce gravada na entrada, num único `fsync`.
  Recomendação: use, no nó, um volume com `fsync` rápido e conte com esse custo, e com a variação dele entre
  volumes, ao planejar uma troca de posse em massa.
- **Métricas:** no nó, `fencing.rejectedWrites`, `.rejectedOpens`, `.epochRaises` (subidas de época de série já
  existente; a criação da série com época não conta), `.epochAdoptedOnWrite` e
  `.legacyRejected`; no cliente, `fenced`, `fencing.drainedOnReopen` e `writerEpoch.unfencedSeries`.

### Manutenção de nó

- `ngrrd-admin maintenance <nó> [--reason "<texto>"]` marca o nó; `maintenance <nó> --off` desmarca. O `state` não
  muda (o `status` mostra `ACTIVE (MAINTENANCE)`); `activate` também limpa a marca, mas cancela um drain em curso.
- O nó em manutenção não recebe séries novas e fica fora do rebalanceamento; as séries dele ficam nele.
- **No cliente 8.16**, a escrita continua até a parada real. Com o dono parado, o cliente retém as amostras sem
  `WARNING` (`INFO NGRRD_CLIENT_NODE_MAINTENANCE nó= retidas=` na entrada e `NGRRD_CLIENT_NODE_MAINTENANCE_END` no
  primeiro sucesso) e estende o prazo de `checkpoint`, `flush` e `open` até `client.maintenanceTimeout` (padrão
  `15m`). Estourado, `TIMEOUT` com "nó X em manutenção desde <instante>; maintenanceTimeout=<prazo> esgotado". Leituras
  e `close` não são estendidos.
- **Reabertura (`NOT_OPEN`) de séries de um dono em manutenção.** Para não prender o pool de reabertura, a extensão
  exige uma vaga por dono (no máximo uma reabertura estendida por dono) e uma do teto global
  `max(0, reopenParallelism − 1)`. Sempre sobra uma thread para os donos saudáveis. Com `reopenParallelism = 1`,
  nenhuma reabertura é estendida.
- **Modo degradado** (sem vaga: o dono já tem uma reabertura estendida, `reopenParallelism = 1` ou o teto global
  ocupado). Aparece com qualquer `reopenParallelism` sempre que um dono em manutenção tem mais de uma série para
  reabrir ao mesmo tempo:
  - **uma sonda por dono:** um único `OPEN`, sem extensão nem retentativa, limitado a `requestTimeout`; depois de uma
    falha, no máximo uma sonda por intervalo de backoff do dono. As outras séries do dono esperam sem RPC e tentam
    quando a sonda abre;
  - **estouro:** passado o `maintenanceTimeout` desde o primeiro adiamento da série, sai o mesmo `WARNING` do prazo
    estendido esgotado ("Falha ao reabrir a série ..." com o `TIMEOUT` acima; no máximo um por nó a cada 10 s, os
    demais em `FINE`) e a mesma contagem em `maintenance.extendedOperations`;
  - **depois do estouro**, a série segue a política normal de retentativa e de buffer: as escritas continuam
    retidas, sem perda nem pausa silenciosa.
- **Métricas do cliente:** `maintenance.heldNodes` (gauge) e `maintenance.extendedOperations`. No líder,
  `NGRRD_MAINTENANCE_LOST nó= motivo=versão sem suporte a manutenção` (`WARNING`) quando a marca cai porque o nó
  voltou numa versão sem a capacidade.
- **Desligamento gracioso do líder.** Ao parar, o storage sincroniza no disco as séries abertas, uma a uma, antes de
  anunciar a saída ao cluster, e a eleição do novo líder só começa depois disso. Com muitas séries, o desligamento
  do líder pode levar dezenas de segundos. Nessa janela, operações que dependem do líder (por exemplo, a confirmação
  do dono antes de criar uma série e os comandos de `ngrrd-admin`) podem esperar ou estourar o timeout no cliente.
  O comportamento é o mesmo da 8.15. Em manutenção planejada, prefira parar o líder fora do pico de criação de séries.

- **Teto do spill do cliente** (`bufferFullPolicy: SPILL`). O teto por nó (`client.spill.maxBytesPerNode`) e o da
  soma dos spills (`client.spill.maxBytesTotal`) valem sobre o uso físico do disco. O spill grava em arquivos
  sequenciais (pedaços de `teto / 1024`, até 16 MiB), e cada pedaço é apagado inteiro depois de lido, sem compactação.
  Um bloco só é admitido se `físico + vivo + 2 × bloco ≤ teto`: o vivo só chega à metade do teto, e a outra metade é
  folga para os pedaços lidos em parte (até ~6,5% do teto) e para os blocos que mudam de lugar no spill. Cada bloco
  ocupa no disco, além dos próprios bytes, 8 B de cabeçalho do registro, que entram na conta. Eles só pesam em blocos
  pequenos:

  | Bloco no disco | Parte do uso que é cabeçalho |
  |---|---|
  | 36 B (1 amostra, chave curta) | 18% |
  | 225 B (10 amostras) | 3,4% |
  | 1,1 KB (50 amostras) | 0,7% |
  | 7 KB (500 amostras, `batchMaxSamples` cheio) | 0,1% |

  Blocos pequenos aparecem num nó de taxa baixa, em que os blocos são selados por idade (`batchMaxDelay`) antes de
  encher. Num teto fixo pequeno com esse perfil, dimensione o teto com essa perda.

  O teto `auto` (padrão) já faz essa conta. Ele vale `taxa ofertada × maintenanceTimeout × 2 × (bytes por amostra +
  8 B / amostras por bloco) × 1,25`, com piso de 1 GiB e corte em 25% do disco (o total `auto` é 50% do disco). É
  recalculado a cada minuto com médias móveis: com spill, dos blocos que ele grava; sem spill, de um lote de saída
  codificado uma vez por minuto só para medir, de onde saem também as amostras por bloco (num nó lento, os blocos do
  spill podem sair menores que esses lotes, e o registro por amostra fica subestimado até o spill gravar os
  primeiros blocos). Enquanto o nó está em backoff ou em manutenção, **congelam**, com os valores de antes da parada,
  a taxa ofertada (medida com o nó parado, cairia a zero), o teto do nó e o custo por amostra que a cobertura usa
  (bytes de dado e cabeçalho do registro por amostra). A métrica `spillBytesPerSample` não congela: continua
  acompanhando a média dos blocos que o spill grava durante a parada. O teto total, o uso dos spills (o do próprio nó
  e o dos outros), a cobertura e o WARN continuam recalculados a cada minuto com os valores congelados: com vários
  nós parados em spill, a cobertura cai à medida que os spills enchem o total, e o `motivo=total` sai durante a
  parada. Com o nó parado, o spill guarda 125% do `maintenanceTimeout`.

  O teto reserva, por amostra a guardar (taxa × prazo), `2 × (bytes por amostra + 8 B / amostras por bloco) × 1,25`:

  | Blocos (bytes de dado por amostra medidos) | Teto por amostra a guardar |
  |---|---|
  | 500 amostras, 120 B | ~300 B |
  | 50 amostras, 28 B | ~70 B |
  | 10 amostras, 29 B | ~75 B |
  | 1 amostra, 43 B | ~128 B |

  Exemplo: 20 mil amostras/s, 15 min e blocos cheios de 500 amostras com 120 B por amostra pedem
  20.000 × 900 × ~300 B ≈ 5,4 GB. O piso de 1 GiB vale para nós de taxa baixa. Se 25% do disco não comportar o que
  o `auto` pede, o teto fica nos 25% e sai `NGRRD_CLIENT_SPILL_UNDERSIZED ... motivo=disco` (no máximo um a cada
  10 min por nó), com a cobertura real em `coberturaSeg=`; o spill não passa do disco. Para fixar o teto à mão, use um tamanho
  em `client.spill.maxBytesPerNode` (ex.: `maxBytesPerNode: 4GiB`; unidades binárias), dimensionado pela mesma
  fórmula com os bytes por amostra da métrica `spillBytesPerSample`. Nenhuma métrica expõe as amostras por bloco:
  estime-as como `min(batchMaxSamples, taxa do nó × batchMaxDelay)` (um bloco do spill é selado cheio ou por idade)
  ou, na dúvida, use o pior caso, blocos de 1 amostra (8 B de cabeçalho por amostra). Um valor fixo que não cubra o
  prazo gera o mesmo WARN com `motivo=teto`. A cobertura em `spillProjectedCoverageSeconds` já conta o físico e o
  vivo com os cabeçalhos dos registros.

  O teto total (`client.spill.maxBytesTotal`) também limita cada nó: a admissão confere a soma dos spills, e a
  cobertura de todos os nós (`spillProjectedCoverageSeconds`) vale contra o menor entre o teto do nó e o que o total
  deixa depois do uso dos outros spills. O WARN separa dois cortes pelo total:

  - **Estático, para todos os nós:** o menor entre o teto do nó e o total, sem o uso dos outros spills. Sai
    `motivo=total` quando o `maxBytesTotal` fixo, sozinho, fica abaixo do teto do nó e não cobre o prazo (ex.: `4GiB`
    para os 5,4 GB do exemplo acima). Os motivos `teto` e `disco`, que também vêm da
    configuração, valem para todos os nós do mesmo jeito.
  - **Dinâmico, só para nós com spill ativo** (`spillActive`, estado `SPILLING`): entra o uso dos outros spills, e sai
    `motivo=total` quando vários nós em spill ao mesmo tempo ocupam o total. Com o total `auto` (50% do disco) e o
    `auto` por nó cortado em 25%, dois nós no corte já ocupam o total, e um terceiro em spill fica sem espaço.

  Um nó saudável, sem spill, não recebe `motivo=total` pelo spill de outro nó: a queda aparece só na métrica dele, e o
  `coberturaSeg=` do WARN dele é a cobertura pelo corte estático. Dimensione um `maxBytesTotal` fixo para a soma dos
  tetos dos nós que podem estar em spill ao mesmo tempo (numa manutenção, normalmente um). Como o uso dos outros
  spills varia, o `motivo=total` de um nó em spill pode ir e voltar; o WARN segue no máximo um a cada 10 min por nó.

  **Séries que mudaram de dono.** Cada spill tem uma faixa principal e até 32 faixas por destino. Uma amostra de série
  redirecionada que o dono novo não absorve vai para a faixa dele e deixa a principal seguir, então, com até 32
  destinos, um que está fora do ar não segura as amostras dos outros.

  A primeira amostra de uma faixa pode ser de um nó parado (menos de um lote com desfecho em 1 s) ou lento (no ritmo do
  último segundo, levaria mais de 10 s para esvaziar o que a faixa tem em disco). Se atrás dela há séries de outros
  destinos, que não estão parados, uma **varredura** relê a faixa, solta essas séries e regrava o resto na mesma ordem.
  Enquanto isso, a faixa continua saindo para o nó parado ou lento, no ritmo dele. A varredura não precisa de espaço
  livre no teto e respeita uma pausa entre duas da mesma faixa: 4 vezes a duração da anterior, no mínimo 1 s. Assim
  cada faixa passa no máximo um quinto do tempo em varredura, mesmo com um nó lento por horas. O limite é por faixa, e
  não para a soma delas: várias podem varrer ao mesmo tempo, na mesma thread do spill. A métrica `spillSweeps` conta
  as terminadas.

  - Com mais de 32 destinos ao mesmo tempo num spill, alguns dividem uma faixa e podem esperar um pelo outro. A ordem
    de cada série não muda.
  - "Lento" depende do que há em disco: um nó saudável com mais de 10 s de dado no spill também conta. Aí, uma série que
    mudou de dono faz a faixa ser relida e regravada uma vez.
  - Uma varredura também descarta as amostras de gerações já substituídas. Com o nó parado, elas bastam para pedir uma.
    Com o nó no ar, só a partir de um oitavo das amostras da faixa; abaixo disso, saem quando chega a vez delas.
  - Se um destino no ar não tem espaço, a varredura espera por ele por um tempo limitado: ao todo, 1 s ou a duração da
    varredura anterior da faixa, o que for maior. O que ele não recebeu fica para a próxima.
  - As amostras de uma faixa esperam em memória até completar um lote (`batchMaxSamples`, no máximo 1.024 amostras). São
    até 32 lotes por nó, 16 mil amostras com o padrão, que contam em `spillSamples` e não no teto do disco. Com o
    destino de volta, elas saem sem esperar o lote.
  - Se um destino some e não volta, as amostras dele ficam no spill sem prazo, até a série trocar de dono (seguem para
    ele), trocar de geração (são descartadas) ou o cliente fechar (contam como falha). Até lá, ocupam o teto; com o
    spill cheio, as escritas das séries que dependem dele bloqueiam.
  - Mudar amostras de faixa pode ocupar mais disco do que elas ocupavam. Se um lote não cabe no teto do nó, as amostras
    ficam na faixa principal, na ordem, e as séries de nós no ar continuam saindo de trás delas, mais devagar.
  - Os blocos que a varredura regrava entram na média de `spillBytesPerSample` e costumam ser menores. Com as médias
    descongeladas (nó no ar), a cobertura pode cair e o teto `auto` subir enquanto há varreduras.

  Se o uso físico passar do teto, sai `NGRRD_CLIENT_SPILL_CEILING_VIOLATION` (`SEVERE`), que indica defeito na conta.

  Limite conhecido do teto total: a admissão pela soma dos spills lê o uso dos outros spills sem coordenação. Com
  vários nós enchendo o spill ao mesmo tempo, o uso contabilizado pode passar do `maxBytesTotal` por até cerca de um
  bloco por spill concorrente. Com blocos de ~880 B, o excesso medido antes da troca do armazenamento do spill foi de
  +186 a +640 B, sem o disco real passar do total; a medição não foi repetida depois da troca. A
  serialização da admissão contra o total fica para a próxima versão.

  A soma dos spills pode passar do `maxBytesTotal` em até dois pedaços por nó em spill. Um pedaço tem
  `teto do nó / 1024`, no máximo 16 MiB: são no máximo 32 MiB por nó. Com 30 nós de teto igual à metade do total, cerca
  de 3% do total; com teto por nó igual ao total, que a configuração aceita, cerca de 6%. Num disco sem folga, desconte
  essa margem do `maxBytesTotal`. O total é conferido só na admissão: ele não conta esse resto, nem o que as amostras já
  admitidas ocupam a mais ao mudar de faixa. Esse crescimento também não entra nos ~3% e ~6% acima: só o teto de cada nó
  o limita. Nos testes que forçam a mudança de tudo de faixa, com lote 10, o total cheio e 8 e 30 spills, a soma chegou
  no máximo a 0,96 do total, inclusive com teto por nó igual ao total, em que o limite calculado com 30 spills é 1,06.

- **O spill não sobrevive ao reinício do cliente.** Ele guarda amostras só enquanto o processo vive:

  - **Na subida**, com `bufferFullPolicy: SPILL`, o cliente apaga `<dataDir>/spill` inteiro. As amostras que uma
    execução anterior deixou ali não são entregues nem contadas. Se a exclusão falhar (permissão, disco com erro), o
    cliente não sobe: `connect` lança a exceção com `falha ao apagar o spill residual em <caminho>`. Corrija o acesso
    ou apague o diretório à mão. Com outra política, ou com outro `dataDir`, as sobras ficam no disco até serem apagadas
    à mão.
  - **No `close()`**, o cliente tenta entregar tudo, memória e spill, dentro de `client.closeTimeout` (padrão `30s`).
    O prazo é um só para o cliente inteiro, e a manutenção de um nó não o estende. O que sobrar é descartado e somado em
    `samplesFailed` (`ClientMetricsSnapshot`), com um `SEVERE` por nó, e o diretório é apagado. Se essa exclusão falhar,
    sai um `WARNING`, e a subida seguinte apaga as sobras. Numa queda do processo não há contagem.
  - **A garantia para a aplicação são as marcas** ([seção 5.2](ngrrd-cluster.md#52-marcas-de-escrita-8120)), que exigem
    `client.writeFailureReporting: marks`. Guarde a posição de origem só depois de a marca concluir e reenvie o que veio
    depois da última concluída. As marcas ainda abertas no `close()` falham com `CLOSED`. Uma marca concluída também
    pode trazer falhas (`samplesFailed` do resultado), e ela confirma a resposta do dono, sem `fsync`. No modo padrão
    (`barrier`) não há marcas: o equivalente é um `flushAll()` que volta sem exceção.
  - **Antes de reiniciar o cliente**, pare as escritas da aplicação e confirme a entrega, conforme o modo:

    | `client.writeFailureReporting` | O que fazer antes de reiniciar |
    |---|---|
    | `barrier` (padrão) | Chame `flushAll()` e só reinicie se ele voltar **sem exceção** |
    | `marks` | Chame `mark()` depois da última escrita e só reinicie com essa marca e as anteriores **concluídas**, com `samplesFailed` em `0` no resultado |

    Se a confirmação não vier (`flushAll()` com `TIMEOUT` depois de `client.closeTimeout`, ou marca ainda aberta), espere e
    repita a conferência, ou reinicie só se a aplicação puder reenviar o que não foi confirmado. Vale o mesmo para as
    falhas que o `flushAll()` ou a marca trouxer: essas amostras podem não ter sido gravadas.
  - **Com um nó parado**, a confirmação só vem quando ele volta ou quando as séries mudam de dono. Acompanhe
    `spillSamples`, por nó, em `bufferByNode`: são as amostras no spill daquele nó, em disco e nos blocos dele ainda em
    memória, inclusive as de séries que já mudaram de dono. A métrica não conta as do buffer (`bufferSamples`) nem as que
    já saíram num lote sem resposta. Por isso, `0` em todos os nós não substitui a confirmação acima.

### Prazo da devolução de liderança (`ngrrd.handback.timeout`)

Quando o nó de maior afinidade volta, ele pede a liderança ao líder interino, copia os mapas replicados e só
então assume. O prazo dessa devolução é de 120 s por padrão. Num catálogo grande, ou com disco ou rede lentos, a
cópia pode não caber: a tentativa é abandonada e o líder interino continua. Cada tentativa congela a escrita
replicada, então uma devolução que nunca cabe no prazo vira uma pausa que se repete. O intervalo entre elas dobra a cada
estouro seguido: 60 s, 2 min, 4 min, até 1 hora
([devolução que não cabe no prazo](#devolução-que-não-cabe-no-prazo)).

**Só mude o prazo se a cópia não cabe nele.** Os dois lados contam o próprio prazo, e quem estoura primeiro varia.
Procure nos dois nós:

| Onde | Aviso no log |
|---|---|
| Nó que volta, se estourou primeiro | `Affinity handback (candidate) timed out in CANDIDATE_INSTALLING with required topics not installed [...]` |
| Nó que lidera, se estourou primeiro | `Affinity handback exceeded max duration; aborting and retaining leadership (...)` |
| Nó que volta, avisado pelo que lidera | `Affinity handback aborted by peer <nó>: handover timed out` |
| Nó que lidera, nos dois casos | `NGRID_HANDBACK_DEADLINE_MISSED ... reason=copy ...`. Com outro `reason=`, o prazo não é o problema |

**Como escolher.** No log do nó que volta, meça o tempo entre `Affinity handback: GRANT received` e
`Affinity handback: cutover complete`, numa devolução que terminou, e use **pelo menos o dobro**. O prazo conta
desde o pedido, um pouco antes do `GRANT received`, e a folga cobre também isso. Se nenhuma devolução terminou,
as linhas `Sync completed for <tópico>. Final sequence: N`, depois do `GRANT received`, mostram os tópicos que
couberam no prazo e em quanto tempo; os que faltaram estão na lista do aviso de prazo do nó que volta. Refaça a
conta quando o catálogo crescer.

Um `Sync for topic=... stuck without a chunk for ...` na mesma tentativa não é falta de prazo: depois de 15 s sem
receber nada do líder, a cópia daquele tópico recomeça do início, dentro do mesmo prazo. Se ele se repete, o
problema é a rede ou o líder, e aumentar o prazo só alonga a pausa. Um bloco que já chegou e ainda está sendo gravado
não conta para esses 15 s: ele não derruba a cópia, só gera `NGRID_SNAPSHOT_CHUNK_SLOW` no nó que volta. Aí a cópia é
mesmo lenta: veja o disco dele e, se for o caso, aumente o prazo. O limite é 60 s por bloco: acima disso o líder já
descartou a transferência, não atende o bloco seguinte, e a cópia recomeça.

```yaml
ngrrd:
  handback:
    timeout: 300s        # padrão 120s
```

- **O mesmo valor em todos os storage nodes. Valores diferentes podem perder dado.** Cada lado da devolução usa o
  prazo do próprio nó:
  - **quem volta com prazo maior que o de quem lidera: risco de perda.** O líder desiste primeiro e volta a aceitar
    escrita. Se o aviso de desistência se perder na rede, o outro termina a cópia, já velha, e assume: ficam dois
    líderes, e as escritas que o primeiro confirmou depois de desistir se perdem;
  - **quem volta com prazo menor: sem perda.** Ele desiste primeiro. Se o aviso dele se perder, o líder segue
    recusando escrita replicada até o próprio prazo.
- **Mudar o valor exige reinício, e a ordem importa.** Ela garante que, no meio da troca, quem volta nunca tenha
  prazo maior que o de quem lidera no lugar dele:
  - **para aumentar**, da menor para a maior afinidade: o nó de maior afinidade (maior `node.priority`; com
    prioridade igual, o maior `NodeId`) por **último**;
  - **para diminuir**, na ordem inversa: o nó de maior afinidade **primeiro**.

  Nos dois casos, reinicie um nó por vez. Se a volta de um nó iniciar uma devolução, só siga para o próximo depois
  do `cutover complete` dele. Um nó anterior à 8.16 vale como 120 s: para usar um prazo maior, atualize todos
  antes ou siga a ordem de aumentar.
- **O prazo é também o teto da pausa.** Durante a devolução o líder recusa a escrita replicada. Um prazo maior não
  alonga uma devolução que dá certo, mas alonga a pausa quando ela falha.
- **A subida falha**, citando a chave e o valor, se o prazo for `<= 30s`, se passar de `1h` ou se, acima de 120 s,
  não for menor que `ngrrd.rebalance.migrationTimeout`.

O que acontece durante a pausa:

- **Seguem:** a escrita em série já aberta e a leitura, que não passam pelos mapas replicados. A exceção é a série
  em migração (abaixo).
- **Recusados, com nova tentativa do cliente até o prazo dele:** abrir, reabrir e criar série.
- **Recusada com erro:** a exclusão pedida durante a pausa. Repita depois; a que já estava pendente segue sozinha.
- **Recusados com erro:** `drain`, `activate` e `maintenance`, porque gravam o estado do nó num mapa replicado. Repita
  o comando depois da pausa. Um nó que termina de drenar também só passa a `DRAINED` depois dela.
- **Migrações:** as novas são puladas. A que termina, falha ou vence durante a pausa tenta gravar o desfecho por
  cerca de 10 s. Se a pausa dura mais que isso, a série fica `MIGRATING`, sem perda, mas **as escritas dessa série
  podem ficar paradas** (o cliente as mantém no buffer) até a próxima troca de líder, que a resolve. Se a devolução
  dá certo, a troca vem logo; se ela é **abandonada**, o líder não muda e a série espera. Isso já acontecia com 120 s.

Com o mesmo valor em todos os nós, nenhum prazo abaixo faz perder dado já gravado ou travar o nó com uma devolução
mais longa. Os que precisam acompanhar a chave estão marcados. O storage node não conhece a configuração do cliente,
então **a relação com os prazos do cliente não é validada na subida**: confira-a à mão.

| Prazo (padrão) | Com a devolução em 120 s | Com a devolução em 300 s | Ajuste |
|---|---|---|---|
| Cliente: `client.retryTimeout` (5 min) | `open` espera a pausa passar, e também `flush` e `checkpoint` de série que precise reabrir | a pausa ocupa o prazo inteiro: essas chamadas podem falhar com `NO_LEADER` ou `TIMEOUT` | **Sim.** Maior que a chave, com folga para a eleição e as reaberturas; por exemplo, `10m` para `300s` |
| Cliente: buffer por nó | enche se muitas séries precisarem reabrir | enche por mais tempo; vale a política do buffer (`BLOCK`, `FAIL` ou `SPILL`) | **Confira** se cobre a pausa. As amostras já admitidas continuam sendo retentadas |
| Cliente: `client.leaderWaitTimeout` (30 s) | criar série desiste antes do fim da pausa | igual | Só se a aplicação precisa criar série durante a pausa |
| Cliente: `client.closeTimeout` (30 s) | fechar o cliente na pausa pode não entregar as séries que precisam reabrir | igual | Evite fechar clientes durante a devolução |
| Cliente e nó: `requestTimeout` (20 s) | a recusa é imediata, não gasta o prazo | igual | Não |
| `ngrrd.rebalance.migrationTimeout` (10 min) | conta desde o início da migração: uma que já corria pode vencer na pausa e ficar `MIGRATING` | igual, com mais chance de vencer | **Sim.** Tem de ser maior que a chave (validado na subida), o que não protege a migração que já corria |
| Reserva da migração no destino (igual ao `migrationTimeout`) | a de uma migração que já corria pode vencer; a migração falha | igual, com mais chance de vencer | Acompanha o `migrationTimeout` |
| Gravação do desfecho de uma migração (cerca de 10 s, fixo) | vence na pausa; a série fica `MIGRATING` | igual, por mais tempo | Não há. Evite rebalancear e drenar durante uma devolução |
| `drain`, `activate`, `maintenance` | recusados com erro | igual, por mais tempo | Não. Repita depois da pausa |
| Guarda da cópia sem progresso (15 s, fixa) | depois de 15 s sem receber nada, a cópia do tópico recomeça; um bloco em gravação não conta | igual; cabem mais recomeços no prazo | Não |
| `ngrrd.nodeStatusStaleAfter` (50 s) | depois dele os nós parecem desatualizados, e criar série falha com `NO_STORAGE_NODE_AVAILABLE` até o próximo status | igual, por mais tempo | Não. Aumentá-lo atrasaria a detecção de um nó fora do ar |
| Janela de 3 s depois de assumir a liderança | começa depois da pausa | igual | Não |
| Custódia da migração (tentativas de 1 a 30 s, alerta aos 60 s) | repete até conseguir; o alerta pode aparecer | igual, por mais tempo | Não |
| Exclusão pendente (tentativas de 1 a 60 s) | repete até conseguir | igual; conclui até 60 s depois da pausa | Não |
| Época de escritor | não usa os mapas replicados; só a cópia informativa atrasa | igual | Não |

### Hold de tópico do NGrid (runbook)

Sinais e comando estão na [seção 10](ngrrd-cluster.md#10-métricas) e na [seção 11](ngrrd-cluster.md#11-cli-de-administração)
da referência; o mecanismo, em [`arquitetura.md`](../ngrid/arquitetura.md#tópico-segurado-contra-um-líder-sem-o-tópico-8160).
Resumo das decisões que valem para o operador:

- **D1, handback bloqueado com saída manual.** Com o líder sem um tópico que o nó preferido tem, o nó preferido
  **não retoma a liderança sozinho**, por tempo indefinido: `ngridHandbackBlocked=1`, alerta `HANDBACK_BLOCKED` e
  `NGRID_HANDBACK_BLOCKED leader= topics=` no log. Saídas:
  - **vale a cópia do nó preferido** (o líder é que está sem o tópico): pare o líder de forma graciosa. A eleição
    escolhe entre os nós que têm o tópico;
  - **vale a linhagem do líder** (o tópico deveria mesmo estar vazio): `ngrid-accept-leader-lineage` no nó
    preferido. Instalado o snapshot do líder, o handback volta a acontecer.
- **D2, hold divergente (V2).** Um líder que começou o mandato sem o tópico nunca ordena o descarte dele, nem depois
  de produzir no tópico: o nó fica com `ngridHoldDiverged=1` (alerta crítico) e as escritas novas no tópico ficam só
  no líder até o operador decidir. As saídas são as mesmas da D1. O comando vale por nó.
- **Cauda pequena de tópico recém-criado.** Um tópico criado pouco antes da queda do líder pode ter chegado a
  alguns nós e não ao líder novo. A regra é a mesma: esses nós seguram o tópico e, quando o líder novo produzir
  nele, divergem. Se a cauda não importa, aceite a linhagem do líder nesses nós; se importa, pare o líder.
- **Quanto esperar pelo sinal.** `ngridHeld=`/`ngridHoldDiverged=` aparecem no próximo `NGRRD_NODE_STATUS`
  (`statusReportInterval`, padrão 10 s). `ngridBootstrapPending=` só depois de o tópico ficar **parado** por mais de
  15 s (`SYNC_STUCK_TIMEOUT_MS` do core, sem chave): conte até ~25 s antes de concluir que não há nada. Com um bloco
  da cópia ainda em gravação, que na primeira vez que chega conta como progresso por até 60 s, conte até ~70 s; nesse
  caso o log do nó tem `NGRID_SNAPSHOT_CHUNK_SLOW topic= chunk= elapsedMs=` a partir de 15 s (disco lento ou muitos
  tópicos copiando juntos). A prévia do `ngrid-accept-leader-lineage` lê o nó na hora e segue os mesmos 15 s e 60 s.
- **A4, hold não confiável deixa o nó inelegível.** Um tópico armado para bootstrap por motivo não confiável
  (`UNCLEAN`, `MISSING_STATE`, `INSTALL_STARTED`) contra um líder que responde rótulo 0 fica armado: o nó recusa o
  snapshot vazio e não é elegível a líder enquanto o tópico não instalar. Visível como `BOOTSTRAP_PENDING` (e em
  `ngridBootstrapPending=`) depois dos 15 s. Se vários nós chegam aí, o conjunto de elegíveis encolhe: trate como
  incidente. A saída é aceitar a linhagem do líder (se ele está de fato vazio no tópico) ou trocar o líder.
- **Troca de líder entre o reset e o cutover de um aceite.** O aceite é revogado; num mapa o rollback devolve o
  estado local, numa fila o estado local já foi descartado e o tópico fica armado com `INSTALL_STARTED`. Se o líder
  novo tem o tópico, o nó instala dele sozinho. Se não tem, depois de ~15 s aparece `ngridBootstrapPending=1` e a
  prévia mostra `BOOTSTRAP_PENDING ... motivo do bootstrap INSTALL_STARTED`: rode a prévia contra o líder novo e,
  conferindo, o `--confirm`.
- **Bootstrap de motivo confiável** (`YIELD`, `HANDBACK`, `FOLLOWER_AHEAD`) parado contra um líder sem o tópico:
  **não há saída pela CLI** (a prévia sai com `1`). Confira o líder e as linhas `NGRID_*` do nó, ou troque o líder.

Sequência do aceite pelo operador:

![Aceite da linhagem do líder pelo operador](https://uml.nishisan.dev/proxy?src=https://raw.githubusercontent.com/nishisan-dev/nishi-utils/main/doc/oss/diagrams/ngrid_lineage_accept_sequence.puml)

### Custódia da migração (marca "cedida")

No corte de uma migração, a origem grava com fsync uma marca "cedida" antes do commit. Com a marca, a origem nunca
volta a servir, migrar ou excluir a série como dono, mesmo que o catálogo forte regrida depois de uma troca de
líder. Marcadores e métricas `custody.*` na [seção 10](ngrrd-cluster.md#10-métricas) da referência.

- **Cópia marcada retida (guarda A4.1).** O reconciliador local só apaga a cópia marcada como órfã se o dono forte
  for o `cededTo` da marca e provar a entrega (custódia válida na mesma geração, objeto presente, `inTag` igual ao
  `cededTag`). Sem a prova, a cópia fica: `NGRRD_CUSTODY_COPY_RETAINED ... motivo=` e o gauge
  `custody.retainedMarkedCopies`; depois de 1 h, `NGRRD_CUSTODY_COPY_RETAINED_STALE` (no máximo um a cada 10 min por
  nó). **Resíduo conhecido:** numa cadeia A→B→C em que o `MIGRATE_FINISH` se perdeu em A e A reiniciou, o dono
  forte (C) nunca é o `cededTo` (B), e a cópia de A fica retida para sempre. Saída: confira a cadeia (o `find` da
  série e a custódia de B e C) e rode `ngrrd-admin custody A --release <série>` (com `--force` se B recebeu)
  **antes** de qualquer `reconcile --adopt`/`--purge-orphans`. Sem a marca, a coleta normal de órfãs volta a valer.
- **Marca ambígua** (`NGRRD_CUSTODY_AMBIGUOUS`, gauge `custody.ambiguous`): a mesma saída, `custody <nó> --release`;
  o líder mostra a evidência e exige `--force` quando o destino recebeu, quando a época ou o `seq` dele mudaram ou
  quando ele não responde.
- **Commit-in mantido (`NGRRD_MIGRATE_COMMIT_KEPT`, `WARNING`).** O commit-in de uma migração falhou no destino
  depois da troca do objeto, e não é certo que o registro não ficou durável. A imagem recebida fica e o journal
  decide no restart; não restaure nada à mão. Investigue o disco do destino.
- **Limitação A4.2, backup do WAL.** Restaurar de backup o journal de lifecycle (WAL) de um nó **junto** com o
  `custody-fences.wal` atual faz o `seq` de custódia voltar e quebra a garantia de cercamento do destino. É falha
  dupla do operador e não é detectada. Restaure os dois arquivos do mesmo backup, ou nenhum.
- **Exposição que fica:** séries **sem** marca (cortadas antes do upgrade, ou por um par sem custódia) seguem
  expostas à regressão do catálogo forte na coleta de órfãs, como antes da 8.16.

### Sonda de virtual threads e chaves com barra

- **`NGRID_VT_STALL node= delayMs= thresholdMs= ongoing= suppressed=`** (`WARNING`, no máximo uma linha a cada 10 s):
  o scheduler de virtual threads demorou mais que o limiar (padrão 1 s) para iniciar uma virtual thread mínima.
  Configuração e formato no [guia do NGrid](../ngrid/guia-utilizacao.md). `ongoing=true` indica um atraso ainda em
  curso. Sinal de carriers presos (pinning ou I/O bloqueante). Para achar a causa, no JDK 21:
  - dump de threads com as virtual threads: `jcmd <pid> Thread.dump_to_file -format=json <arquivo>.json`, dois ou
    três com alguns segundos de intervalo durante o atraso;
  - JFR com o evento de pinning: `jcmd <pid> JFR.start name=vt settings=profile duration=5m
    filename=<arquivo>.jfr` e depois `jfr print --events jdk.VirtualThreadPinned <arquivo>.jfr`.

  Valide em JDK 21: versões posteriores mudaram o pinning em `synchronized` e podem esconder o problema.
- **Chave de série com barra na borda (Q2).** Chave que começa ou termina com `/` ou contém `//` gera caminhos que o
  armazenamento pode normalizar de modo diferente. Na 8.16 ela só é contada (`seriesKey.slashEdge`) e avisada
  (`NGRRD_SERIES_KEY_SLASH série= comando=OPEN|PLACE motivo=leading|trailing|emptySegment`, no máximo um por minuto).
  **A 9.0 vai recusá-la:** corrija as chaves antes.

### Limitações e acompanhamentos conhecidos

- **Replicação assíncrona do NGrid.** No modo `RELAY_STREAM` (o único desde a 5.0.0) o líder confirma a escrita no
  próprio op-log, com quórum efetivo 1, e os seguidores puxam depois. Uma escrita confirmada pode se perder numa
  queda abrupta do líder, e um líder novo pode assumir atrasado. É a raiz das ressalvas do `FENCED` e da regressão do
  catálogo forte acima; o registrador de época não depende do catálogo e guarda a configuração no próprio quórum.
- **Séries sem marca de custódia** seguem expostas à regressão do catálogo forte (acima).
- **Dois líderes por alguns segundos na subida** (issue #217). A eleição por afinidade admite uma sobreposição curta
  de liderança (escape e handback) enquanto o cluster forma; o NGrid resolve sozinho. Esperado no boot de um cluster
  novo; não exige ação.
- **Falha intermitente num teste de entrega com `closeOnNode`** (issue #218), anterior à 8.16 e ainda sem causa.
  Nenhuma mudança de operação recomendada.
- **Spill em falha fica em `BLOCK` até o restart do cliente** (issue #219). Depois de uma falha de I/O no spill
  (`NGRRD_CLIENT_SPILL_FAILURE`, `SEVERE`), o nó de destino passa a bloquear as admissões e `spillFailed` fica
  `true`; as amostras que estavam no disco são perdidas (`NGRRD_CLIENT_SPILL_LOST`). Corrija o disco e reinicie o
  cliente. A recuperação automática é trabalho futuro.
- **Releitura antes do corte da migração sem métrica própria.** Ela tem prazo de `placementInspectTimeout` (2 s);
  sob carga pode estourar e falhar a migração antes do corte. O rebalanceador tenta de novo.
- **`writer-epoch-reset` pode esperar** a gravação do espelho de votantes em curso, fora do orçamento do comando.
- **Prévia do aceite de linhagem** não mostra quantas vezes o líder já respondeu rótulo 0: num `BOOTSTRAP_PENDING`
  de motivo não confiável ela só avisa que o aceite depende de o líder recusar com rótulo 0.
- **Sem comando para "vale a cópia do seguidor"** no hold de tópico: a saída é trocar o líder.
- **Troca de definição com falha de `fsync` do journal.** Um `OPEN` que troca a definição de uma série abre a
  série e admite escritas com a definição nova antes de o vínculo ficar durável. Se o `fsync` desse vínculo falhar
  (falha de I/O do journal de lifecycle), o journal entra em fail-closed e o `OPEN` recebe `ERROR`. A série segue
  servida com a definição nova e o journal fica com a anterior até o restart do nó, que volta à anterior. Isso vale com a
  mesma geometria; com a geometria trocada, depois do restart a série responde `NOT_OPEN` até o próximo `OPEN`. A
  reabertura pela memória depois de evicção ou TTL, com a troca em voo, tem a mesma limitação. As escritas
  admitidas nesse intervalo já foram aplicadas com a definição nova. Corrija o disco e reinicie o nó. A
  aplicação deve repetir o `OPEN`.
