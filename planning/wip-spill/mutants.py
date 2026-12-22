import re,sys,shutil,subprocess
# Uso, na raiz do repositório: SPILL_SCRATCH=<dir>/ python3 mutants.py [números]
import os
S=os.environ['SPILL_SCRATCH']
W=os.getcwd()+'/'
D=S+'spr2-mut/'
subprocess.run(['rm','-rf',D]); subprocess.run(['rsync','-a','--exclude','target','--exclude','.*',W,D],check=True)
M=D+'nishi-utils-ngrrd-cluster/src/main/java/dev/nishisan/utils/oss/cluster/client/'
names={}
def mk(f,n,name,a,b):
    p=M+f; s=open(p,encoding='utf-8').read()
    assert s.count(a)==1,(n,name,s.count(a))
    names[n]=name; open(p,'w',encoding='utf-8').write(s.replace(a,b))
def m(n): return 'SpillLane.mut(%d)'%n
N='NodeSpill.java'; L='SpillLane.java'
mk(L,0,'controle sem mutação','final class SpillLane {\n','final class SpillLane {\n\n    static boolean mut(int n) {\n        return Integer.getInteger("spill.mut", 0) == n;\n    }\n')
mk(N,1,'T1: selado ignora que há r na principal','''        if (main.contains(routeId)) {
            return null;''','''        if (!%s && main.contains(routeId)) {
            return null;'''%m(1))
mk(N,2,'T3: entrega direta ignora r na principal','!blocked.contains(route) && !main.contains(route) && !homes.containsKey(route)','(%s || !blocked.contains(route)) && (%s || !main.contains(route)) && (%s || !homes.containsKey(route))'%(m(4),m(2),m(3)))
names[3]='T3: entrega direta ignora a casa'; names[4]='T3: entrega direta ignora r retida antes no selado'
mk(N,5,'T4/T6: principal ignora a casa','        SpillLane home = homes.get(sample.routeId());\n','        SpillLane home = %s ? null : homes.get(sample.routeId());\n'%m(5))
mk(N,6,'casa muda com o dono','            return true;\n        }\n        String destination = sink' if False else '        if (home != null) {\n            return home;\n        }\n','        if (home != null && !(%s && !nodeId.equals(sink.destination(routeId)) && sink.destination(routeId) != null)) {\n            return home;\n        }\n'%m(6))
mk(N,7,'T8/T9: rota regravada volta a sair','state.interrupted || lane.isKept(sample.routeId())','state.interrupted || (!%s && lane.isKept(sample.routeId()))'%m(7))
mk(N,8,'T10: interrupção no meio do pedaço','state.interrupted && lane.atChunkBoundary()','state.interrupted && (%s || lane.atChunkBoundary())'%m(8))
mk(N,9,'início: principal sem exigir o nó parado','            if (!sink.stalled(nodeId)) {','            if (!%s && !sink.stalled(nodeId)) {'%m(9))
mk(N,10,'início: principal sem destino vivo','''            for (Long route : sink.redirectedRoutes()) {''','''            if (%s) {
                return true;
            }
            for (Long route : sink.redirectedRoutes()) {'''%m(10))
mk(N,11,'início: faixa sem exigir a cabeça em nó parado','        if (!sink.stalled(state.stuckOn)) {','        if (!%s && !sink.stalled(state.stuckOn)) {'%m(11))
mk(N,12,'início: faixa sem destino vivo','''        for (Long route : lane.routes()) {
            if (isLive(route)) {''','''        for (Long route : lane.routes()) {
            if (%s || isLive(route)) {'''%m(12))
mk(N,13,'pausa entre varreduras','now < state.nextSweepMs ||','(!%s && now < state.nextSweepMs) ||'%m(13))
mk(N,14,'parada: principal com o nó de volta','(lane == main ? refill && !sink.stalled(nodeId)','(lane == main ? !%s && refill && !sink.stalled(nodeId)'%m(14))
mk(N,15,'parada: faixa com o destino de volta',': state.stuckOn == null || !sink.stalled(state.stuckOn))',': !%s && (state.stuckOn == null || !sink.stalled(state.stuckOn)))'%m(15))
mk(N,16,'varredura regrava destino vivo sem espaço','} else if (isLive(sample.routeId())) {','} else if (!%s && isLive(sample.routeId())) {'%m(16))
mk(N,17,'partilha sem preferência','boolean suits = stalled ==','boolean suits = %s || stalled =='%m(17))
mk(N,18,'varredura não inclui a cauda','        if (!flushTail(lane)) {\n            return;\n        }\n        state.sweepStartMs','        if (!%s && !flushTail(lane)) {\n            return;\n        }\n        state.sweepStartMs'%m(18))
mk(N,19,'caudas sem limite','        while (tailSamples > (long) MAX_TAIL_BATCHES * batchMaxSamples) {','        while (!%s && tailSamples > (long) MAX_TAIL_BATCHES * batchMaxSamples) {'%m(19))
mk(N,20,'falha: selado ignora rota retida nas faixas','deliverSealedFromMemory(blocked, refill && main.isEmpty())','deliverSealedFromMemory(%s ? new HashSet<>() : blocked, refill && main.isEmpty())'%m(20))
mk(N,21,'falha: principal ignora rota retida nas faixas','drainMemory(main, blocked, !refill)','drainMemory(main, %s ? new HashSet<>() : blocked, !refill)'%m(21))
mk(L,22,'T13: cauda antes do bloco em mão','        List<Sample> rest = new ArrayList<>(keptSamples);\n','        List<Sample> rest = new ArrayList<>();\n        if (mut(22)) {\n            rest.addAll(tail);\n            tail.clear();\n        }\n        rest.addAll(keptSamples);\n')
mk(L,23,'regravados voltam para o fim','            unread.addFirst(it.next());','            if (mut(23)) {\n                unread.addLast(it.next());\n            } else {\n                unread.addFirst(it.next());\n            }')
mk(N,24,'principal presa em destino de outro nó (T5 desligada)','if (destination == null || destination.equals(nodeId)) {\n                return false;\n            }\n            home','if (%s || destination == null || destination.equals(nodeId)) {\n                return false;\n            }\n            home'%m(24))
mk(N,25,'selado de série de outro nó entra na principal','return destination == null || destination.equals(nodeId) ? null : laneFor(destination);','return %s || destination == null || destination.equals(nodeId) ? null : laneFor(destination);'%m(25))
mk(N,26,'admissão sem o teto','        if (!admits(lastBlockBytes)) {','        if (!%s && !admits(lastBlockBytes)) {'%m(26))
mk(L,27,'varredura sem fechar o último pedaço','        tailClosed = true;','        tailClosed = !mut(27);')
mk('SpillChunkStore.java',28,'CRC não conferido','if (checksum(block) != expected) {','if (!%s && checksum(block) != expected) {'%m(28))
mk('SpillChunkStore.java',29,'posição avança na gravação que falha','            file.write(record.array());\n        } catch (IOException | RuntimeException e) {\n','            file.write(record.array());\n        } catch (IOException | RuntimeException e) {\n            if (%s) {\n                chunk.writePosition += record.capacity();\n            }\n'%m(29))
mk('SpillChunkStore.java',30,'sem limite de arquivos abertos','if (open.size() >= MAX_OPEN_FILES) {','if (!%s && open.size() >= MAX_OPEN_FILES) {'%m(30))
mk(N,31,'teto do número de faixas','if (lanes.size() < MAX_LANES) {','if (%s || lanes.size() < MAX_LANES) {'%m(31))
only=[int(x) for x in sys.argv[1:]] or sorted(names)
ex=''.join('''<execution><id>mut-%d</id><phase>test</phase><goals><goal>test</goal></goals><configuration><testFailureIgnore>true</testFailureIgnore><reportNameSuffix>mut%d</reportNameSuffix><systemPropertyVariables><spill.mut>%d</spill.mut></systemPropertyVariables></configuration></execution>'''%(n,n,n) for n in only)
p=D+'nishi-utils-ngrrd-cluster/pom.xml'; s=open(p,encoding='utf-8').read()
a='<artifactId>maven-surefire-plugin</artifactId>\n                <configuration>'
assert s.count(a)==1
s=s.replace(a,'<artifactId>maven-surefire-plugin</artifactId>\n                <executions><execution><id>default-test</id><phase>none</phase></execution>'+ex+'</executions>\n                <configuration>')
open(p,'w',encoding='utf-8').write(s)
open(S+'spr2-mut-names.txt','w').write('\n'.join('%d\t%s'%(n,names[n]) for n in sorted(names)))
