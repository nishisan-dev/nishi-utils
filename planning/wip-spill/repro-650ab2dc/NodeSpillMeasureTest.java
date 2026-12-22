package dev.nishisan.utils.oss.cluster.client;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import static org.junit.jupiter.api.Assertions.fail;

/** Medição temporária: tabelas na mensagem da falha. */
@Timeout(420)
class NodeSpillMeasureTest {
    @TempDir Path dir;

    @Test
    void tabela() throws Exception {
        NodeSpillRedirectProgressTest t = new NodeSpillRedirectProgressTest();
        t.tempDir = dir;
        StringBuilder out = new StringBuilder("\n");
        var healthy = NodeSpillRedirectProgressTest.healthyNode();
        out.append("MED saudavel ").append(t.run(healthy, () -> healthy.pending() == 0L)).append('\n');
        for (double share : new double[] {0.05, 0.5, 0.95}) {
            for (int period : new int[] {1, 4, 16}) {
                var m = NodeSpillRedirectProgressTest.stoppedNode(200, share, 1, period);
                out.append("MED parado x=" + share + " periodoB=" + period + " ")
                        .append(t.run(m, () -> m.redirectedPending() == 0L)).append('\n');
            }
        }
        for (int blocks : new int[] {100, 400, 800}) {
            var m = NodeSpillRedirectProgressTest.stoppedNode(blocks, 0.5, 1, 4);
            out.append("MED parado x=0.5 blocos=" + blocks + " ")
                    .append(t.run(m, () -> m.redirectedPending() == 0L)).append('\n');
        }
        var many = NodeSpillRedirectProgressTest.stoppedNode(200, 0.5, 10, 4);
        out.append("MED parado x=0.5 series=10 ").append(t.run(many, () -> many.redirectedPending() == 0L)).append('\n');
        for (double fill : new double[] {0.40, 0.44, 0.46, 0.47, 0.48, 0.50, 0.75}) {
            var m = NodeSpillRedirectProgressTest.stoppedNode(Integer.MAX_VALUE, 0.2, 1, 1);
            m.nodeB.capacity = 100;
            m.fillTo(1L << 20, fill);
            m.stepBudget = 3_000L;
            out.append("MED teto uso=" + fill + " ").append(t.run(m, () -> m.redirectedDelivered > 0L)).append('\n');
        }
        fail(out.toString());
    }
}
