/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import io.trino.RowPagesBuilder;
import io.trino.operator.StreamingValueWindowOperator.StreamingValueWindowOperatorFactory;
import io.trino.operator.StreamingValueWindowOperator.StreamingWindowFunctionDefinition;
import io.trino.spi.Page;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedResult;
import io.trino.testing.TestingTaskContext;
import io.trino.type.BlockTypeOperators;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.operator.OperatorAssertion.assertOperatorEquals;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestStreamingValueWindowOperator
{
    private static final BlockTypeOperators BLOCK_TYPE_OPERATORS = new BlockTypeOperators(new TypeOperators());

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    private final ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    public void testLagOffset1SinglePartition()
    {
        // Input: col0 = partition key, col1 = value
        // LAG(col1, 1) over (partition by col0 order by col1)
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .row(1L, 30L)
                .build();

        // valueChannel=1, defaultChannel=-1, offset=1, lag=true
        StreamingWindowFunctionDefinition lagDef = new StreamingWindowFunctionDefinition(1, -1, 1, true, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),         // pass-through both columns
                ImmutableList.of(lagDef),
                ImmutableList.of(0),            // partition on col0
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, null)   // first row in partition: no lag
                .row(1L, 20L, 10L)
                .row(1L, 30L, 20L)
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    @Test
    public void testLagOffset1MultiPartition()
    {
        // Two partitions: rows with col0=1 and col0=2
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .row(2L, 100L)
                .row(2L, 200L)
                .build();

        StreamingWindowFunctionDefinition lagDef = new StreamingWindowFunctionDefinition(1, -1, 1, true, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(lagDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, null)
                .row(1L, 20L, 10L)
                .row(2L, 100L, null)  // new partition: lag resets
                .row(2L, 200L, 100L)
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    @Test
    public void testLagOffset2()
    {
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .row(1L, 30L)
                .row(1L, 40L)
                .build();

        // LAG(col1, 2)
        StreamingWindowFunctionDefinition lagDef = new StreamingWindowFunctionDefinition(1, -1, 2, true, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(lagDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, null)  // offset=2, only 0 rows back
                .row(1L, 20L, null)  // offset=2, only 1 row back
                .row(1L, 30L, 10L)
                .row(1L, 40L, 20L)
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    @Test
    public void testLagWithDefault()
    {
        // LAG(col1, 1, col2) — use col2 as default when no history
        // Input: col0=partition, col1=value, col2=default
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, 99L)
                .row(1L, 20L, 88L)
                .row(1L, 30L, 77L)
                .build();

        StreamingWindowFunctionDefinition lagDef = new StreamingWindowFunctionDefinition(1, 2, 1, true, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT, BIGINT),
                ImmutableList.of(0, 1, 2),
                ImmutableList.of(lagDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, 99L, 99L)  // no lag history → use default col2=99
                .row(1L, 20L, 88L, 10L)
                .row(1L, 30L, 77L, 20L)
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    @Test
    public void testLagOffset0()
    {
        // LAG(col1, 0) is the current row value
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .build();

        StreamingWindowFunctionDefinition lagDef = new StreamingWindowFunctionDefinition(1, -1, 0, true, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(lagDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, 10L)
                .row(1L, 20L, 20L)
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    @Test
    public void testMultipleLagFunctions()
    {
        // Two LAG functions with different offsets on the same partition
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .row(1L, 30L)
                .row(1L, 40L)
                .build();

        // LAG(col1, 1) and LAG(col1, 2)
        StreamingWindowFunctionDefinition lag1 = new StreamingWindowFunctionDefinition(1, -1, 1, true, BIGINT);
        StreamingWindowFunctionDefinition lag2 = new StreamingWindowFunctionDefinition(1, -1, 2, true, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(lag1, lag2),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, null, null)
                .row(1L, 20L, 10L, null)
                .row(1L, 30L, 20L, 10L)
                .row(1L, 40L, 30L, 20L)
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    @Test
    public void testPartitionBoundaryAcrossPage()
    {
        // Partition change happens in the middle of a page
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .row(2L, 100L)  // new partition mid-page
                .row(2L, 200L)
                .build();

        StreamingWindowFunctionDefinition lagDef = new StreamingWindowFunctionDefinition(1, -1, 1, true, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(lagDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, null)
                .row(1L, 20L, 10L)
                .row(2L, 100L, null)
                .row(2L, 200L, 100L)
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    // -------------------------------------------------------------------------
    // LEAD
    // -------------------------------------------------------------------------

    @Test
    public void testLeadOffset1SinglePartition()
    {
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .row(1L, 30L)
                .build();

        // valueChannel=1, defaultChannel=-1, offset=1, lag=false (LEAD)
        StreamingWindowFunctionDefinition leadDef = new StreamingWindowFunctionDefinition(1, -1, 1, false, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(leadDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, 20L)
                .row(1L, 20L, 30L)
                .row(1L, 30L, null)  // last row in partition: no lookahead
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    @Test
    public void testLeadOffset1MultiPartition()
    {
        // Partition change must drain the buffered LEAD row with a null/default
        // rather than reaching into the next partition's rows.
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .row(2L, 100L)
                .row(2L, 200L)
                .build();

        StreamingWindowFunctionDefinition leadDef = new StreamingWindowFunctionDefinition(1, -1, 1, false, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(leadDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, 20L)
                .row(1L, 20L, null)  // partition 1 ends: no lookahead into partition 2
                .row(2L, 100L, 200L)
                .row(2L, 200L, null)
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    @Test
    public void testLeadOffset2()
    {
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .row(1L, 30L)
                .row(1L, 40L)
                .build();

        // LEAD(col1, 2)
        StreamingWindowFunctionDefinition leadDef = new StreamingWindowFunctionDefinition(1, -1, 2, false, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(leadDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, 30L)
                .row(1L, 20L, 40L)
                .row(1L, 30L, null)  // offset=2, only 1 row ahead
                .row(1L, 40L, null)  // offset=2, 0 rows ahead
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    @Test
    public void testLeadWithDefault()
    {
        // LEAD(col1, 1, col2) — use col2 as default when there's no row ahead
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, 99L)
                .row(1L, 20L, 88L)
                .row(1L, 30L, 77L)
                .build();

        StreamingWindowFunctionDefinition leadDef = new StreamingWindowFunctionDefinition(1, 2, 1, false, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT, BIGINT),
                ImmutableList.of(0, 1, 2),
                ImmutableList.of(leadDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, 99L, 20L)
                .row(1L, 20L, 88L, 30L)
                .row(1L, 30L, 77L, 77L)  // no row ahead → use this row's own default col2=77
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    @Test
    public void testLeadOffset0()
    {
        // LEAD(col1, 0) is the current row value
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .build();

        StreamingWindowFunctionDefinition leadDef = new StreamingWindowFunctionDefinition(1, -1, 0, false, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(leadDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, 10L)
                .row(1L, 20L, 20L)
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    @Test
    public void testMultipleLeadFunctions()
    {
        // Two LEAD functions with different offsets on the same partition
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .row(1L, 30L)
                .row(1L, 40L)
                .build();

        StreamingWindowFunctionDefinition lead1 = new StreamingWindowFunctionDefinition(1, -1, 1, false, BIGINT);
        StreamingWindowFunctionDefinition lead2 = new StreamingWindowFunctionDefinition(1, -1, 2, false, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(lead1, lead2),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, 20L, 30L)
                .row(1L, 20L, 30L, 40L)
                .row(1L, 30L, 40L, null)
                .row(1L, 40L, null, null)
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    @Test
    public void testLagAndLeadCombined()
    {
        // A single operator computing both LAG and LEAD for the same partition.
        // This exercises advanceLagRing being invoked from emitLeadRow (not the
        // LAG-only immediate-emit branch), since any LEAD forces delayed emission.
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .row(1L, 30L)
                .build();

        StreamingWindowFunctionDefinition lagDef = new StreamingWindowFunctionDefinition(1, -1, 1, true, BIGINT);
        StreamingWindowFunctionDefinition leadDef = new StreamingWindowFunctionDefinition(1, -1, 1, false, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(lagDef, leadDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT, BIGINT)
                .row(1L, 10L, null, 20L)
                .row(1L, 20L, 10L, 30L)
                .row(1L, 30L, 20L, null)
                .build();

        assertOperatorEquals(factory, driverContext, input, expected);
    }

    // -------------------------------------------------------------------------
    // Memory accounting
    // -------------------------------------------------------------------------

    @Test
    public void testMemoryReleasedAfterFinish()
    {
        // LEAD offset larger than the partition size: nothing is emitted until finish()
        // drains the buffered rows, so retained memory must be observably non-zero while
        // rows are buffered, and back to zero once the operator is fully drained.
        StreamingWindowFunctionDefinition leadDef = new StreamingWindowFunctionDefinition(1, -1, 5, false, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(leadDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        Operator operator = factory.createOperator(driverContext);

        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 10L)
                .row(1L, 20L)
                .row(1L, 30L)
                .build();

        assertThat(operator.needsInput()).isTrue();
        operator.addInput(input.get(0));
        assertThat(operator.getOutput()).isNull();  // buffered, offset(5) > rows seen so far — nothing to emit yet

        long bufferedBytes = operator.getOperatorContext().getOperatorStats().getUserMemoryReservation().toBytes();
        assertThat(bufferedBytes)
                .as("buffered rows should be reflected in reported memory")
                .isGreaterThan(0);

        operator.finish();
        Page output = null;
        while (!operator.isFinished()) {
            Page page = operator.getOutput();
            if (page != null) {
                assertThat(output).isNull();
                output = page;
            }
        }

        assertThat(output).isNotNull();
        assertThat(output.getPositionCount()).isEqualTo(3);
        // A drained, empty PageBuilder still retains a small baseline allocation for reuse,
        // so memory isn't reported as exactly zero — only that the buffered-row cost is gone.
        assertThat(operator.getOperatorContext().getOperatorStats().getUserMemoryReservation().toBytes())
                .as("memory should drop once buffered rows are drained")
                .isLessThan(bufferedBytes);
    }

    // -------------------------------------------------------------------------
    // Large-scale: forces a partition-boundary LEAD drain to span multiple
    // getOutput() calls (pageBuilder fills up mid-drain, drainPending resumes it).
    // -------------------------------------------------------------------------

    @Test
    public void testLargeOffsetLeadForcesMultiPageDrainAcrossPartitionBoundary()
    {
        int partition1Size = 50_000;
        // Offset larger than partition1Size: no row in partition 1 is ever emitted during
        // steady-state processing — the entire partition is emitted in one drainLeadQueue
        // call triggered by the partition-2 boundary, which is large enough to overflow a
        // single output page and force getOutput() to resume the drain across multiple calls.
        int offset = partition1Size + 10_000;

        RowPagesBuilder inputBuilder = rowPagesBuilder(BIGINT, BIGINT);
        for (int i = 0; i < partition1Size; i++) {
            inputBuilder.row(1L, (long) i);
        }
        inputBuilder.row(2L, 9000L);
        inputBuilder.row(2L, 9001L);
        List<Page> input = inputBuilder.build();

        StreamingWindowFunctionDefinition leadDef = new StreamingWindowFunctionDefinition(1, -1, offset, false, BIGINT);

        StreamingValueWindowOperatorFactory factory = new StreamingValueWindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(leadDef),
                ImmutableList.of(0),
                BLOCK_TYPE_OPERATORS);

        DriverContext driverContext = createDriverContext();
        MaterializedResult.Builder expectedBuilder = resultBuilder(driverContext.getSession(), BIGINT, BIGINT, BIGINT);
        for (int i = 0; i < partition1Size; i++) {
            // offset exceeds even the full partition size, so every LEAD value is null
            expectedBuilder.row(1L, (long) i, null);
        }
        expectedBuilder.row(2L, 9000L, null);
        expectedBuilder.row(2L, 9001L, null);

        assertOperatorEquals(factory, driverContext, input, expectedBuilder.build());
    }

    private DriverContext createDriverContext()
    {
        return TestingTaskContext.builder(executor, scheduledExecutor, TEST_SESSION)
                .build()
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }
}
