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

    private DriverContext createDriverContext()
    {
        return TestingTaskContext.builder(executor, scheduledExecutor, TEST_SESSION)
                .build()
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }
}
