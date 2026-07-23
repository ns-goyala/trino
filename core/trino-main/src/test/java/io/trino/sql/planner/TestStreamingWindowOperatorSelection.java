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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.OperatorFactory;
import io.trino.operator.StreamingValueWindowOperator.StreamingValueWindowOperatorFactory;
import io.trino.operator.TaskContext;
import io.trino.operator.WindowOperator.WindowOperatorFactory;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.analyzer.TypeDescriptorProvider;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.LocalExecutionPlanner.LocalExecutionPlan;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.testing.PageConsumerOperator.PageConsumerOutputFactory;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/**
 * Tests that {@link LocalExecutionPlanner} selects {@link StreamingValueWindowOperatorFactory}
 * for eligible LAG/LEAD window nodes and falls back to {@link WindowOperatorFactory} for others.
 */
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestStreamingWindowOperatorSelection
{
    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;

    // Resolved functions — looked up once at setup
    private ResolvedFunction lagVarchar;       // lag(varchar)
    private ResolvedFunction lagVarcharOffset; // lag(varchar, bigint)
    private ResolvedFunction leadVarchar;      // lead(varchar)
    private ResolvedFunction rankFunction;     // rank()

    // Symbols used in plans
    private Symbol partitionKey; // bigint
    private Symbol orderKey;     // bigint
    private Symbol valueCol;     // varchar
    private Symbol offsetCol;    // bigint — variable offset for non-const test

    @BeforeAll
    public void setUp()
    {
        executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduler-%s"));

        lagVarchar = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(
                "lag",
                TypeDescriptorProvider.fromTypes(VARCHAR));
        lagVarcharOffset = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(
                "lag",
                TypeDescriptorProvider.fromTypes(VARCHAR, BIGINT));
        leadVarchar = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(
                "lead",
                TypeDescriptorProvider.fromTypes(VARCHAR));
        rankFunction = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(
                "rank",
                ImmutableList.of());

        partitionKey = new Symbol(BIGINT, "partition_key");
        orderKey = new Symbol(BIGINT, "order_key");
        valueCol = new Symbol(VARCHAR, "value_col");
        offsetCol = new Symbol(BIGINT, "offset_col");
    }

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    // -------------------------------------------------------------------------
    // Cases that SHOULD use StreamingValueWindowOperatorFactory
    // -------------------------------------------------------------------------

    @Test
    public void testLagDefaultOffsetUsesStreamingOperator()
    {
        // lag(varchar) — implicit offset 1, fully pre-partitioned and pre-sorted
        WindowNode.Function lagFn = lagFunction(lagVarchar, valueCol, false);
        WindowNode windowNode = buildWindowNode(
                ImmutableMap.of(new Symbol(VARCHAR, "lag_result"), lagFn),
                /* prePartitioned= */ true,
                /* preSorted= */ true);

        assertOperatorType(windowNode, StreamingValueWindowOperatorFactory.class);
    }

    @Test
    public void testMultipleLagFunctionsUseStreamingOperator()
    {
        // Two lag functions on the same node — both qualify
        WindowNode.Function lag1 = lagFunction(lagVarchar, valueCol, false);
        WindowNode.Function lag2 = lagFunction(lagVarchar, valueCol, false);
        WindowNode windowNode = buildWindowNode(
                ImmutableMap.of(
                        new Symbol(VARCHAR, "lag1"), lag1,
                        new Symbol(VARCHAR, "lag2"), lag2),
                /* prePartitioned= */ true,
                /* preSorted= */ true);

        assertOperatorType(windowNode, StreamingValueWindowOperatorFactory.class);
    }

    @Test
    public void testLeadDefaultOffsetUsesStreamingOperator()
    {
        // lead(varchar) — implicit offset 1, fully pre-partitioned and pre-sorted.
        // lagFunction() builds any implicit-offset single-arg window function; the
        // lag/lead distinction comes entirely from which ResolvedFunction is passed in.
        WindowNode.Function leadFn = lagFunction(leadVarchar, valueCol, false);
        WindowNode windowNode = buildWindowNode(
                ImmutableMap.of(new Symbol(VARCHAR, "lead_result"), leadFn),
                /* prePartitioned= */ true,
                /* preSorted= */ true);

        assertOperatorType(windowNode, StreamingValueWindowOperatorFactory.class);
    }

    @Test
    public void testLagAndLeadCombinedUseStreamingOperator()
    {
        // LAG and LEAD sharing the same node — both qualify together
        WindowNode.Function lagFn = lagFunction(lagVarchar, valueCol, false);
        WindowNode.Function leadFn = lagFunction(leadVarchar, valueCol, false);
        WindowNode windowNode = buildWindowNode(
                ImmutableMap.of(
                        new Symbol(VARCHAR, "lag_result"), lagFn,
                        new Symbol(VARCHAR, "lead_result"), leadFn),
                /* prePartitioned= */ true,
                /* preSorted= */ true);

        assertOperatorType(windowNode, StreamingValueWindowOperatorFactory.class);
    }

    // -------------------------------------------------------------------------
    // Cases that MUST fall back to WindowOperatorFactory
    // -------------------------------------------------------------------------

    @Test
    public void testLagIgnoreNullsFallsBackToWindowOperator()
    {
        // IGNORE NULLS — streaming path disabled
        WindowNode.Function lagFn = lagFunction(lagVarchar, valueCol, true);
        WindowNode windowNode = buildWindowNode(
                ImmutableMap.of(new Symbol(VARCHAR, "lag_result"), lagFn),
                /* prePartitioned= */ true,
                /* preSorted= */ true);

        assertOperatorType(windowNode, WindowOperatorFactory.class);
    }

    @Test
    public void testLagExplicitOffsetFallsBackToWindowOperator()
    {
        // Any explicit offset (lag(value, offset)) is unsupported — only the single-arg lag(value)
        // / lead(value) form with implicit offset = 1 is eligible for the streaming path.
        WindowNode.Function lagFn = new WindowNode.Function(
                lagVarcharOffset,
                ImmutableList.of(
                        new Reference(VARCHAR, valueCol.name()),
                        new Reference(BIGINT, offsetCol.name())),
                Optional.empty(),
                WindowNode.Frame.DEFAULT_FRAME,
                false,
                false);
        WindowNode windowNode = buildWindowNode(
                ImmutableMap.of(new Symbol(VARCHAR, "lag_result"), lagFn),
                /* prePartitioned= */ true,
                /* preSorted= */ true);

        assertOperatorType(windowNode, WindowOperatorFactory.class);
    }

    @Test
    public void testLagDistinctFallsBackToWindowOperator()
    {
        // DISTINCT — streaming path disabled
        WindowNode.Function lagFn = new WindowNode.Function(
                lagVarchar,
                ImmutableList.of(new Reference(VARCHAR, valueCol.name())),
                Optional.empty(),
                WindowNode.Frame.DEFAULT_FRAME,
                false,
                /* distinct= */ true);
        WindowNode windowNode = buildWindowNode(
                ImmutableMap.of(new Symbol(VARCHAR, "lag_result"), lagFn),
                /* prePartitioned= */ true,
                /* preSorted= */ true);

        assertOperatorType(windowNode, WindowOperatorFactory.class);
    }

    @Test
    public void testRankFunctionFallsBackToWindowOperator()
    {
        // rank() — not LAG/LEAD
        WindowNode.Function rankFn = new WindowNode.Function(
                rankFunction,
                ImmutableList.of(),
                Optional.empty(),
                WindowNode.Frame.DEFAULT_FRAME,
                false,
                false);
        WindowNode windowNode = buildWindowNode(
                ImmutableMap.of(new Symbol(BIGINT, "rank_result"), rankFn),
                /* prePartitioned= */ true,
                /* preSorted= */ true);

        assertOperatorType(windowNode, WindowOperatorFactory.class);
    }

    @Test
    public void testNotPrePartitionedFallsBackToWindowOperator()
    {
        // Input is NOT pre-partitioned — streaming path requires pre-partitioning
        WindowNode.Function lagFn = lagFunction(lagVarchar, valueCol, false);
        WindowNode windowNode = buildWindowNode(
                ImmutableMap.of(new Symbol(VARCHAR, "lag_result"), lagFn),
                /* prePartitioned= */ false,
                /* preSorted= */ true);

        assertOperatorType(windowNode, WindowOperatorFactory.class);
    }

    @Test
    public void testNotPreSortedFallsBackToWindowOperator()
    {
        // Input is pre-partitioned but NOT pre-sorted — streaming path requires both
        WindowNode.Function lagFn = lagFunction(lagVarchar, valueCol, false);
        WindowNode windowNode = buildWindowNode(
                ImmutableMap.of(new Symbol(VARCHAR, "lag_result"), lagFn),
                /* prePartitioned= */ true,
                /* preSorted= */ false);

        assertOperatorType(windowNode, WindowOperatorFactory.class);
    }

    @Test
    public void testMixedLagAndRankFallsBackToWindowOperator()
    {
        // LAG + RANK in the same node — RANK disqualifies the whole node
        WindowNode.Function lagFn = lagFunction(lagVarchar, valueCol, false);
        WindowNode.Function rankFn = new WindowNode.Function(
                rankFunction,
                ImmutableList.of(),
                Optional.empty(),
                WindowNode.Frame.DEFAULT_FRAME,
                false,
                false);
        WindowNode windowNode = buildWindowNode(
                ImmutableMap.of(
                        new Symbol(VARCHAR, "lag_result"), lagFn,
                        new Symbol(BIGINT, "rank_result"), rankFn),
                /* prePartitioned= */ true,
                /* preSorted= */ true);

        assertOperatorType(windowNode, WindowOperatorFactory.class);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private WindowNode.Function lagFunction(ResolvedFunction resolvedFn, Symbol valueSymbol, boolean ignoreNulls)
    {
        // Implicit-offset lag(value) — a single value argument, offset defaults to 1.
        return new WindowNode.Function(
                resolvedFn,
                ImmutableList.of(new Reference(valueSymbol.type(), valueSymbol.name())),
                Optional.empty(),
                WindowNode.Frame.DEFAULT_FRAME,
                ignoreNulls,
                false);
    }

    /**
     * Builds a WindowNode whose source is an empty ValuesNode.
     * prePartitioned=true sets prePartitionedInputs = {partitionKey} and preSortedOrderPrefix = 1.
     */
    private WindowNode buildWindowNode(
            ImmutableMap<Symbol, WindowNode.Function> functions,
            boolean prePartitioned,
            boolean preSorted)
    {
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();

        List<Symbol> sourceSymbols = ImmutableList.of(partitionKey, orderKey, valueCol, offsetCol);
        PlanNode source = new ValuesNode(idAllocator.getNextId(), sourceSymbols);

        OrderingScheme orderingScheme = new OrderingScheme(
                ImmutableList.of(orderKey),
                ImmutableMap.of(orderKey, SortOrder.ASC_NULLS_LAST));

        DataOrganizationSpecification spec = new DataOrganizationSpecification(
                ImmutableList.of(partitionKey),
                Optional.of(orderingScheme));

        ImmutableSet<Symbol> prePartitionedInputs = prePartitioned
                ? ImmutableSet.of(partitionKey)
                : ImmutableSet.of();
        // preSortedOrderPrefix > 0 requires all partition symbols to be pre-partitioned
        int preSortedOrderPrefix = (prePartitioned && preSorted) ? 1 : 0;

        return new WindowNode(
                idAllocator.getNextId(),
                source,
                spec,
                ImmutableMap.copyOf(functions),
                prePartitionedInputs,
                preSortedOrderPrefix);
    }

    private void assertOperatorType(WindowNode windowNode, Class<? extends OperatorFactory> expectedFactory)
    {
        LocalExecutionPlanner planner = createTestingPlanner();

        TaskStateMachine taskStateMachine = new TaskStateMachine(
                TaskId.valueOf("query.0.0.0"),
                executor);
        TaskContext taskContext = TestingTaskContext.createTaskContext(
                executor,
                scheduledExecutor,
                TEST_SESSION,
                taskStateMachine);

        List<Symbol> outputSymbols = windowNode.getOutputSymbols();

        LocalExecutionPlan plan = planner.plan(
                taskContext,
                windowNode,
                outputSymbols,
                ImmutableList.of(),
                new PageConsumerOutputFactory(_ -> (_ -> {})));

        // The window operator factory is in the same pipeline as the ValuesNode.
        // Walk all factories and find the one for the WindowNode.
        boolean found = plan.getDriverFactories().stream()
                .flatMap(df -> df.getOperatorFactories().stream())
                .anyMatch(expectedFactory::isInstance);

        assertThat(found)
                .as("Expected to find %s in driver factories, but got: %s",
                        expectedFactory.getSimpleName(),
                        plan.getDriverFactories().stream()
                                .flatMap(df -> df.getOperatorFactories().stream())
                                .map(f -> f.getClass().getSimpleName())
                                .toList())
                .isTrue();
    }
}
