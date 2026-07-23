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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slices;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.WindowNode;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SystemSessionProperties.STREAMING_WINDOW_ORGANIZATION_ENABLED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.assertions.PlanMatchPattern.exchange;
import static io.trino.sql.planner.assertions.PlanMatchPattern.sort;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.assertions.PlanMatchPattern.window;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;
import static io.trino.sql.tree.SortItem.NullOrdering.FIRST;
import static io.trino.sql.tree.SortItem.NullOrdering.LAST;
import static io.trino.sql.tree.SortItem.Ordering.ASCENDING;
import static io.trino.sql.tree.SortItem.Ordering.DESCENDING;

public class TestAddSortForStreamingWindow
        extends BaseRuleTest
{
    @Test
    public void testFiresWhenInputNotOrganized()
    {
        ResolvedFunction lag = tester().getMetadata().resolveBuiltinFunction("lag", fromTypes(VARCHAR));
        tester().assertThat(new AddSortForStreamingWindow())
                .on(p -> {
                    Symbol partitionKey = p.symbol("partition_key", BIGINT);
                    Symbol orderKey = p.symbol("order_key", BIGINT);
                    Symbol value = p.symbol("value", VARCHAR);
                    Symbol lagResult = p.symbol("lag_result", VARCHAR);
                    OrderingScheme ordering = new OrderingScheme(
                            ImmutableList.of(orderKey),
                            ImmutableMap.of(orderKey, SortOrder.ASC_NULLS_LAST));
                    WindowNode.Function lagFn = new WindowNode.Function(
                            lag,
                            ImmutableList.of(new Reference(VARCHAR, "value")),
                            Optional.empty(),
                            DEFAULT_FRAME,
                            false,
                            false);
                    return p.window(
                            new DataOrganizationSpecification(ImmutableList.of(partitionKey), Optional.of(ordering)),
                            ImmutableMap.of(lagResult, lagFn),
                            p.values(partitionKey, orderKey, value));
                })
                .matches(window(_ -> {}, sort(exchange(LOCAL, values("partition_key", "order_key", "value")))));
    }

    @Test
    public void testFiresForLeadWhenInputNotOrganized()
    {
        ResolvedFunction lead = tester().getMetadata().resolveBuiltinFunction("lead", fromTypes(VARCHAR));
        tester().assertThat(new AddSortForStreamingWindow())
                .on(p -> {
                    Symbol partitionKey = p.symbol("partition_key", BIGINT);
                    Symbol orderKey = p.symbol("order_key", BIGINT);
                    Symbol value = p.symbol("value", VARCHAR);
                    Symbol leadResult = p.symbol("lead_result", VARCHAR);
                    OrderingScheme ordering = new OrderingScheme(
                            ImmutableList.of(orderKey),
                            ImmutableMap.of(orderKey, SortOrder.ASC_NULLS_LAST));
                    WindowNode.Function leadFn = new WindowNode.Function(
                            lead,
                            ImmutableList.of(new Reference(VARCHAR, "value")),
                            Optional.empty(),
                            DEFAULT_FRAME,
                            false,
                            false);
                    return p.window(
                            new DataOrganizationSpecification(ImmutableList.of(partitionKey), Optional.of(ordering)),
                            ImmutableMap.of(leadResult, leadFn),
                            p.values(partitionKey, orderKey, value));
                })
                .matches(window(_ -> {}, sort(exchange(LOCAL, values("partition_key", "order_key", "value")))));
    }

    @Test
    public void testFiresWithOverlappingPartitionAndOrderColumn()
    {
        // ORDER BY includes a column that's also a PARTITION BY column. The partition-loop
        // adds every partition column to the sort key first (ASC_NULLS_FIRST); the order-loop
        // must skip re-adding a column already covered by the partition, both to avoid a
        // redundant sort key and because OrderingScheme requires distinct sort symbols.
        ResolvedFunction lag = tester().getMetadata().resolveBuiltinFunction("lag", fromTypes(VARCHAR));
        tester().assertThat(new AddSortForStreamingWindow())
                .on(p -> {
                    Symbol partitionKey1 = p.symbol("partition_key1", BIGINT);
                    Symbol partitionKey2 = p.symbol("partition_key2", BIGINT);
                    Symbol orderKey = p.symbol("order_key", BIGINT);
                    Symbol value = p.symbol("value", VARCHAR);
                    Symbol lagResult = p.symbol("lag_result", VARCHAR);
                    // partition_key1 is also an ORDER BY column, with a direction (DESC_NULLS_LAST)
                    // that differs from the ASC_NULLS_FIRST the partition-loop would assign it —
                    // the partition-loop's assignment must win, and it must not appear twice.
                    OrderingScheme ordering = new OrderingScheme(
                            ImmutableList.of(partitionKey1, orderKey),
                            ImmutableMap.of(
                                    partitionKey1, SortOrder.DESC_NULLS_LAST,
                                    orderKey, SortOrder.DESC_NULLS_LAST));
                    WindowNode.Function lagFn = new WindowNode.Function(
                            lag,
                            ImmutableList.of(new Reference(VARCHAR, "value")),
                            Optional.empty(),
                            DEFAULT_FRAME,
                            false,
                            false);
                    return p.window(
                            new DataOrganizationSpecification(ImmutableList.of(partitionKey1, partitionKey2), Optional.of(ordering)),
                            ImmutableMap.of(lagResult, lagFn),
                            p.values(partitionKey1, partitionKey2, orderKey, value));
                })
                .matches(window(_ -> {}, sort(
                        ImmutableList.of(
                                sort("partition_key1", ASCENDING, FIRST),
                                sort("partition_key2", ASCENDING, FIRST),
                                sort("order_key", DESCENDING, LAST)),
                        exchange(LOCAL, values("partition_key1", "partition_key2", "order_key", "value")))));
    }

    @Test
    public void testDoesNotFireForRank()
    {
        ResolvedFunction rank = tester().getMetadata().resolveBuiltinFunction("rank", fromTypes());
        tester().assertThat(new AddSortForStreamingWindow())
                .on(p -> {
                    Symbol partitionKey = p.symbol("partition_key", BIGINT);
                    Symbol orderKey = p.symbol("order_key", BIGINT);
                    Symbol rankResult = p.symbol("rank_result", BIGINT);
                    OrderingScheme ordering = new OrderingScheme(
                            ImmutableList.of(orderKey),
                            ImmutableMap.of(orderKey, SortOrder.ASC_NULLS_LAST));
                    WindowNode.Function rankFn = new WindowNode.Function(
                            rank,
                            ImmutableList.of(),
                            Optional.empty(),
                            DEFAULT_FRAME,
                            false,
                            false);
                    return p.window(
                            new DataOrganizationSpecification(ImmutableList.of(partitionKey), Optional.of(ordering)),
                            ImmutableMap.of(rankResult, rankFn),
                            p.values(partitionKey, orderKey));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireForLagIgnoreNulls()
    {
        ResolvedFunction lag = tester().getMetadata().resolveBuiltinFunction("lag", fromTypes(VARCHAR));
        tester().assertThat(new AddSortForStreamingWindow())
                .on(p -> {
                    Symbol partitionKey = p.symbol("partition_key", BIGINT);
                    Symbol orderKey = p.symbol("order_key", BIGINT);
                    Symbol value = p.symbol("value", VARCHAR);
                    Symbol lagResult = p.symbol("lag_result", VARCHAR);
                    OrderingScheme ordering = new OrderingScheme(
                            ImmutableList.of(orderKey),
                            ImmutableMap.of(orderKey, SortOrder.ASC_NULLS_LAST));
                    WindowNode.Function lagFn = new WindowNode.Function(
                            lag,
                            ImmutableList.of(new Reference(VARCHAR, "value")),
                            Optional.empty(),
                            DEFAULT_FRAME,
                            /* ignoreNulls = */ true,
                            false);
                    return p.window(
                            new DataOrganizationSpecification(ImmutableList.of(partitionKey), Optional.of(ordering)),
                            ImmutableMap.of(lagResult, lagFn),
                            p.values(partitionKey, orderKey, value));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireForLagDistinct()
    {
        ResolvedFunction lag = tester().getMetadata().resolveBuiltinFunction("lag", fromTypes(VARCHAR));
        tester().assertThat(new AddSortForStreamingWindow())
                .on(p -> {
                    Symbol partitionKey = p.symbol("partition_key", BIGINT);
                    Symbol orderKey = p.symbol("order_key", BIGINT);
                    Symbol value = p.symbol("value", VARCHAR);
                    Symbol lagResult = p.symbol("lag_result", VARCHAR);
                    OrderingScheme ordering = new OrderingScheme(
                            ImmutableList.of(orderKey),
                            ImmutableMap.of(orderKey, SortOrder.ASC_NULLS_LAST));
                    WindowNode.Function lagFn = new WindowNode.Function(
                            lag,
                            ImmutableList.of(new Reference(VARCHAR, "value")),
                            Optional.empty(),
                            DEFAULT_FRAME,
                            false,
                            /* distinct = */ true);
                    return p.window(
                            new DataOrganizationSpecification(ImmutableList.of(partitionKey), Optional.of(ordering)),
                            ImmutableMap.of(lagResult, lagFn),
                            p.values(partitionKey, orderKey, value));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireForNonReferenceArgument()
    {
        // lag('literal') — argument is a constant, not a bare column reference. Real plans
        // never reach a WindowNode with a non-Reference argument (the analyzer would project
        // it into a symbol first), so this is tested at the rule level rather than through
        // LocalExecutionPlanner, which doesn't support non-Reference window function arguments
        // at all regardless of the streaming path.
        ResolvedFunction lag = tester().getMetadata().resolveBuiltinFunction("lag", fromTypes(VARCHAR));
        tester().assertThat(new AddSortForStreamingWindow())
                .on(p -> {
                    Symbol partitionKey = p.symbol("partition_key", BIGINT);
                    Symbol orderKey = p.symbol("order_key", BIGINT);
                    Symbol lagResult = p.symbol("lag_result", VARCHAR);
                    OrderingScheme ordering = new OrderingScheme(
                            ImmutableList.of(orderKey),
                            ImmutableMap.of(orderKey, SortOrder.ASC_NULLS_LAST));
                    WindowNode.Function lagFn = new WindowNode.Function(
                            lag,
                            ImmutableList.of(new Constant(VARCHAR, Slices.utf8Slice("literal"))),
                            Optional.empty(),
                            DEFAULT_FRAME,
                            false,
                            false);
                    return p.window(
                            new DataOrganizationSpecification(ImmutableList.of(partitionKey), Optional.of(ordering)),
                            ImmutableMap.of(lagResult, lagFn),
                            p.values(partitionKey, orderKey));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireForExplicitOffset()
    {
        // lag(value, 2) is the two-argument form — not eligible (only lag(value) is supported).
        ResolvedFunction lagOffset = tester().getMetadata().resolveBuiltinFunction("lag", fromTypes(VARCHAR, BIGINT));
        tester().assertThat(new AddSortForStreamingWindow())
                .on(p -> {
                    Symbol partitionKey = p.symbol("partition_key", BIGINT);
                    Symbol orderKey = p.symbol("order_key", BIGINT);
                    Symbol value = p.symbol("value", VARCHAR);
                    Symbol offset = p.symbol("offset", BIGINT);
                    Symbol lagResult = p.symbol("lag_result", VARCHAR);
                    OrderingScheme ordering = new OrderingScheme(
                            ImmutableList.of(orderKey),
                            ImmutableMap.of(orderKey, SortOrder.ASC_NULLS_LAST));
                    WindowNode.Function lagFn = new WindowNode.Function(
                            lagOffset,
                            ImmutableList.of(new Reference(VARCHAR, "value"), new Reference(BIGINT, "offset")),
                            Optional.empty(),
                            DEFAULT_FRAME,
                            false,
                            false);
                    return p.window(
                            new DataOrganizationSpecification(ImmutableList.of(partitionKey), Optional.of(ordering)),
                            ImmutableMap.of(lagResult, lagFn),
                            p.values(partitionKey, orderKey, value, offset));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireWhenAlreadyFullyOrganized()
    {
        ResolvedFunction lag = tester().getMetadata().resolveBuiltinFunction("lag", fromTypes(VARCHAR));
        tester().assertThat(new AddSortForStreamingWindow())
                .on(p -> {
                    Symbol partitionKey = p.symbol("partition_key", BIGINT);
                    Symbol orderKey = p.symbol("order_key", BIGINT);
                    Symbol value = p.symbol("value", VARCHAR);
                    Symbol lagResult = p.symbol("lag_result", VARCHAR);
                    OrderingScheme ordering = new OrderingScheme(
                            ImmutableList.of(orderKey),
                            ImmutableMap.of(orderKey, SortOrder.ASC_NULLS_LAST));
                    WindowNode.Function lagFn = new WindowNode.Function(
                            lag,
                            ImmutableList.of(new Reference(VARCHAR, "value")),
                            Optional.empty(),
                            DEFAULT_FRAME,
                            false,
                            false);
                    return p.window(
                            new DataOrganizationSpecification(ImmutableList.of(partitionKey), Optional.of(ordering)),
                            ImmutableMap.of(lagResult, lagFn),
                            ImmutableSet.of(partitionKey),
                            /* preSortedOrderPrefix = */ 1,
                            p.values(partitionKey, orderKey, value));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireWithoutOrderBy()
    {
        ResolvedFunction lag = tester().getMetadata().resolveBuiltinFunction("lag", fromTypes(VARCHAR));
        tester().assertThat(new AddSortForStreamingWindow())
                .on(p -> {
                    Symbol partitionKey = p.symbol("partition_key", BIGINT);
                    Symbol value = p.symbol("value", VARCHAR);
                    Symbol lagResult = p.symbol("lag_result", VARCHAR);
                    WindowNode.Function lagFn = new WindowNode.Function(
                            lag,
                            ImmutableList.of(new Reference(VARCHAR, "value")),
                            Optional.empty(),
                            DEFAULT_FRAME,
                            false,
                            false);
                    return p.window(
                            new DataOrganizationSpecification(ImmutableList.of(partitionKey), Optional.empty()),
                            ImmutableMap.of(lagResult, lagFn),
                            p.values(partitionKey, value));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireWithoutPartitionBy()
    {
        // Empty PARTITION BY — companion to testDoesNotFireWithoutOrderBy for the other
        // half of the rule's `partitionBy.isEmpty() || orderingScheme.isEmpty()` guard.
        ResolvedFunction lag = tester().getMetadata().resolveBuiltinFunction("lag", fromTypes(VARCHAR));
        tester().assertThat(new AddSortForStreamingWindow())
                .on(p -> {
                    Symbol orderKey = p.symbol("order_key", BIGINT);
                    Symbol value = p.symbol("value", VARCHAR);
                    Symbol lagResult = p.symbol("lag_result", VARCHAR);
                    OrderingScheme ordering = new OrderingScheme(
                            ImmutableList.of(orderKey),
                            ImmutableMap.of(orderKey, SortOrder.ASC_NULLS_LAST));
                    WindowNode.Function lagFn = new WindowNode.Function(
                            lag,
                            ImmutableList.of(new Reference(VARCHAR, "value")),
                            Optional.empty(),
                            DEFAULT_FRAME,
                            false,
                            false);
                    return p.window(
                            new DataOrganizationSpecification(ImmutableList.of(), Optional.of(ordering)),
                            ImmutableMap.of(lagResult, lagFn),
                            p.values(orderKey, value));
                })
                .doesNotFire();
    }

    @Test
    public void testDoesNotFireWhenSessionPropertyDisabled()
    {
        // isEnabled() gates this rule on STREAMING_WINDOW_ORGANIZATION_ENABLED — otherwise
        // identical to testFiresWhenInputNotOrganized, which confirms it fires when enabled.
        ResolvedFunction lag = tester().getMetadata().resolveBuiltinFunction("lag", fromTypes(VARCHAR));
        tester().assertThat(new AddSortForStreamingWindow())
                .setSystemProperty(STREAMING_WINDOW_ORGANIZATION_ENABLED, "false")
                .on(p -> {
                    Symbol partitionKey = p.symbol("partition_key", BIGINT);
                    Symbol orderKey = p.symbol("order_key", BIGINT);
                    Symbol value = p.symbol("value", VARCHAR);
                    Symbol lagResult = p.symbol("lag_result", VARCHAR);
                    OrderingScheme ordering = new OrderingScheme(
                            ImmutableList.of(orderKey),
                            ImmutableMap.of(orderKey, SortOrder.ASC_NULLS_LAST));
                    WindowNode.Function lagFn = new WindowNode.Function(
                            lag,
                            ImmutableList.of(new Reference(VARCHAR, "value")),
                            Optional.empty(),
                            DEFAULT_FRAME,
                            false,
                            false);
                    return p.window(
                            new DataOrganizationSpecification(ImmutableList.of(partitionKey), Optional.of(ordering)),
                            ImmutableMap.of(lagResult, lagFn),
                            p.values(partitionKey, orderKey, value));
                })
                .doesNotFire();
    }
}
