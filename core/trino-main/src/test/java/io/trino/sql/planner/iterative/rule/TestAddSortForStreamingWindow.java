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
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.WindowNode;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.assertions.PlanMatchPattern.exchange;
import static io.trino.sql.planner.assertions.PlanMatchPattern.sort;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.assertions.PlanMatchPattern.window;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;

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
}
