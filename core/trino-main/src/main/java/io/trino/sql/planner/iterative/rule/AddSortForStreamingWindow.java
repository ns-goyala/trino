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
import io.trino.Session;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.optimizations.StreamingWindowEligibility;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.trino.SystemSessionProperties.isStreamingWindowOrganizationEnabled;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.Patterns.window;

/**
 * For a {@link WindowNode} whose window functions are all eligible for the streaming LAG/LEAD
 * operator (see {@link StreamingWindowEligibility}) but whose input is not already fully
 * pre-partitioned and pre-sorted, inserts a partitioning LocalExchange + Sort below the node
 * so the streaming operator can be selected during local execution planning.
 *
 * Rewrite:
 *
 *     WindowNode (preP ⊊ partitionBy and/or preS < orderBy.size())
 *     └── source
 *
 *   becomes
 *
 *     WindowNode (preP = partitionBy, preS = orderBy.size())
 *     └── SortNode  ordered by partitionBy ++ orderBy
 *         └── ExchangeNode (LOCAL, HASH on partitionBy)
 *             └── source
 *
 * The LocalExchange guarantees per-driver partition affinity (so a streaming pass sees every
 * row of a partition contiguously). The Sort gives the streaming operator the contract it
 * requires: rows arrive in partition-key + order-key order.
 *
 * This rule MUST run after {@code AddLocalExchanges}, because that pass would otherwise reject
 * plans containing local exchanges.
 */
public class AddSortForStreamingWindow
        implements Rule<WindowNode>
{
    private static final Pattern<WindowNode> PATTERN = window();

    @Override
    public boolean isEnabled(Session session)
    {
        return isStreamingWindowOrganizationEnabled(session);
    }

    @Override
    public Pattern<WindowNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Result apply(WindowNode node, Captures captures, Context context)
    {
        List<Symbol> partitionBy = node.getPartitionBy();
        // Streaming LAG/LEAD requires a non-empty PARTITION BY and ORDER BY — without ORDER BY
        // the window has no meaningful "previous row".
        if (partitionBy.isEmpty() || node.getOrderingScheme().isEmpty()) {
            return Result.empty();
        }
        if (!StreamingWindowEligibility.allFunctionsAreStreamable(node)) {
            return Result.empty();
        }

        OrderingScheme orderingScheme = node.getOrderingScheme().get();

        // Skip if input is already fully organized — otherwise we'd loop forever inserting the same
        // Sort + Exchange.
        boolean fullyPartitioned = node.getPrePartitionedInputs().containsAll(partitionBy);
        boolean fullySorted = node.getPreSortedOrderPrefix() >= orderingScheme.orderBy().size();
        if (fullyPartitioned && fullySorted) {
            return Result.empty();
        }

        // Build a sort whose prefix is the partition columns followed by the window's ORDER BY.
        // Partition columns come first (ASC NULLS FIRST is fine — null partition keys sit together)
        // so rows of the same partition are contiguous; the window's order columns supply the
        // intra-partition ordering the streaming operator expects.
        ImmutableList.Builder<Symbol> sortColumns = ImmutableList.builder();
        Map<Symbol, SortOrder> sortOrders = new LinkedHashMap<>();
        ImmutableSet.Builder<Symbol> seen = ImmutableSet.builder();
        for (Symbol partitionColumn : partitionBy) {
            sortColumns.add(partitionColumn);
            sortOrders.put(partitionColumn, SortOrder.ASC_NULLS_FIRST);
        }
        ImmutableSet<Symbol> partitionSet = ImmutableSet.copyOf(partitionBy);
        seen.addAll(partitionBy);
        for (Symbol orderColumn : orderingScheme.orderBy()) {
            if (partitionSet.contains(orderColumn)) {
                // A column appearing both in partitionBy and orderBy is fully determined by the
                // partition key — adding it again to the sort is a no-op. Skip to keep the sort
                // contract clean (duplicate sort symbols are rejected by OrderingScheme).
                continue;
            }
            sortColumns.add(orderColumn);
            sortOrders.put(orderColumn, orderingScheme.ordering(orderColumn));
        }

        OrderingScheme combinedOrdering = new OrderingScheme(sortColumns.build(), ImmutableMap.copyOf(sortOrders));

        PlanNode source = node.getSource();
        ExchangeNode localExchange = ExchangeNode.partitionedExchange(
                context.getIdAllocator().getNextId(),
                LOCAL,
                source,
                partitionBy);

        SortNode sort = new SortNode(
                context.getIdAllocator().getNextId(),
                localExchange,
                combinedOrdering,
                /* partial = */ false);

        WindowNode rewritten = new WindowNode(
                node.getId(),
                sort,
                node.getSpecification(),
                node.getWindowFunctions(),
                ImmutableSet.copyOf(partitionBy),
                orderingScheme.orderBy().size());

        return Result.ofPlanNode(rewritten);
    }
}
