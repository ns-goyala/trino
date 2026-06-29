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
package io.trino.sql.planner.optimizations;

import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionKind;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.plan.WindowNode;

import java.util.List;

import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;

/**
 * Shared check that decides whether a {@link WindowNode}'s window functions are eligible
 * for execution by {@code StreamingValueWindowOperator}.
 *
 * Only the single-argument forms of {@code lag(value)} / {@code lead(value)} are supported —
 * i.e. implicit offset = 1 with no explicit default value. This keeps the eligibility check
 * purely structural (no constant-folding through projections) and matches the only shape we
 * target today.
 */
public final class StreamingWindowEligibility
{
    private static final CatalogSchemaFunctionName LAG_NAME = builtinFunctionName("lag");
    private static final CatalogSchemaFunctionName LEAD_NAME = builtinFunctionName("lead");

    private StreamingWindowEligibility() {}

    /**
     * Returns true when every window function on {@code node} is an implicit-offset
     * {@code lag} / {@code lead} call with no {@code IGNORE NULLS}.
     *
     * Does NOT check the input organization (pre-partitioned / pre-sorted) — callers that
     * care about that check those properties separately.
     */
    public static boolean allFunctionsAreStreamable(WindowNode node)
    {
        if (node.getWindowFunctions().isEmpty()) {
            return false;
        }
        for (WindowNode.Function function : node.getWindowFunctions().values()) {
            if (!isStreamable(function)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isStreamable(WindowNode.Function function)
    {
        if (function.isIgnoreNulls()) {
            return false;
        }
        if (function.isDistinct()) {
            return false;
        }
        ResolvedFunction resolved = function.getResolvedFunction();
        if (resolved.functionKind() != FunctionKind.WINDOW) {
            return false;
        }
        CatalogSchemaFunctionName name = resolved.signature().getName();
        if (!name.equals(LAG_NAME) && !name.equals(LEAD_NAME)) {
            return false;
        }
        List<Expression> arguments = function.getArguments();
        // Only the single-argument lag(value) / lead(value) form is supported — offset defaults to 1
        // and there is no default value.
        if (arguments.size() != 1) {
            return false;
        }
        return arguments.get(0) instanceof Reference;
    }
}
