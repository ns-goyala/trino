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
package io.trino.sql.query;

import io.trino.Session;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.SystemSessionProperties.STREAMING_WINDOW_ORGANIZATION_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/**
 * End-to-end LAG/LEAD tests through the real optimizer pipeline — exercising
 * {@code AddSortForStreamingWindow} and the streaming operator selection in
 * {@code LocalExecutionPlanner} together, rather than unit-tested in isolation.
 */
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestStreamingWindowFunctions
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testLagAndLeadOverUnsortedInput()
    {
        // Input rows are NOT in (partition_key, order_key) order — this exercises
        // AddSortForStreamingWindow actually inserting the exchange+sort ahead of the
        // streaming operator, not just the trivial already-organized case.
        assertThat(assertions.query(
                """
                SELECT k, v,
                       LAG(v) OVER (PARTITION BY k ORDER BY v) AS lag_v,
                       LEAD(v) OVER (PARTITION BY k ORDER BY v) AS lead_v
                FROM (VALUES (1, 30), (2, 200), (1, 10), (2, 100), (1, 20)) AS t(k, v)
                ORDER BY k, v
                """))
                .matches(
                        """
                        VALUES
                            (1, 10, CAST(NULL AS INTEGER), 20),
                            (1, 20, 10, 30),
                            (1, 30, 20, CAST(NULL AS INTEGER)),
                            (2, 100, CAST(NULL AS INTEGER), 200),
                            (2, 200, 100, CAST(NULL AS INTEGER))
                        """);
    }

    @Test
    public void testLagWithExplicitOffsetIsCorrect()
    {
        // Explicit offset (lag(v, 2)) is excluded from the streaming path by
        // StreamingWindowEligibility and falls back to the general WindowOperator —
        // confirm that fallback still produces correct results.
        assertThat(assertions.query(
                """
                SELECT k, v, LAG(v, 2) OVER (PARTITION BY k ORDER BY v) AS lag_v
                FROM (VALUES (1, 30), (1, 10), (1, 20), (1, 40)) AS t(k, v)
                ORDER BY k, v
                """))
                .matches(
                        """
                        VALUES
                            (1, 10, CAST(NULL AS INTEGER)),
                            (1, 20, CAST(NULL AS INTEGER)),
                            (1, 30, 10),
                            (1, 40, 20)
                        """);
    }

    @Test
    public void testResultsMatchWithStreamingWindowOrganizationDisabled()
    {
        // Correctness must not depend on whether the streaming path is used — the same
        // unsorted input and query as testLagAndLeadOverUnsortedInput must produce the same
        // result with the feature flag off (AddSortForStreamingWindow disabled).
        Session disabled = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(STREAMING_WINDOW_ORGANIZATION_ENABLED, "false")
                .build();

        assertThat(assertions.query(
                disabled,
                """
                SELECT k, v,
                       LAG(v) OVER (PARTITION BY k ORDER BY v) AS lag_v,
                       LEAD(v) OVER (PARTITION BY k ORDER BY v) AS lead_v
                FROM (VALUES (1, 30), (2, 200), (1, 10), (2, 100), (1, 20)) AS t(k, v)
                ORDER BY k, v
                """))
                .matches(
                        """
                        VALUES
                            (1, 10, CAST(NULL AS INTEGER), 20),
                            (1, 20, 10, 30),
                            (1, 30, 20, CAST(NULL AS INTEGER)),
                            (2, 100, CAST(NULL AS INTEGER), 200),
                            (2, 200, 100, CAST(NULL AS INTEGER))
                        """);
    }
}
