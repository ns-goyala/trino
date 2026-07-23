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
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.type.BlockTypeOperators;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;

import java.util.ArrayDeque;
import java.util.IdentityHashMap;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/**
 * Streaming operator for window queries where every function is a no-IGNORE-NULLS LAG or LEAD
 * with a constant, non-negative offset. Unlike {@link WindowOperator}, this operator never
 * materialises an entire partition. Memory is O(maxOffset × rowSize).
 * <p>
 * Preconditions (enforced by the caller in LocalExecutionPlanner):
 * <ul>
 *   <li>Input is already fully partitioned and sorted.</li>
 *   <li>No IGNORE NULLS on any function.</li>
 *   <li>Constant, non-negative offset on each function.</li>
 * </ul>
 */
public class StreamingValueWindowOperator
        implements Operator
{
    // -------------------------------------------------------------------------
    // Factory
    // -------------------------------------------------------------------------

    public static final class StreamingValueWindowOperatorFactory
            implements OperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final List<Type> sourceTypes;
        private final List<Integer> outputChannels;
        private final List<StreamingWindowFunctionDefinition> windowFunctionDefinitions;
        private final List<Integer> partitionChannels;
        private final BlockTypeOperators blockTypeOperators;
        private boolean closed;

        public StreamingValueWindowOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                List<Type> sourceTypes,
                List<Integer> outputChannels,
                List<StreamingWindowFunctionDefinition> windowFunctionDefinitions,
                List<Integer> partitionChannels,
                BlockTypeOperators blockTypeOperators)
        {
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.sourceTypes = ImmutableList.copyOf(requireNonNull(sourceTypes, "sourceTypes is null"));
            this.outputChannels = ImmutableList.copyOf(requireNonNull(outputChannels, "outputChannels is null"));
            this.windowFunctionDefinitions = ImmutableList.copyOf(requireNonNull(windowFunctionDefinitions, "windowFunctionDefinitions is null"));
            this.partitionChannels = ImmutableList.copyOf(requireNonNull(partitionChannels, "partitionChannels is null"));
            this.blockTypeOperators = requireNonNull(blockTypeOperators, "blockTypeOperators is null");
        }

        @Override
        public Operator createOperator(DriverContext driverContext)
        {
            checkState(!closed, "Factory is already closed");
            OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, planNodeId, StreamingValueWindowOperator.class.getSimpleName());
            return new StreamingValueWindowOperator(
                    operatorContext,
                    sourceTypes,
                    outputChannels,
                    windowFunctionDefinitions,
                    partitionChannels,
                    blockTypeOperators);
        }

        @Override
        public void noMoreOperators()
        {
            closed = true;
        }

        @Override
        public OperatorFactory duplicate()
        {
            return new StreamingValueWindowOperatorFactory(
                    operatorId,
                    planNodeId,
                    sourceTypes,
                    outputChannels,
                    windowFunctionDefinitions,
                    partitionChannels,
                    blockTypeOperators);
        }
    }

    // -------------------------------------------------------------------------
    // Function descriptor
    // -------------------------------------------------------------------------

    /**
     * Describes one LAG or LEAD function for the streaming operator.
     * All channel numbers are source-layout channel numbers.
     */
    public record StreamingWindowFunctionDefinition(
            int valueChannel,
            int defaultChannel,
            int offset,
            boolean lag,
            Type outputType)
    {
        public StreamingWindowFunctionDefinition
        {
            requireNonNull(outputType, "outputType is null");
            checkArgument(offset >= 0, "offset must be non-negative");
        }
    }

    // -------------------------------------------------------------------------
    // Operator fields
    // -------------------------------------------------------------------------

    private final OperatorContext operatorContext;
    private final int[] outputChannels;
    private final List<Type> outputTypes;
    private final List<StreamingWindowFunctionDefinition> functions;
    private final int[] partitionChannels;
    private final BlockPositionIsIdentical[] partitionComparators;
    private final int maxLagOffset;
    private final int maxLeadOffset;
    private final LocalMemoryContext memoryContext;
    private final PageBuilder pageBuilder;

    // LAG ring buffer: circular array of (page, position) references.
    // lagRing[lagRingHead] is the slot that will be overwritten next.
    // lagRing[(lagRingHead - 1 + maxLagOffset) % maxLagOffset] is the most recent row.
    // Capacity = maxLagOffset; valid entries = lagRingFilled.
    private final Page[] lagRingPages;
    private final int[] lagRingPositions;
    private int lagRingHead;
    private int lagRingFilled;

    // LEAD look-ahead: rows received but not yet emitted.
    // We hold up to maxLeadOffset rows in a deque of LeadSegment (contiguous page runs),
    // plus the current "to-emit" row at the front. When leadQueueSize > maxLeadOffset,
    // the oldest row is popped and emitted.
    private final ArrayDeque<LeadSegment> leadSegments = new ArrayDeque<>();
    private int leadQueueSize; // number of rows buffered in leadSegments

    // True while draining the lead queue at partition-end or finish(). When the
    // pageBuilder fills up mid-drain we set this flag and resume on the next getOutput() call.
    private boolean drainPending;

    // Current partition key row (single-row Page, used for partition change detection)
    private Page currentPartitionKey;

    // Input page being processed and current position within it
    private Page pendingInput;
    private int pendingPosition;

    // Finished state
    private boolean finishing;
    private boolean finished;

    // -------------------------------------------------------------------------
    // Lead buffering helper
    // -------------------------------------------------------------------------

    // Stores one page and the range of row positions within it that are queued.
    private record LeadSegment(Page page, int fromPosition, int toPosition) {}

    // -------------------------------------------------------------------------
    // Constructor
    // -------------------------------------------------------------------------

    public StreamingValueWindowOperator(
            OperatorContext operatorContext,
            List<Type> sourceTypes,
            List<Integer> outputChannelsList,
            List<StreamingWindowFunctionDefinition> windowFunctionDefinitions,
            List<Integer> partitionChannelsList,
            BlockTypeOperators blockTypeOperators)
    {
        this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
        this.outputChannels = outputChannelsList.stream().mapToInt(Integer::intValue).toArray();
        this.functions = ImmutableList.copyOf(windowFunctionDefinitions);
        this.partitionChannels = partitionChannelsList.stream().mapToInt(Integer::intValue).toArray();

        ImmutableList.Builder<Type> outputTypesBuilder = ImmutableList.builder();
        for (int channel : outputChannels) {
            outputTypesBuilder.add(sourceTypes.get(channel));
        }
        for (StreamingWindowFunctionDefinition def : functions) {
            outputTypesBuilder.add(def.outputType());
        }
        this.outputTypes = outputTypesBuilder.build();

        this.partitionComparators = new BlockPositionIsIdentical[partitionChannels.length];
        for (int i = 0; i < partitionChannels.length; i++) {
            partitionComparators[i] = blockTypeOperators.getIdenticalOperator(sourceTypes.get(partitionChannels[i]));
        }

        int maxLag = 0;
        int maxLead = 0;
        for (StreamingWindowFunctionDefinition def : functions) {
            if (def.lag()) {
                maxLag = Math.max(maxLag, def.offset());
            }
            else {
                maxLead = Math.max(maxLead, def.offset());
            }
        }
        this.maxLagOffset = maxLag;
        this.maxLeadOffset = maxLead;

        this.lagRingPages = maxLag > 0 ? new Page[maxLag] : new Page[0];
        this.lagRingPositions = maxLag > 0 ? new int[maxLag] : new int[0];

        this.pageBuilder = new PageBuilder(outputTypes);
        this.memoryContext = operatorContext.aggregateUserMemoryContext().newLocalMemoryContext(StreamingValueWindowOperator.class.getSimpleName());
    }

    // -------------------------------------------------------------------------
    // Operator interface
    // -------------------------------------------------------------------------

    @Override
    public OperatorContext getOperatorContext()
    {
        return operatorContext;
    }

    @Override
    public boolean needsInput()
    {
        return !finishing && pendingInput == null;
    }

    @Override
    public void addInput(Page page)
    {
        checkState(!finishing, "Operator is already finishing");
        checkState(pendingInput == null, "previous page not yet consumed");
        pendingInput = page;
        pendingPosition = 0;
    }

    @Override
    public void finish()
    {
        finishing = true;
    }

    @Override
    public boolean isFinished()
    {
        return finished;
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        return NOT_BLOCKED;
    }

    @Override
    public Page getOutput()
    {
        if (finished) {
            return null;
        }

        if (pendingInput != null) {
            processInputPage();
        }

        // Resume or start draining the LEAD queue at partition-end / finish.
        // drainPending is set when a drain was interrupted by a full pageBuilder.
        if (drainPending || (finishing && pendingInput == null && leadQueueSize > 0)) {
            boolean wasPartitionBoundaryDrain = drainPending && pendingInput != null;
            drainPending = false;
            drainLeadQueue(true);
            // If this was a mid-input partition-boundary drain and it completed,
            // reset the old partition state so processInputPage can start the new one.
            if (!drainPending && wasPartitionBoundaryDrain) {
                resetPartitionState();
            }
        }

        if (!pageBuilder.isEmpty() && (pageBuilder.isFull() || (finishing && pendingInput == null && !drainPending))) {
            Page result = pageBuilder.build();
            pageBuilder.reset();
            updateMemory();
            if (finishing && pendingInput == null && leadQueueSize == 0) {
                finished = true;
            }
            return result;
        }

        if (finishing && pendingInput == null && leadQueueSize == 0 && pageBuilder.isEmpty()) {
            finished = true;
        }

        return null;
    }

    // -------------------------------------------------------------------------
    // Per-page processing
    // -------------------------------------------------------------------------

    private void processInputPage()
    {
        Page page = pendingInput;
        int count = page.getPositionCount();

        while (pendingPosition < count) {
            int position = pendingPosition;

            // Partition change check
            if (currentPartitionKey != null && !samePartition(page, position)) {
                // Flush remaining LEAD buffer with nulls for the old partition.
                // drainLeadQueue may stop early (drainPending=true) if the page fills up;
                // in that case we break out and let getOutput() resume the drain before
                // processing more input rows.
                drainLeadQueue(true);
                if (drainPending) {
                    break;
                }
                resetPartitionState();
            }
            if (currentPartitionKey == null) {
                currentPartitionKey = page.getSingleValuePage(position);
            }

            if (maxLeadOffset > 0) {
                // Buffer this row; emit only when we have maxLeadOffset rows ahead
                enqueueLeadRow(page, position);
                if (leadQueueSize > maxLeadOffset) {
                    emitLeadRow(false);
                }
            }
            else {
                // LAG only: emit immediately
                emitRowDirect(page, position, false);
                advanceLagRing(page, position);
            }

            pendingPosition++;

            if (pageBuilder.isFull()) {
                break;
            }
        }

        if (pendingPosition >= count) {
            pendingInput = null;
        }

        updateMemory();
    }

    // -------------------------------------------------------------------------
    // Lead queue management
    // -------------------------------------------------------------------------

    /**
     * Add a row to the lead look-ahead queue.
     * We store (pageRef, position) pairs — no data copy.
     */
    private void enqueueLeadRow(Page page, int position)
    {
        // Store the segment: reuse last segment if it's the same page and positions are contiguous
        if (!leadSegments.isEmpty()) {
            LeadSegment last = leadSegments.peekLast();
            if (last.page() == page && last.toPosition() == position) {
                leadSegments.pollLast();
                leadSegments.addLast(new LeadSegment(page, last.fromPosition(), position + 1));
            }
            else {
                leadSegments.addLast(new LeadSegment(page, position, position + 1));
            }
        }
        else {
            leadSegments.addLast(new LeadSegment(page, position, position + 1));
        }
        leadQueueSize++;
    }

    /**
     * Emit the oldest row from the lead queue.
     *
     * @param pastPartitionEnd if true, any LEAD look-ahead beyond the current buffer is null/default
     */
    private void emitLeadRow(boolean pastPartitionEnd)
    {
        // Pop the oldest row from the front of leadSegments
        LeadSegment seg = leadSegments.peekFirst();
        int emitPosition = seg.fromPosition();
        Page emitPage = seg.page();

        if (seg.fromPosition() + 1 >= seg.toPosition()) {
            leadSegments.pollFirst();
        }
        else {
            leadSegments.pollFirst();
            leadSegments.addFirst(new LeadSegment(emitPage, emitPosition + 1, seg.toPosition()));
        }
        leadQueueSize--;

        // At this point, the lead queue contains the next `leadQueueSize` rows after emitPosition.
        // For LEAD(col, offset): the row at index offset-1 (0-based) in the remaining queue.
        emitRowDirect(emitPage, emitPosition, pastPartitionEnd);
        advanceLagRing(emitPage, emitPosition);
    }

    /**
     * Drain rows from the lead queue. Stops early if the pageBuilder fills up,
     * setting {@link #drainPending} so the next {@link #getOutput()} call resumes.
     */
    private void drainLeadQueue(boolean pastPartitionEnd)
    {
        while (leadQueueSize > 0) {
            if (pageBuilder.isFull()) {
                drainPending = true;
                return;
            }
            emitLeadRow(pastPartitionEnd);
        }
    }

    // -------------------------------------------------------------------------
    // Row emission
    // -------------------------------------------------------------------------

    /**
     * Write one output row into the pageBuilder.
     *
     * @param sourcePage the page containing the row to emit
     * @param sourcePosition the position within sourcePage
     * @param pastPartitionEnd for LEAD: whether we are beyond the partition boundary
     */
    private void emitRowDirect(Page sourcePage, int sourcePosition, boolean pastPartitionEnd)
    {
        pageBuilder.declarePosition();

        // Pass-through columns
        for (int i = 0; i < outputChannels.length; i++) {
            int channel = outputChannels[i];
            Block block = sourcePage.getBlock(channel);
            pageBuilder.getBlockBuilder(i).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(sourcePosition));
        }

        // Window function columns
        int baseIndex = outputChannels.length;
        for (int f = 0; f < functions.size(); f++) {
            StreamingWindowFunctionDefinition def = functions.get(f);
            BlockBuilder bb = pageBuilder.getBlockBuilder(baseIndex + f);
            if (def.lag()) {
                writeLag(def, sourcePage, sourcePosition, bb);
            }
            else {
                writeLead(def, sourcePage, sourcePosition, pastPartitionEnd, bb);
            }
        }
    }

    private void writeLag(StreamingWindowFunctionDefinition def, Page sourcePage, int sourcePosition, BlockBuilder output)
    {
        int offset = def.offset();
        if (offset == 0) {
            appendFromPage(sourcePage, sourcePosition, def.valueChannel(), output);
            return;
        }
        if (offset > lagRingFilled) {
            writeDefault(def, sourcePage, sourcePosition, output);
            return;
        }
        // Ring entry `offset` positions back from the most-recently-added entry.
        // Most recent is at (lagRingHead - 1 + maxLagOffset) % maxLagOffset.
        // offset steps back from there: (lagRingHead - offset + maxLagOffset) % maxLagOffset
        int idx = (lagRingHead - offset + maxLagOffset) % maxLagOffset;
        appendFromPage(lagRingPages[idx], lagRingPositions[idx], def.valueChannel(), output);
    }

    private void writeLead(StreamingWindowFunctionDefinition def, Page sourcePage, int sourcePosition, boolean pastPartitionEnd, BlockBuilder output)
    {
        int offset = def.offset();
        if (offset == 0) {
            appendFromPage(sourcePage, sourcePosition, def.valueChannel(), output);
            return;
        }
        // leadSegments now contains the rows *after* the emitted row (oldest already removed).
        // The row at lead-offset is at 0-based index (offset-1) in leadSegments.
        if (offset > leadQueueSize) {
            writeDefault(def, sourcePage, sourcePosition, output);
            return;
        }
        // Walk the lead segments to find the (offset-1)-th row (0-based)
        int remaining = offset; // remaining > 0
        for (LeadSegment seg : leadSegments) {
            int segLen = seg.toPosition() - seg.fromPosition();
            if (remaining <= segLen) {
                int pos = seg.fromPosition() + (remaining - 1);
                appendFromPage(seg.page(), pos, def.valueChannel(), output);
                return;
            }
            remaining -= segLen;
        }
        writeDefault(def, sourcePage, sourcePosition, output);
    }

    private void writeDefault(StreamingWindowFunctionDefinition def, Page sourcePage, int sourcePosition, BlockBuilder output)
    {
        if (def.defaultChannel() >= 0) {
            appendFromPage(sourcePage, sourcePosition, def.defaultChannel(), output);
        }
        else {
            output.appendNull();
        }
    }

    private static void appendFromPage(Page page, int position, int channel, BlockBuilder output)
    {
        Block block = page.getBlock(channel);
        output.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
    }

    // -------------------------------------------------------------------------
    // LAG ring
    // -------------------------------------------------------------------------

    private void advanceLagRing(Page page, int position)
    {
        if (maxLagOffset == 0) {
            return;
        }
        lagRingPages[lagRingHead] = page;
        lagRingPositions[lagRingHead] = position;
        lagRingHead = (lagRingHead + 1) % maxLagOffset;
        if (lagRingFilled < maxLagOffset) {
            lagRingFilled++;
        }
    }

    // -------------------------------------------------------------------------
    // Partition change detection
    // -------------------------------------------------------------------------

    private boolean samePartition(Page page, int position)
    {
        for (int i = 0; i < partitionChannels.length; i++) {
            int channel = partitionChannels[i];
            Block currentBlock = currentPartitionKey.getBlock(channel);
            Block newBlock = page.getBlock(channel);
            if (!partitionComparators[i].isIdentical(currentBlock, 0, newBlock, position)) {
                return false;
            }
        }
        return true;
    }

    private void resetPartitionState()
    {
        currentPartitionKey = null;
        lagRingHead = 0;
        lagRingFilled = 0;
        for (int i = 0; i < lagRingPages.length; i++) {
            lagRingPages[i] = null;
        }
        leadSegments.clear();
        leadQueueSize = 0;
    }

    // -------------------------------------------------------------------------
    // Memory accounting
    // -------------------------------------------------------------------------

    private void updateMemory()
    {
        // Sum retained bytes of unique pages held by the lag ring and lead segments.
        // Use identity comparison (System.identityHashCode / reference equality) to avoid
        // double-counting multiple ring slots that point to the same source page.
        IdentityHashMap<Page, Void> seen = new IdentityHashMap<>();
        long bytes = 0;
        for (int i = 0; i < lagRingFilled; i++) {
            int idx = (lagRingHead - lagRingFilled + maxLagOffset + i) % maxLagOffset;
            Page p = lagRingPages[idx];
            if (p != null && seen.put(p, null) == null) {
                bytes += p.getRetainedSizeInBytes();
            }
        }
        for (LeadSegment seg : leadSegments) {
            if (seen.put(seg.page(), null) == null) {
                bytes += seg.page().getRetainedSizeInBytes();
            }
        }
        // Include the single-value partition-key page and the output PageBuilder, which retain
        // memory while rows accumulate before getOutput() flushes them.
        if (currentPartitionKey != null && seen.put(currentPartitionKey, null) == null) {
            bytes += currentPartitionKey.getRetainedSizeInBytes();
        }
        bytes += pageBuilder.getRetainedSizeInBytes();
        memoryContext.setBytes(bytes);
    }
}
