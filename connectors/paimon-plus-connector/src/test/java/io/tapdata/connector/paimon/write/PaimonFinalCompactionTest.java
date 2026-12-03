package io.tapdata.connector.paimon.write;

import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PaimonFinalCompactionTest {
    @Test
    void confirmedBusinessCommitWithStateSaveFailureMustNotBeRepreparedOnClose() throws Exception {
        PaimonBucketWriterStrategy strategy = mock(PaimonBucketWriterStrategy.class);
        PaimonTableCommitter committer = mock(PaimonTableCommitter.class);
        IOException failure = new IOException("identifier persistence failed");
        PaimonTableWriteContext context = new PaimonTableWriteContext("default.t", "t", "user",
                strategy, committer, null, Collections.emptyList(), 7,
                identifier -> { assertEquals(8, identifier); throw failure; });
        List<CommitMessage> messages = Collections.singletonList(compactionMessage());
        when(strategy.prepareCommit(7)).thenReturn(messages);

        assertSame(failure, assertThrows(IOException.class, context::commit));
        assertFalse(context.hasPendingCommit(), "已确认提交不能作为未知 pending 重放");
        context.close();
        assertTrue(context.cleanupComplete());
        context.close();
        verify(committer).commit(7, messages);
        verify(committer, never()).filterAndCommit(anyMap());
        verify(strategy).prepareCommit(7);
    }

    @Test
    void idleCloseMustNotPrepareCommitOrAdvanceIdentifier() throws Exception {
        Fixture fixture = new Fixture();
        fixture.context.close();
        fixture.context.close();

        verify(fixture.strategy, never()).prepareCommit(anyLong());
        verify(fixture.committer, never()).commit(anyLong(), anyList());
        verify(fixture.strategy).close();
        assertEquals(-1, fixture.saved.get());
        assertTrue(fixture.context.cleanupComplete());
    }

    @Test
    void businessCommitMustRecoverTheExactEnvelopeWithoutPreparingAgainOnClose() throws Exception {
        Fixture f = new Fixture();
        List<CommitMessage> messages = Collections.singletonList(compactionMessage());
        when(f.strategy.prepareCommit(7)).thenReturn(messages);
        doThrow(new RuntimeException("response lost")).when(f.committer).commit(7, messages);
        when(f.committer.filterAndCommit(anyMap())).thenAnswer(call -> {
            java.util.Map<Long, List<CommitMessage>> envelope = call.getArgument(0);
            assertSame(messages, envelope.get(7L));
            return 0;
        });
        f.context.commit();
        f.context.close();
        verify(f.strategy).prepareCommit(7);
        assertEquals(8, f.saved.get());
        assertFalse(f.context.hasPendingCommit());
    }

    @Test
    void unknownBusinessCommitMustStayPendingWithoutRetryOnClose() throws Exception {
        Fixture f = new Fixture();
        List<CommitMessage> messages = Collections.singletonList(compactionMessage());
        when(f.strategy.prepareCommit(7)).thenReturn(messages);
        RuntimeException direct = new RuntimeException("commit unknown");
        RuntimeException recovery = new RuntimeException("confirmation unavailable");
        doThrow(direct).when(f.committer).commit(7, messages);
        when(f.committer.filterAndCommit(anyMap())).thenThrow(recovery);
        assertSame(recovery, assertThrows(RuntimeException.class, f.context::commit));
        assertTrue(f.context.hasPendingCommit());

        f.context.close();
        assertTrue(f.context.hasPendingCommit());
        assertEquals(-1, f.saved.get());
        verify(f.committer).commit(7, messages);
        verify(f.committer).filterAndCommit(anyMap());
    }

    static CommitMessage compactionMessage() {
        return new CommitMessageImpl(BinaryRow.EMPTY_ROW, 0, 1, DataIncrement.emptyIncrement(),
                new CompactIncrement(Collections.singletonList(mock(DataFileMeta.class)),
                        Collections.singletonList(mock(DataFileMeta.class)), Collections.emptyList()));
    }

    private static class Fixture {
        final PaimonBucketWriterStrategy strategy = mock(PaimonBucketWriterStrategy.class);
        final PaimonTableCommitter committer = mock(PaimonTableCommitter.class);
        final AtomicLong saved = new AtomicLong(-1);
        final PaimonTableWriteContext context = new PaimonTableWriteContext("default.t", "t", "user",
                strategy, committer, null, Collections.emptyList(), 7, saved::set);
    }
}
