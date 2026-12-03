package io.tapdata.connector.paimon.fs;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.AsyncPositionOutputStream;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileIOLoader;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.options.Options;
import org.apache.paimon.fs.RemoteIterator;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

/** Retains unpublished output paths until their raw streams and asynchronous writers have closed. */
public final class PaimonGuardedFileIO implements FileIO {
    private static final long serialVersionUID = 1L;
    private static final ThreadLocal<Outputs> CURRENT = new ThreadLocal<>();
    private final Path warehouse;
    private FileIO delegate;

    private PaimonGuardedFileIO(Path warehouse) {
        this.warehouse = warehouse;
    }

    public static CatalogContext wrapCatalog(Options options, org.apache.hadoop.conf.Configuration hadoop) {
        Path path = new Path(options.get("warehouse"));
        if (path.toUri().getScheme() == null) {
            options.set("warehouse", java.nio.file.Paths.get(path.toString()).toUri().toString());
        }
        return CatalogContext.create(options, hadoop, new Loader(), null);
    }

    @Override public void configure(CatalogContext context) {
        try { delegate = FileIO.get(warehouse, CatalogContext.create(context.options(), context.hadoopConf())); }
        catch (IOException failure) { throw new UncheckedIOException(failure); }
    }

    @Override public PositionOutputStream newOutputStream(Path path, boolean overwrite) throws IOException {
        Outputs outputs = CURRENT.get();
        if (outputs == null || !outputs.covers(path)) {
            if (outputs != null) { outputs.uncovered = true; }
            return delegate.newOutputStream(path, overwrite);
        }
        GuardedOutput stream = new GuardedOutput(outputs, delegate, delegate.newOutputStream(path, overwrite),
                path, overwrite);
        outputs.open.add(stream);
        return stream;
    }

    @Override public boolean isObjectStore() { return delegate.isObjectStore(); }
    @Override public void setRuntimeContext(Map<String, String> options) { delegate.setRuntimeContext(options); }
    @Override public SeekableInputStream newInputStream(Path path) throws IOException { return delegate.newInputStream(path); }
    @Override public FileStatus getFileStatus(Path path) throws IOException { return delegate.getFileStatus(path); }
    @Override public FileStatus[] listStatus(Path path) throws IOException { return delegate.listStatus(path); }
    @Override public FileStatus[] listFiles(Path path, boolean recursive) throws IOException { return delegate.listFiles(path, recursive); }
    @Override public RemoteIterator<FileStatus> listFilesIterative(Path path, boolean recursive) throws IOException {
        return delegate.listFilesIterative(path, recursive);
    }
    @Override public FileStatus[] listDirectories(Path path) throws IOException { return delegate.listDirectories(path); }
    @Override public boolean exists(Path path) throws IOException { return delegate.exists(path); }
    @Override public boolean delete(Path path, boolean recursive) throws IOException { return delegate.delete(path, recursive); }
    @Override public boolean mkdirs(Path path) throws IOException { return delegate.mkdirs(path); }
    @Override public boolean rename(Path src, Path dst) throws IOException { return delegate.rename(src, dst); }
    @Override public boolean tryToWriteAtomic(Path path, String content) throws IOException { return delegate.tryToWriteAtomic(path, content); }
    @Override public void overwriteFileUtf8(Path path, String content) throws IOException { delegate.overwriteFileUtf8(path, content); }
    @Override public void overwriteHintFile(Path path, String content) throws IOException { delegate.overwriteHintFile(path, content); }
    @Override public Optional<String> readOverwrittenFileUtf8(Path path) throws IOException { return delegate.readOverwrittenFileUtf8(path); }
    @Override public void close() throws IOException { delegate.close(); }

    private static final class Loader implements FileIOLoader {
        private static final long serialVersionUID = 1L;
        @Override public String getScheme() { return "tapdata-guarded"; }
        @Override public FileIO load(Path path) { return new PaimonGuardedFileIO(path); }
    }

    public static final class Outputs {
        private final URI table;
        private final boolean covered;
        private final Set<GuardedOutput> open = ConcurrentHashMap.newKeySet();
        private final Set<GuardedOutput> aborted = ConcurrentHashMap.newKeySet();
        private volatile boolean used;
        private volatile boolean uncovered;

        public Outputs(Path table, boolean covered) {
            this.table = table.toUri();
            this.covered = covered;
        }

        public <T> T track(Callable<T> action) throws Exception {
            used = true;
            Outputs previous = CURRENT.get();
            CURRENT.set(this);
            try { return action.call(); }
            finally {
                if (previous == null) { CURRENT.remove(); }
                else { CURRENT.set(previous); }
            }
        }

        private boolean covers(Path path) {
            URI candidate = path.toUri();
            String base = table.getPath();
            String prefix = base.endsWith("/") ? base : base + '/';
            return Objects.equals(table.getScheme(), candidate.getScheme())
                    && Objects.equals(table.getAuthority(), candidate.getAuthority())
                    && candidate.getPath().startsWith(prefix);
        }

        /** Caller has stopped all producers of new outputs, including the writer and compact worker. */
        public boolean closeResidualStreams() throws IOException {
            IOException failure = null;
            Set<GuardedOutput> residual = new LinkedHashSet<>(open);
            residual.addAll(aborted);
            for (GuardedOutput stream : residual) { stream.stopResidualWrites(); }
            for (GuardedOutput stream : residual) {
                try { stream.closeResidual(); }
                catch (IOException error) {
                    if (failure == null) { failure = error; }
                    else if (error != failure) { failure.addSuppressed(error); }
                }
            }
            if (failure != null) { throw failure; }
            return !used || (covered && !uncovered && open.isEmpty() && aborted.isEmpty());
        }
    }

    private static final class GuardedOutput extends PositionOutputStream
            implements AsyncPositionOutputStream.LifecycleListener {
        private final Outputs outputs;
        private final FileIO fileIO;
        private final PositionOutputStream delegate;
        private final Path path;
        private final boolean overwrite;
        private volatile boolean sealed;
        private Runnable abortAsyncWriter;
        private Future<?> asyncWriter;
        private boolean closed;
        private IOException closeFailure;

        private GuardedOutput(Outputs outputs, FileIO fileIO, PositionOutputStream delegate,
                Path path, boolean overwrite) {
            this.outputs = outputs;
            this.fileIO = fileIO;
            this.delegate = delegate;
            this.path = path;
            this.overwrite = overwrite;
        }

        private void stopResidualWrites() {
            if (abortAsyncWriter != null) { abortAsyncWriter.run(); }
            else { sealed = true; }
        }

        private void checkWritable() throws IOException {
            if (sealed) { throw new IOException("Paimon output sealed during stop: " + path); }
        }

        @Override public synchronized long getPos() throws IOException { checkWritable(); return delegate.getPos(); }
        @Override public synchronized void write(int value) throws IOException { checkWritable(); delegate.write(value); }
        @Override public synchronized void write(byte[] value) throws IOException { checkWritable(); delegate.write(value); }
        @Override public synchronized void write(byte[] value, int offset, int length) throws IOException {
            checkWritable();
            delegate.write(value, offset, length);
        }
        @Override public synchronized void flush() throws IOException { checkWritable(); delegate.flush(); }

        @Override
        public void onAsyncStart(Runnable abort, Future<?> writer) {
            abortAsyncWriter = abort;
            asyncWriter = writer;
        }

        @Override
        public void onAsyncAbort() {
            // SingleFileWriter may try to delete before the background stream publishes on close.
            // Keep the path even if the native writer closes its raw stream before teardown starts.
            outputs.aborted.add(this);
        }

        private void closeResidual() throws IOException {
            // Wait outside the stream monitor: the native writer closes the raw stream itself.
            if (asyncWriter != null) {
                try { asyncWriter.get(); }
                catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted waiting for an aborted Paimon output " + path, interrupted);
                }
                catch (ExecutionException failure) {
                    throw new IOException("Aborted Paimon output failed " + path, failure.getCause());
                }
            }
            close();
            // Native data writers create a unique path with overwrite=false and close it
            // before producing a commit message. A residual file has no published envelope.
            if (!overwrite && !fileIO.delete(path, false) && fileIO.exists(path)) {
                throw new IOException("Could not remove aborted Paimon output " + path);
            }
            outputs.aborted.remove(this);
        }

        @Override public synchronized void close() throws IOException {
            if (closeFailure != null) { throw closeFailure; }
            if (!closed) {
                try {
                    delegate.close();
                    closed = true;
                    outputs.open.remove(this);
                } catch (IOException failure) {
                    closeFailure = failure;
                    throw failure;
                }
            }
        }
    }
}
