package org.example;

import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.MappedByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Reads a CSV edge list with columns startId,startLabel,edgeLabel,endId,endLabel and
 * produces a compact disk representation with ID mapping and CSR arrays.
 */
public class GraphStorage {

    public static final ByteOrder STORAGE_BYTE_ORDER = ByteOrder.LITTLE_ENDIAN;
    /**
     * Upper bound of edges kept in memory before spilling to disk (tunable).
     * 5 million edges ~ 60 MB for three ints per edge, keeps us under 6 GB.
     */
    private static final int MAX_EDGES_IN_MEMORY = 5_000_000;
    private static final String NODE_MAPPING_FILE = "node_mapping.csv";
    private static final String EDGE_LABEL_DICT_FILE = "edge_label_dict.csv";
    private static final String CSR_ROW_PTR_FILE = "csr_row_ptr.bin";
    private static final String CSR_COL_IDX_FILE = "csr_col_idx.bin";
    private static final String CSR_EDGE_LABEL_FILE = "csr_edge_label.bin";
    private static final String ID_DATA_FILE = "id_data.bin";
    private static final String ID_BLOCK_INDEX_FILE = "id_blocks.idx";
    private static final int ID_BLOCK_SIZE = 4096;
    private static final int ID_CACHE_SIZE = 100_000;

    // Loaded CSR state for query
    private final long[] rowPtr;
    private final MappedByteBuffer colBuf;
    private final MappedByteBuffer labelBuf;
    private final int nodeCount;
    private final int edgeCount;
    private final List<BlockIndexEntry> idBlocks;
    private final FileChannel idDataChannel;
    private final long idDataSize;
    private final LruCache<String, Integer> idCache;

    private GraphStorage(long[] rowPtr,
                         MappedByteBuffer colBuf,
                         MappedByteBuffer labelBuf,
                         int nodeCount,
                         int edgeCount,
                         List<BlockIndexEntry> idBlocks,
                         FileChannel idDataChannel,
                         long idDataSize) {
        this.rowPtr = rowPtr;
        this.colBuf = colBuf;
        this.labelBuf = labelBuf;
        this.nodeCount = nodeCount;
        this.edgeCount = edgeCount;
        this.idBlocks = idBlocks;
        this.idDataChannel = idDataChannel;
        this.idDataSize = idDataSize;
        this.idCache = new LruCache<>(ID_CACHE_SIZE);
    }

    /**
    * Build from CSV into outputDir and return a query-ready GraphStorage.
    */
    public static GraphStorage buildFromCsv(String csvPath, String outputDir) throws IOException {
        Path csv = Path.of(csvPath);
        Path outDir = Path.of(outputDir);
        Files.createDirectories(outDir);

        Map<String, Integer> nodeIdToIndex = new HashMap<>();
        Map<String, String> nodeLabels = new HashMap<>();
        Map<String, Integer> edgeLabelDict = new HashMap<>();
        List<EdgeRecord> buffer = new ArrayList<>(MAX_EDGES_IN_MEMORY + 1024);
        List<Path> runs = new ArrayList<>();
        long totalEdges = 0L;
        Path tempDir = Files.createTempDirectory(outDir, "graph-runs-");

        try (BufferedReader reader = Files.newBufferedReader(csv)) {
            String line;
            boolean headerSkipped = false;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                if (!headerSkipped && looksLikeHeader(line)) {
                    headerSkipped = true;
                    continue;
                }
                String[] parts = line.split(",", -1);
                if (parts.length < 5) {
                    throw new IOException("Invalid row (expected 5 columns): " + line);
                }
                String startId = parts[0].trim();
                String startLabel = parts[1].trim();
                String edgeLabel = parts[2].trim();
                String endId = parts[3].trim();
                String endLabel = parts[4].trim();

                int src = nodeIdToIndex.computeIfAbsent(startId, k -> nodeIdToIndex.size());
                int dst = nodeIdToIndex.computeIfAbsent(endId, k -> nodeIdToIndex.size());
                nodeLabels.putIfAbsent(startId, startLabel);
                nodeLabels.putIfAbsent(endId, endLabel);
                int edgeLabelId = edgeLabelDict.computeIfAbsent(edgeLabel, k -> edgeLabelDict.size());
                buffer.add(new EdgeRecord(src, dst, edgeLabelId));
                if (buffer.size() >= MAX_EDGES_IN_MEMORY) {
                    runs.add(spillRun(buffer, tempDir, runs.size()));
                    totalEdges += buffer.size();
                    buffer.clear();
                }
            }
        }
        if (!buffer.isEmpty()) {
            runs.add(spillRun(buffer, tempDir, runs.size()));
            totalEdges += buffer.size();
            buffer.clear();
        }

        int nodeCount = nodeIdToIndex.size();
        long[] rowPtr = new long[nodeCount + 1];

        List<NodeEntry> nodeEntries = new ArrayList<>(nodeCount);
        for (Map.Entry<String, Integer> e : nodeIdToIndex.entrySet()) {
            nodeEntries.add(new NodeEntry(e.getKey(), nodeLabels.getOrDefault(e.getKey(), ""), e.getValue()));
        }

        writeNodeMapping(nodeEntries, outDir.resolve(NODE_MAPPING_FILE));
        writeIdIndex(nodeEntries, outDir.resolve(ID_DATA_FILE), outDir.resolve(ID_BLOCK_INDEX_FILE));
        writeDict(edgeLabelDict, outDir.resolve(EDGE_LABEL_DICT_FILE));
        buildCsrFromRuns(runs, nodeCount, rowPtr,
                outDir.resolve(CSR_ROW_PTR_FILE),
                outDir.resolve(CSR_COL_IDX_FILE),
                outDir.resolve(CSR_EDGE_LABEL_FILE));

        // best effort cleanup
        for (Path p : runs) {
            try {
                Files.deleteIfExists(p);
            } catch (IOException ignored) {
                // ignore cleanup failure
            }
        }
        try {
            Files.deleteIfExists(tempDir);
        } catch (IOException ignored) {
            // ignore cleanup failure
        }

        return open(outDir);
    }

    /**
     * Load CSR files from a directory for querying.
     */
    public static GraphStorage open(Path dir) throws IOException {
        Path rowPtrFile = dir.resolve(CSR_ROW_PTR_FILE);
        Path colIdxFile = dir.resolve(CSR_COL_IDX_FILE);
        Path edgeLabelFile = dir.resolve(CSR_EDGE_LABEL_FILE);
        Path mappingFile = dir.resolve(NODE_MAPPING_FILE);
        Path idDataFile = dir.resolve(ID_DATA_FILE);
        Path idBlockFile = dir.resolve(ID_BLOCK_INDEX_FILE);
        long rowFileSize = Files.size(rowPtrFile);
        long colFileSize = Files.size(colIdxFile);
        int nodeCount = Math.toIntExact(rowFileSize / Long.BYTES - 1);
        int edgeCount = Math.toIntExact(colFileSize / Integer.BYTES);
        long[] rowPtr = loadRowPtr(rowPtrFile, nodeCount);
        MappedByteBuffer colBuf = map(colIdxFile, colFileSize);
        MappedByteBuffer labelBuf = map(edgeLabelFile, (long) edgeCount * Integer.BYTES);
        List<BlockIndexEntry> idBlocks = loadIdBlocks(idBlockFile);
        FileChannel idDataChannel = FileChannel.open(idDataFile, StandardOpenOption.READ);
        long idDataSize = idDataChannel.size();
        return new GraphStorage(rowPtr, colBuf, labelBuf, nodeCount, edgeCount, idBlocks, idDataChannel, idDataSize);
    }

    /**
     * Get outgoing neighbors of a single internal node id.
     */
    public NeighborSlice getOutNeighbors(int nodeId) {
        if (rowPtr == null || colBuf == null || labelBuf == null) {
            throw new IllegalStateException("GraphStorage is not loaded for querying. Use GraphStorage.open(dir) or buildFromCsv(...).");
        }
        if (nodeId < 0 || nodeId + 1 >= rowPtr.length) {
            throw new IllegalArgumentException("nodeId out of range: " + nodeId);
        }
        long start = rowPtr[nodeId];
        long end = rowPtr[nodeId + 1];
        if (start == end) {
            return new NeighborSlice(new int[0], new int[0]);
        }
        int len = (int) (end - start);
        int[] dst = new int[len];
        int[] labels = new int[len];
        int offsetBytes = Math.toIntExact(start * Integer.BYTES);
        colBuf.position(offsetBytes);
        labelBuf.position(offsetBytes);
        for (int i = 0; i < len; i++) {
            dst[i] = colBuf.getInt();
            labels[i] = labelBuf.getInt();
        }
        return new NeighborSlice(dst, labels);
    }

    /**
     * Get outgoing neighbors for a batch of internal node ids.
     */
    public NeighborSlice[] getOutNeighborsBatch(int[] nodeIds) {
        if (rowPtr == null || colBuf == null || labelBuf == null) {
            throw new IllegalStateException("GraphStorage is not loaded for querying. Use GraphStorage.open(dir) or buildFromCsv(...).");
        }
        NeighborSlice[] result = new NeighborSlice[nodeIds.length];
        for (int i = 0; i < nodeIds.length; i++) {
            result[i] = getOutNeighbors(nodeIds[i]);
        }
        return result;
    }

    /**
     * Close resources (id data channel). Mapped buffers rely on GC to unmap.
     */
    public void close() {
        try {
            if (idDataChannel != null) {
                idDataChannel.close();
            }
        } catch (IOException ignored) {
            // ignore
        }
    }

    /**
     * Get outgoing neighbors by original external id (string).
     */
    public NeighborSlice getOutNeighborsByOriginalId(String originalId) {
        int internal = lookupInternalId(originalId);
        return getOutNeighbors(internal);
    }

    /**
     * Batch version of getOutNeighborsByOriginalId.
     */
    public NeighborSlice[] getOutNeighborsByOriginalIdBatch(String[] originalIds) {
        NeighborSlice[] result = new NeighborSlice[originalIds.length];
        for (int i = 0; i < originalIds.length; i++) {
            int internal = lookupInternalId(originalIds[i]);
            result[i] = getOutNeighbors(internal);
        }
        return result;
    }


    private static boolean looksLikeHeader(String line) {
        String normalized = line.trim().toLowerCase(Locale.ROOT);
        return normalized.contains("startid") && normalized.contains("endid");
    }

    private static void writeNodeMapping(List<NodeEntry> entries, Path file) throws IOException {
        entries.sort((a, b) -> Integer.compare(a.internalId, b.internalId));
        try (BufferedWriter writer = Files.newBufferedWriter(file)) {
            writer.write("originalId,label,internalId");
            writer.newLine();
            for (NodeEntry entry : entries) {
                writer.write(entry.externalId);
                writer.write(',');
                writer.write(entry.label == null ? "" : entry.label);
                writer.write(',');
                writer.write(Integer.toString(entry.internalId));
                writer.newLine();
            }
        }
    }

    // todo list<NodeEntry>可能超内存，考虑分页写入
    /**
     * Write external-id index: data file with all ids, and block index for fast lookup.
     */
    private static void writeIdIndex(List<NodeEntry> entries, Path dataFile, Path blockIdxFile) throws IOException {
        entries.sort((a, b) -> a.externalId.compareTo(b.externalId));
        AtomicLong offset = new AtomicLong(0L);
        try (DataOutputStream dataOut = new DataOutputStream(new BufferedOutputStream(
                     Files.newOutputStream(dataFile, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)));
             DataOutputStream idxOut = new DataOutputStream(new BufferedOutputStream(
                     Files.newOutputStream(blockIdxFile, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)))) {
            for (int i = 0; i < entries.size(); i++) {
                NodeEntry e = entries.get(i);
                byte[] keyBytes = e.externalId.getBytes(StandardCharsets.UTF_8);
                if (keyBytes.length > Short.MAX_VALUE) {
                    throw new IOException("originalId too long: " + e.externalId.length());
                }
                if (i % ID_BLOCK_SIZE == 0) {
                    idxOut.writeLong(offset.get());
                    idxOut.writeLong(fnv64(keyBytes));
                    idxOut.writeShort((short) keyBytes.length);
                    idxOut.write(keyBytes);
                }
                dataOut.writeShort((short) keyBytes.length);
                dataOut.write(keyBytes);
                dataOut.writeInt(e.internalId);
                offset.addAndGet(Short.BYTES + keyBytes.length + Integer.BYTES);
            }
        }
    }

    private static void writeDict(Map<String, Integer> dict, Path file) throws IOException {
        List<DictEntry> entries = new ArrayList<>(dict.size());
        for (Map.Entry<String, Integer> e : dict.entrySet()) {
            entries.add(new DictEntry(e.getKey(), e.getValue()));
        }
        entries.sort((a, b) -> Integer.compare(a.id, b.id));
        try (BufferedWriter writer = Files.newBufferedWriter(file)) {
            writer.write("label,id");
            writer.newLine();
            for (DictEntry entry : entries) {
                writer.write(entry.label == null ? "" : entry.label);
                writer.write(',');
                writer.write(Integer.toString(entry.id));
                writer.newLine();
            }
        }
    }

    private static void writeLongArray(long[] values, Path file) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(Long.BYTES * 4096).order(STORAGE_BYTE_ORDER);
        try (FileChannel channel = FileChannel.open(file,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE)) {
            for (long value : values) {
                if (buffer.remaining() < Long.BYTES) {
                    buffer.flip();
                    channel.write(buffer);
                    buffer.clear();
                }
                buffer.putLong(value);
            }
            buffer.flip();
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
        }
    }

    private static void writeIntArray(int[] values, Path file) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES * 4096).order(STORAGE_BYTE_ORDER);
        try (FileChannel channel = FileChannel.open(file,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE)) {
            for (int value : values) {
                if (buffer.remaining() < Integer.BYTES) {
                    buffer.flip();
                    channel.write(buffer);
                    buffer.clear();
                }
                buffer.putInt(value);
            }
            buffer.flip();
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
        }
    }

    /**
     * Spill one sorted run of edges to a temp file (binary triples of int).
     */
    private static Path spillRun(List<EdgeRecord> buffer, Path tempDir, int runIndex) throws IOException {
        buffer.sort((a, b) -> {
            int cmp = Integer.compare(a.src, b.src);
            if (cmp != 0) {
                return cmp;
            }
            return Integer.compare(a.dst, b.dst);
        });
        Path runFile = tempDir.resolve("run-" + runIndex + ".bin");
        try (DataOutputStream out = new DataOutputStream(
                new BufferedOutputStream(Files.newOutputStream(runFile, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)))) {
            for (EdgeRecord e : buffer) {
                out.writeInt(e.src);
                out.writeInt(e.dst);
                out.writeInt(e.edgeLabelId);
            }
        }
        return runFile;
    }

    /**
     * Merge sorted runs and build CSR directly to disk (col/edge labels stream), while keeping rowPtr in memory.
     */
    private static void buildCsrFromRuns(List<Path> runs,
                                         int nodeCount,
                                         long[] rowPtr,
                                         Path rowPtrFile,
                                         Path colIdxFile,
                                         Path edgeLabelFile) throws IOException {
        List<RunCursor> cursors = new ArrayList<>();
        for (Path run : runs) {
            RunCursor cursor = RunCursor.open(run);
            if (cursor != null) {
                cursors.add(cursor);
            }
        }
        PriorityQueue<RunCursor> pq = new PriorityQueue<>((a, b) -> {
            int cmp = Integer.compare(a.current.src, b.current.src);
            if (cmp != 0) {
                return cmp;
            }
            return Integer.compare(a.current.dst, b.current.dst);
        });
        pq.addAll(cursors);

        try (StreamingIntWriter colWriter = new StreamingIntWriter(colIdxFile);
             StreamingIntWriter labelWriter = new StreamingIntWriter(edgeLabelFile)) {
            long currentEdge = 0;
            int currentSrc = 0;
            while (!pq.isEmpty()) {
                RunCursor c = pq.poll();
                EdgeRecord e = c.current;
                while (currentSrc <= e.src && currentSrc < rowPtr.length) {
                    rowPtr[currentSrc] = currentEdge;
                    currentSrc++;
                }
                colWriter.writeInt(e.dst);
                labelWriter.writeInt(e.edgeLabelId);
                currentEdge++;

                if (c.advance()) {
                    pq.add(c);
                } else {
                    c.close();
                }
            }
            while (currentSrc < rowPtr.length) {
                rowPtr[currentSrc] = currentEdge;
                currentSrc++;
            }
        } finally {
            for (RunCursor c : cursors) {
                c.close();
            }
        }

        writeLongArray(rowPtr, rowPtrFile);
    }

    /**
     * Cursor over one spilled run file.
     */
    private static final class RunCursor implements AutoCloseable {
        private final DataInputStream in;
        private EdgeRecord current;

        private RunCursor(DataInputStream in, EdgeRecord current) {
            this.in = in;
            this.current = current;
        }

        static RunCursor open(Path file) throws IOException {
            DataInputStream in = new DataInputStream(new java.io.BufferedInputStream(Files.newInputStream(file)));
            try {
                EdgeRecord first = readEdge(in);
                if (first == null) {
                    in.close();
                    return null;
                }
                return new RunCursor(in, first);
            } catch (IOException e) {
                in.close();
                throw e;
            }
        }

        boolean advance() throws IOException {
            EdgeRecord next = readEdge(in);
            if (next == null) {
                current = null;
                return false;
            }
            current = next;
            return true;
        }

        @Override
        public void close() {
            try {
                in.close();
            } catch (IOException ignored) {
                // ignore
            }
        }

        private static EdgeRecord readEdge(DataInputStream in) throws IOException {
            try {
                int src = in.readInt();
                int dst = in.readInt();
                int label = in.readInt();
                return new EdgeRecord(src, dst, label);
            } catch (EOFException eof) {
                return null;
            }
        }
    }

    /**
     * Buffered streaming int writer that flushes when the buffer fills.
     */
    private static final class StreamingIntWriter implements AutoCloseable {
        private final FileChannel channel;
        private final ByteBuffer buffer;

        StreamingIntWriter(Path file) throws IOException {
            this.channel = FileChannel.open(file,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE);
            this.buffer = ByteBuffer.allocate(Integer.BYTES * 4096).order(STORAGE_BYTE_ORDER);
        }

        void writeInt(int value) throws IOException {
            if (buffer.remaining() < Integer.BYTES) {
                flushBuffer();
            }
            buffer.putInt(value);
        }

        private void flushBuffer() throws IOException {
            buffer.flip();
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            buffer.clear();
        }

        @Override
        public void close() throws IOException {
            flushBuffer();
            channel.close();
        }
    }

    private static final class EdgeRecord {
        final int src;
        final int dst;
        final int edgeLabelId;

        EdgeRecord(int src, int dst, int edgeLabelId) {
            if (src < 0 || dst < 0) {
                throw new IllegalArgumentException("Node indices must be non-negative");
            }
            if (edgeLabelId < 0) {
                throw new IllegalArgumentException("Edge label id must be non-negative");
            }
            this.src = src;
            this.dst = dst;
            this.edgeLabelId = edgeLabelId;
        }
    }

    /**
     * Node metadata holder for Java 11 (records are not available).
     */
    private static final class NodeEntry {
        final String externalId;
        final String label;
        final int internalId;

        NodeEntry(String externalId, String label, int internalId) {
            this.externalId = externalId;
            this.label = label;
            this.internalId = internalId;
        }
    }

    /**
     * Edge label dictionary entry for Java 11.
     */
    private static final class DictEntry {
        final String label;
        final int id;

        DictEntry(String label, int id) {
            this.label = label;
            this.id = id;
        }
    }

    private static final class BlockIndexEntry {
        final long offset;
        final long firstKeyHash;
        final byte[] firstKey;

        BlockIndexEntry(long offset, long firstKeyHash, byte[] firstKey) {
            this.offset = offset;
            this.firstKeyHash = firstKeyHash;
            this.firstKey = firstKey;
        }
    }

    private static final class LruCache<K, V> extends LinkedHashMap<K, V> {
        private final int capacity;

        LruCache(int capacity) {
            super(capacity, 0.75f, true);
            this.capacity = capacity;
        }

        @Override
        protected boolean removeEldestEntry(Map.Entry<K, V> eldest) {
            return size() > capacity;
        }
    }

    // ---------- Query-time helpers ----------

    private static long[] loadRowPtr(Path rowPtrFile, int nodeCount) throws IOException {
        long[] arr = new long[nodeCount + 1];
        try (FileChannel ch = FileChannel.open(rowPtrFile, StandardOpenOption.READ)) {
            MappedByteBuffer buf = ch.map(FileChannel.MapMode.READ_ONLY, 0, (long) arr.length * Long.BYTES);
            buf.order(STORAGE_BYTE_ORDER);
            for (int i = 0; i < arr.length; i++) {
                arr[i] = buf.getLong();
            }
        }
        return arr;
    }

    private static MappedByteBuffer map(Path file, long size) throws IOException {
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.READ)) {
            MappedByteBuffer buf = ch.map(FileChannel.MapMode.READ_ONLY, 0, size);
            buf.order(STORAGE_BYTE_ORDER);
            return buf;
        }
    }

    private static List<BlockIndexEntry> loadIdBlocks(Path blockFile) throws IOException {
        List<BlockIndexEntry> blocks = new ArrayList<>();
        try (DataInputStream in = new DataInputStream(new java.io.BufferedInputStream(Files.newInputStream(blockFile)))) {
            while (true) {
                try {
                    long offset = in.readLong();
                    long hash = in.readLong();
                    int len = in.readUnsignedShort();
                    byte[] key = new byte[len];
                    in.readFully(key);
                    blocks.add(new BlockIndexEntry(offset, hash, key));
                } catch (EOFException eof) {
                    break;
                }
            }
        }
        return blocks;
    }

    private int lookupInternalId(String originalId) {
        if (originalId == null) {
            throw new IllegalArgumentException("originalId is null");
        }
        Integer cached = idCache.get(originalId);
        if (cached != null) {
            return cached;
        }
        byte[] target = originalId.getBytes(StandardCharsets.UTF_8);
        int blockIdx = findBlock(target);
        BlockIndexEntry block = idBlocks.get(blockIdx);
        long start = block.offset;
        long end = (blockIdx + 1 < idBlocks.size()) ? idBlocks.get(blockIdx + 1).offset : idDataSize;
        if (end < start) {
            throw new IllegalStateException("Corrupt id index offsets");
        }
        long length = end - start;
        try {
            MappedByteBuffer buf = idDataChannel.map(FileChannel.MapMode.READ_ONLY, start, length);
            while (buf.hasRemaining()) {
                int len = buf.getShort() & 0xFFFF;
                if (len == 0 || len > buf.remaining()) {
                    break;
                }
                byte[] key = new byte[len];
                buf.get(key);
                int internal = buf.getInt();
                int cmp = compareBytes(target, key);
                if (cmp == 0) {
                    idCache.put(originalId, internal);
                    return internal;
                } else if (cmp < 0) {
                    break; // keys beyond target
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to read id data", e);
        }
        throw new IllegalArgumentException("Unknown node originalId: " + originalId);
    }

    private int findBlock(byte[] target) {
        int lo = 0, hi = idBlocks.size() - 1, ans = 0;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            BlockIndexEntry b = idBlocks.get(mid);
            int cmp = compareBytes(target, b.firstKey);
            if (cmp >= 0) {
                ans = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return ans;
    }

    private static int compareBytes(byte[] a, byte[] b) {
        int len = Math.min(a.length, b.length);
        for (int i = 0; i < len; i++) {
            int diff = (a[i] & 0xFF) - (b[i] & 0xFF);
            if (diff != 0) {
                return diff;
            }
        }
        return Integer.compare(a.length, b.length);
    }

    private static long fnv64(byte[] data) {
        long hash = 0xcbf29ce484222325L;
        for (byte b : data) {
            hash ^= (b & 0xFF);
            hash *= 0x100000001b3L;
        }
        return hash;
    }

    /**
     * Tuple for neighbor results (Java 11 compatible).
     */
    public static final class NeighborSlice {
        private final int[] dst;
        private final int[] edgeLabels;

        public NeighborSlice(int[] dst, int[] edgeLabels) {
            this.dst = dst;
            this.edgeLabels = edgeLabels;
        }

        public int[] dst() {
            return dst;
        }

        public int[] edgeLabels() {
            return edgeLabels;
        }
    }
}

