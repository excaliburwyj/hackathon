package org.example;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Reads a CSV edge list with columns startId,startLabel,edgeLabel,endId,endLabel and
 * produces a compact disk representation with ID mapping and CSR arrays.
 */
public class GraphStorageBuilder {

    private static final ByteOrder STORAGE_BYTE_ORDER = ByteOrder.LITTLE_ENDIAN;
    private static final String NODE_MAPPING_FILE = "node_mapping.csv";
    private static final String EDGE_LABEL_DICT_FILE = "edge_label_dict.csv";
    private static final String CSR_ROW_PTR_FILE = "csr_row_ptr.bin";
    private static final String CSR_COL_IDX_FILE = "csr_col_idx.bin";
    private static final String CSR_EDGE_LABEL_FILE = "csr_edge_label.bin";

    public void build(String csvPath, String outputDir) throws IOException {
        Path csv = Path.of(csvPath);
        Path outDir = Path.of(outputDir);
        Files.createDirectories(outDir);

        Map<String, Integer> nodeIdToIndex = new HashMap<>();
        Map<String, String> nodeLabels = new HashMap<>();
        Map<String, Integer> edgeLabelDict = new HashMap<>();
        List<EdgeRecord> edges = new ArrayList<>();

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
                edges.add(new EdgeRecord(src, dst, edgeLabelId));
            }
        }

        edges.sort((a, b) -> {
            int cmp = Integer.compare(a.src, b.src);
            if (cmp != 0) {
                return cmp;
            }
            return Integer.compare(a.dst, b.dst);
        });
        int nodeCount = nodeIdToIndex.size();
        int edgeCount = edges.size();
        long[] rowPtr = new long[nodeCount + 1];
        int[] colIdx = new int[edgeCount];
        int[] edgeLabels = new int[edgeCount];

        int currentEdge = 0;
        int currentSrc = 0;
        for (EdgeRecord edge : edges) {
            while (currentSrc <= edge.src) {
                rowPtr[currentSrc] = currentEdge;
                currentSrc++;
            }
            colIdx[currentEdge] = edge.dst;
            edgeLabels[currentEdge] = edge.edgeLabelId;
            currentEdge++;
        }
        while (currentSrc < rowPtr.length) {
            rowPtr[currentSrc] = currentEdge;
            currentSrc++;
        }

        writeNodeMapping(nodeIdToIndex, nodeLabels, outDir.resolve(NODE_MAPPING_FILE));
        writeDict(edgeLabelDict, outDir.resolve(EDGE_LABEL_DICT_FILE));
        writeLongArray(rowPtr, outDir.resolve(CSR_ROW_PTR_FILE));
        writeIntArray(colIdx, outDir.resolve(CSR_COL_IDX_FILE));
        writeIntArray(edgeLabels, outDir.resolve(CSR_EDGE_LABEL_FILE));
    }

    private static boolean looksLikeHeader(String line) {
        String normalized = line.trim().toLowerCase(Locale.ROOT);
        return normalized.contains("startid") && normalized.contains("endid");
    }

    private static void writeNodeMapping(Map<String, Integer> idMap,
                                         Map<String, String> labelMap,
                                         Path file) throws IOException {
        record NodeEntry(String externalId, String label, int internalId) {}
        List<NodeEntry> entries = new ArrayList<>(idMap.size());
        for (Map.Entry<String, Integer> e : idMap.entrySet()) {
            entries.add(new NodeEntry(e.getKey(), labelMap.getOrDefault(e.getKey(), ""), e.getValue()));
        }
        entries.sort(Comparator.comparingInt(NodeEntry::internalId));
        try (BufferedWriter writer = Files.newBufferedWriter(file)) {
            writer.write("originalId,label,internalId");
            writer.newLine();
            for (NodeEntry entry : entries) {
                writer.write(entry.originalId());
                writer.write(',');
                writer.write(entry.label() == null ? "" : entry.label());
                writer.write(',');
                writer.write(Integer.toString(entry.internalId()));
                writer.newLine();
            }
        }
    }

    private static void writeDict(Map<String, Integer> dict, Path file) throws IOException {
        record DictEntry(String label, int id) {}
        List<DictEntry> entries = new ArrayList<>(dict.size());
        for (Map.Entry<String, Integer> e : dict.entrySet()) {
            entries.add(new DictEntry(e.getKey(), e.getValue()));
        }
        entries.sort(Comparator.comparingInt(DictEntry::id));
        try (BufferedWriter writer = Files.newBufferedWriter(file)) {
            writer.write("label,id");
            writer.newLine();
            for (DictEntry entry : entries) {
                writer.write(entry.label() == null ? "" : entry.label());
                writer.write(',');
                writer.write(Integer.toString(entry.id()));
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
}

