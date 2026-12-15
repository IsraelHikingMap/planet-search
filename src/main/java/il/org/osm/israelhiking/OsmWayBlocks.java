package il.org.osm.israelhiking;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Supplier;

import com.onthegomap.planetiler.reader.osm.OsmElement;
import com.onthegomap.planetiler.reader.osm.OsmInputFile;
import com.onthegomap.planetiler.reader.osm.PbfDecoder;

import crosby.binary.Fileformat.BlobHeader;

/**
 * The data blocks of an OSM PBF file that can hold ways, for a reader that
 * needs nothing else, such as the street merge reading the winning streets'
 * ways back.
 *
 * A file sorted by type and id — what the {@code Sort.Type_then_ID} feature in
 * its header promises, and what published extracts are — has all its nodes
 * first, then its ways, then its relations. The ways then lie between the last
 * block that starts with a node and the first that starts with a relation,
 * which a binary search over the blocks finds by decoding a few dozen of them;
 * the nodes, most of the file and most of the cost of decoding it, are never
 * decoded. An unsorted file gives all its blocks, as there the ways can be
 * anywhere.
 */
final class OsmWayBlocks {

  private static final String SORTED_FEATURE = "Sort.Type_then_ID";
  private static final int MAX_BLOB_HEADER_BYTES = 64 * 1024;

  /** Where a data block's blob lies in the file. */
  private record BlobRange(long offset, int length) {
  }

  private final Path path;
  private final List<BlobRange> blobs;
  private final int first;
  private final int end;

  private OsmWayBlocks(Path path, List<BlobRange> blobs, int first, int end) {
    this.path = path;
    this.blobs = blobs;
    this.first = first;
    this.end = end;
  }

  /** Finds the blocks of the file that can hold ways, trusting its header on whether it is sorted. */
  static OsmWayBlocks of(Path path) throws IOException {
    return of(path, new OsmInputFile(path).getHeader().optionalFeaturesList().contains(SORTED_FEATURE));
  }

  /** Finds the blocks of the file that can hold ways, given whether it is sorted by type and id. */
  static OsmWayBlocks of(Path path, boolean sorted) throws IOException {
    List<BlobRange> blobs = dataBlobs(path);
    if (!sorted || blobs.isEmpty()) {
      return new OsmWayBlocks(path, blobs, 0, blobs.size());
    }
    try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
      int firstNotNode = firstBlobStartingAtOrAfter(channel, blobs, 1);
      int firstRelation = firstBlobStartingAtOrAfter(channel, blobs, 2);
      return new OsmWayBlocks(path, blobs, Math.max(0, firstNotNode - 1), firstRelation);
    }
  }

  /** How many blocks {@link #forEachBlock} reads, out of how many the file has. */
  int blockCount() {
    return end - first;
  }

  int totalBlockCount() {
    return blobs.size();
  }

  /**
   * Hands each block that can hold ways to {@code consumer}, in file order, read
   * but not yet decoded: decoding is most of the cost, so it happens wherever
   * the consumer calls the supplier, which can be another thread.
   */
  void forEachBlock(Consumer<Supplier<Iterable<OsmElement>>> consumer) throws IOException {
    try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
      for (int i = first; i < end; i++) {
        byte[] raw = read(channel, blobs.get(i));
        consumer.accept(() -> PbfDecoder.decode(raw));
      }
    }
  }

  /**
   * The first block whose first element is of {@code kind} or a later kind (0
   * node, 1 way, 2 relation), or the number of blocks when none is: the kind
   * the blocks start with never goes down in a sorted file, so a binary search
   * finds it.
   */
  private static int firstBlobStartingAtOrAfter(FileChannel channel, List<BlobRange> blobs, int kind)
      throws IOException {
    int low = 0;
    int high = blobs.size();
    while (low < high) {
      int middle = (low + high) >>> 1;
      if (firstElementKind(channel, blobs.get(middle)) >= kind) {
        high = middle;
      } else {
        low = middle + 1;
      }
    }
    return low;
  }

  /** The kind of a block's first element (0 node, 1 way, 2 relation), a block without elements counting as nodes. */
  private static int firstElementKind(FileChannel channel, BlobRange blob) throws IOException {
    var elements = PbfDecoder.decode(read(channel, blob)).iterator();
    if (!elements.hasNext()) {
      return 0;
    }
    return switch (elements.next()) {
      case OsmElement.Node node -> 0;
      case OsmElement.Way way -> 1;
      default -> 2;
    };
  }

  /** The data blobs of the file, found from their headers without reading their contents. */
  private static List<BlobRange> dataBlobs(Path path) throws IOException {
    List<BlobRange> blobs = new ArrayList<>();
    try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
      long size = channel.size();
      long position = 0;
      ByteBuffer lengthBuffer = ByteBuffer.allocate(4);
      while (position < size) {
        lengthBuffer.clear();
        readFully(channel, lengthBuffer, position);
        int headerLength = lengthBuffer.flip().getInt();
        if (headerLength > MAX_BLOB_HEADER_BYTES) {
          throw new IOException("Blob header longer than 64 KiB at " + position + " in " + path);
        }
        ByteBuffer headerBuffer = ByteBuffer.allocate(headerLength);
        readFully(channel, headerBuffer, position + 4);
        BlobHeader header = BlobHeader.parseFrom(headerBuffer.array());
        long dataOffset = position + 4 + headerLength;
        if ("OSMData".equals(header.getType())) {
          blobs.add(new BlobRange(dataOffset, header.getDatasize()));
        }
        position = dataOffset + header.getDatasize();
      }
    }
    return blobs;
  }

  private static byte[] read(FileChannel channel, BlobRange blob) throws IOException {
    ByteBuffer buffer = ByteBuffer.allocate(blob.length());
    readFully(channel, buffer, blob.offset());
    return buffer.array();
  }

  private static void readFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
    while (buffer.hasRemaining()) {
      int read = channel.read(buffer, position + buffer.position());
      if (read < 0) {
        throw new IOException("Unexpected end of file at " + (position + buffer.position()));
      }
    }
  }
}
