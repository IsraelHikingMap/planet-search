package il.org.osm.israelhiking;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.LongAdder;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.onthegomap.planetiler.reader.SourceFeature;
import com.onthegomap.planetiler.reader.WithTags;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.bulk.BulkOperation;

/**
 * Merges the many OSM ways that make up one named street into a single
 * searchable record. OSM rarely groups a street's ways into a relation, so a
 * street reaches the profile as dozens of unconnected named ways; keying each
 * way by its name scoped to the settlement that contains it collapses them into
 * one street, while keeping "הרצל" in Haifa apart from "הרצל" in Netanya. The
 * smallest OSM way id wins, so the document id maps back to a real, editable
 * element.
 *
 * A street is indexed as soon as a segment takes the lead, rather than once
 * the input pass is over, so the streets — about half the documents of a
 * planet build — are indexed alongside everything else instead of after it.
 * The input is sorted by id and read in order, so the first segment of a street
 * is almost always its smallest; only when the workers finish blocks out of
 * order does a smaller segment come later. It is then indexed too, and the
 * segment it beat is deleted by {@link #deleteReplaced}, once nothing indexed
 * during the pass is still in flight.
 *
 * There are tens of millions of streets on the planet, so what is held per
 * street is small: the winning way id under a key of two 64-bit hashes.
 *
 * Streets are search only: this class feeds Elasticsearch, never the tile
 * layer.
 */
final class StreetIndex {

  private static final Logger LOGGER = LoggerFactory.getLogger(StreetIndex.class);

  private static final Set<String> STREET_HIGHWAYS = Set.of(
      "motorway", "trunk", "primary", "secondary", "tertiary",
      "unclassified", "residential", "living_street", "pedestrian", "road",
      "motorway_link", "trunk_link", "primary_link", "secondary_link", "tertiary_link");

  /**
   * A street outside any settlement has no container to scope its name by, so
   * its name is scoped by the grid cell of its representative point instead —
   * this keeps two same-named rural roads apart while still joining a single
   * road's segments.
   */
  private static final double STREET_GRID_DEGREES = 0.05;

  /**
   * Grid cells per row of latitude, to fold a cell into a single number. One
   * past the last cell, so the half-open cell at longitude 180 does not fold
   * onto the first cell of the next row.
   */
  private static final long GRID_COLUMNS = Math.round(360.0 / STREET_GRID_DEGREES) + 1;

  /** How many deletes go to Elasticsearch in one request. */
  private static final int DELETE_BATCH_SIZE = 5_000;

  /**
   * A named street scoped to the settlement that holds it, both as 64-bit
   * hashes: at tens of millions of streets, holding the two strings instead is
   * gigabytes.
   */
  private record StreetKey(long name, long scope) {
  }

  /** Whether a highway tag value is a routable street this helper merges. */
  static boolean isStreetHighway(String highway) {
    return highway != null && STREET_HIGHWAYS.contains(highway);
  }

  /** Whether this feature is a named street line this helper should merge. */
  static boolean isStreet(WithTags feature) {
    return isStreetHighway(feature.getString("highway")) && feature.hasTag("name");
  }

  /** The smallest way id seen per street. */
  private final ConcurrentHashMap<StreetKey, Long> winners = new ConcurrentHashMap<>();

  /** Ways that were indexed for a street and later lost it to a smaller id. */
  private final ConcurrentLinkedQueue<Long> replaced = new ConcurrentLinkedQueue<>();

  /**
   * Segments seen, to report against the number of streets kept — the gap is
   * what this merge exists to collapse.
   */
  private final LongAdder segments = new LongAdder();

  private final BulkIndexer bulkIndexer;
  private final String pointsIndex;
  private final PointDocumentFactory documents;

  /**
   * @param bulkIndexer where the street documents are handed to be indexed
   * @param pointsIndex the index they are written to
   * @param documents   builds a street's document from the way that represents
   *                    it
   */
  StreetIndex(BulkIndexer bulkIndexer, String pointsIndex, PointDocumentFactory documents) {
    this.bulkIndexer = bulkIndexer;
    this.pointsIndex = pointsIndex;
    this.documents = documents;
  }

  /**
   * Records one segment of a street and indexes it when it now represents the
   * street.
   *
   * @param containerName the name of the settlement the segment falls in, or
   *                      null when it falls in none — then the point's grid
   *                      cell scopes the name instead
   */
  void add(SourceFeature way, String containerName, double lng, double lat) {
    if (!claim(way.id(), way.getString("name"), containerName, lng, lat)) {
      return;
    }
    var document = documents.buildStreetDocument(way, lng, lat);
    bulkIndexer.add(BulkOperation.of(op -> op
        .index(idx -> idx
            .index(pointsIndex)
            .id("OSM_way_" + way.id())
            .document(document))));
  }

  /**
   * Makes the segment the street's representative when its way id is the
   * smallest seen so far, remembering the way it replaced so its document can
   * be deleted.
   *
   * @return whether the segment now represents its street
   */
  boolean claim(long wayId, String name, String containerName, double lng, double lat) {
    segments.increment();
    var key = new StreetKey(hash(name), containerName != null ? hash(containerName) : gridCell(lng, lat));
    var won = new boolean[1];
    var previous = new long[] { -1 };
    winners.compute(key, (k, current) -> {
      if (current != null && current <= wayId) {
        return current;
      }
      won[0] = true;
      previous[0] = current == null ? -1 : current;
      return wayId;
    });
    if (previous[0] >= 0) {
      replaced.add(previous[0]);
    }
    return won[0];
  }

  /**
   * Deletes the documents of the ways that lost their street to a smaller id.
   * Must run once every document indexed during the input pass has been
   * written, so a delete cannot overtake the write it undoes.
   */
  void deleteReplaced(ElasticsearchClient esClient) throws IOException {
    LOGGER.info("Street index: {} street segments merged into {} streets; {} indexed out of order and deleted",
        segments.sum(), winners.size(), replaced.size());
    winners.clear();
    List<BulkOperation> batch = new ArrayList<>(DELETE_BATCH_SIZE);
    for (Long wayId : replaced) {
      batch.add(BulkOperation.of(op -> op.delete(d -> d.index(pointsIndex).id("OSM_way_" + wayId))));
      if (batch.size() == DELETE_BATCH_SIZE) {
        delete(esClient, batch);
      }
    }
    delete(esClient, batch);
    replaced.clear();
  }

  private void delete(ElasticsearchClient esClient, List<BulkOperation> batch) throws IOException {
    if (batch.isEmpty()) {
      return;
    }
    var response = esClient.bulk(b -> b.operations(batch));
    if (response.errors()) {
      LOGGER.warn("Street index: some of {} replaced streets could not be deleted", batch.size());
    }
    batch.clear();
  }

  /** The way ids that represent the merged streets, smallest first. */
  long[] winningWayIds() {
    return winners.values().stream().mapToLong(Long::longValue).sorted().toArray();
  }

  /** The way ids that were indexed for a street and lost it, smallest first. */
  long[] replacedWayIds() {
    return replaced.stream().mapToLong(Long::longValue).sorted().toArray();
  }

  /**
   * A 64-bit FNV-1a hash of a name, so a street key holds two longs instead of
   * two strings. Over tens of millions of streets a 64-bit collision — two
   * unrelated streets merged into one — is vanishingly unlikely, and a grid
   * cell landing on a name's hash more so, since cells occupy a narrow band of
   * small negative numbers.
   */
  private static long hash(String value) {
    long hash = 0xcbf29ce484222325L;
    for (int i = 0; i < value.length(); i++) {
      hash = (hash ^ value.charAt(i)) * 0x100000001b3L;
    }
    return hash;
  }

  /** A grid-cell scope for a point that falls in no container. */
  private static long gridCell(double lng, double lat) {
    long latCell = (long) Math.floor((lat + 90.0) / STREET_GRID_DEGREES);
    long lngCell = (long) Math.floor((lng + 180.0) / STREET_GRID_DEGREES);
    // Negative, to stay clear of the hashes of the containers that have a name.
    return -(latCell * GRID_COLUMNS + lngCell) - 1;
  }
}
