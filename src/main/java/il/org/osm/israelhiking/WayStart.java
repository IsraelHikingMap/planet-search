package il.org.osm.israelhiking;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

import org.locationtech.jts.geom.Coordinate;

import com.carrotsearch.hppc.LongArrayList;
import com.onthegomap.planetiler.geo.GeometryException;
import com.onthegomap.planetiler.reader.SourceFeature;
import com.onthegomap.planetiler.reader.osm.OsmReader;

/**
 * The first point of a feature, in world coordinates; for an OSM way, looked up
 * from its first node alone.
 *
 * Planetiler offers a way's points only as its whole line, which looks every
 * node up in the node location store; for the millions of streets that need
 * just their start, that was a quarter of the second pass on north-america.
 * Planetiler keeps a way's node ids and node store in private fields, so they
 * are read here through var handles, until Planetiler exposes a way's first
 * point itself. Any other feature, a way when those fields are not there (as
 * after a change in Planetiler), or a way whose first node has no location,
 * gives the first point of its whole geometry as before, and so does a way of
 * fewer than two nodes, whose geometry fails as it did.
 */
final class WayStart {

  private static final Class<?> WAY_FEATURE = wayFeatureClass();
  private static final VarHandle NODE_LOCATIONS = field("nodeLocations", OsmReader.NodeLocationProvider.class);
  private static final VarHandle NODE_IDS = field("nodeIds", LongArrayList.class);

  private WayStart() {
  }

  /** The feature's first point: a way's first node, or the first point of any other geometry. */
  static Coordinate of(SourceFeature feature) throws GeometryException {
    if (NODE_LOCATIONS != null && NODE_IDS != null && WAY_FEATURE.isInstance(feature)) {
      var nodes = (OsmReader.NodeLocationProvider) NODE_LOCATIONS.get(feature);
      var nodeIds = (LongArrayList) NODE_IDS.get(feature);
      if (nodes != null && nodeIds != null && nodeIds.size() >= 2) {
        try {
          return nodes.getCoordinate(nodeIds.get(0));
        } catch (IllegalArgumentException missingLocation) {
          return feature.worldGeometry().getCoordinate();
        }
      }
    }
    return feature.worldGeometry().getCoordinate();
  }

  /** Whether ways are read from their first node, rather than from their whole geometry. */
  static boolean readsFirstNodeOnly() {
    return NODE_LOCATIONS != null && NODE_IDS != null;
  }

  private static Class<?> wayFeatureClass() {
    try {
      return Class.forName("com.onthegomap.planetiler.reader.osm.OsmReader$WaySourceFeature");
    } catch (ClassNotFoundException e) {
      return null;
    }
  }

  private static VarHandle field(String name, Class<?> type) {
    if (WAY_FEATURE == null) {
      return null;
    }
    try {
      return MethodHandles.privateLookupIn(WAY_FEATURE, MethodHandles.lookup()).findVarHandle(WAY_FEATURE, name, type);
    } catch (ReflectiveOperationException | RuntimeException e) {
      return null;
    }
  }
}
