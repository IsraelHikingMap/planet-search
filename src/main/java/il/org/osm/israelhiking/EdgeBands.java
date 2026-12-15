package il.org.osm.israelhiking;

import java.util.List;

import org.locationtech.jts.algorithm.RayCrossingCounter;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.Location;
import org.locationtech.jts.geom.util.LinearComponentExtracter;

/**
 * An area's edges, bucketed by the latitude bands they cross, to tell where a
 * point is in time proportional to the edges of the point's band.
 *
 * It gives the same answers as JTS's {@code IndexedPointInAreaLocator},
 * boundary included: both count the crossings of the edges whose latitudes span
 * the point's with {@link RayCrossingCounter}, and the edges of a band that do
 * not span it count none. Where the locator keeps each edge as objects of its
 * interval tree, over 130 bytes an edge, a band keeps it as four doubles, and
 * the containers of north-america have 9.5 million edges.
 *
 * Immutable once built, so it can be read from many threads at once.
 */
final class EdgeBands {

  /** Edges a band holds on average, before tall edges are counted in every band they cross. */
  private static final int EDGES_PER_BAND = 8;
  private static final int MAX_BANDS = 4096;

  private final double minY;
  private final double maxY;
  private final double bandHeight;
  private final int bandCount;
  /** Per band, its edges' end points as x0, y0, x1, y1 in turn. */
  private final double[][] bands;

  EdgeBands(Geometry area) {
    @SuppressWarnings("unchecked")
    List<LineString> lines = LinearComponentExtracter.getLines(area);
    int edges = 0;
    for (var line : lines) {
      edges += Math.max(0, line.getNumPoints() - 1);
    }
    var envelope = area.getEnvelopeInternal();
    minY = envelope.getMinY();
    maxY = envelope.getMaxY();
    int count = Math.clamp(edges / EDGES_PER_BAND, 1, MAX_BANDS);
    bandCount = count;
    bandHeight = Math.max((maxY - minY) / count, Double.MIN_VALUE);
    int[] sizes = new int[count];
    for (var line : lines) {
      var points = line.getCoordinateSequence();
      for (int i = 1; i < points.size(); i++) {
        double y0 = points.getY(i - 1), y1 = points.getY(i);
        for (int b = band(Math.min(y0, y1)), last = band(Math.max(y0, y1)); b <= last; b++) {
          sizes[b] += 4;
        }
      }
    }
    bands = new double[count][];
    for (int b = 0; b < count; b++) {
      bands[b] = new double[sizes[b]];
      sizes[b] = 0;
    }
    for (var line : lines) {
      var points = line.getCoordinateSequence();
      for (int i = 1; i < points.size(); i++) {
        double x0 = points.getX(i - 1), y0 = points.getY(i - 1), x1 = points.getX(i), y1 = points.getY(i);
        for (int b = band(Math.min(y0, y1)), last = band(Math.max(y0, y1)); b <= last; b++) {
          double[] edgesOfBand = bands[b];
          int at = sizes[b];
          edgesOfBand[at] = x0;
          edgesOfBand[at + 1] = y0;
          edgesOfBand[at + 2] = x1;
          edgesOfBand[at + 3] = y1;
          sizes[b] = at + 4;
        }
      }
    }
  }

  /** The band of latitude {@code y}, which lies within the area's envelope. */
  private int band(double y) {
    return (int) Math.min(bandCount - 1, (long) ((y - minY) / bandHeight));
  }

  /**
   * Where the point is: {@link Location#INTERIOR}, {@link Location#BOUNDARY} or
   * {@link Location#EXTERIOR}.
   */
  int locate(Coordinate point) {
    if (point.y < minY || point.y > maxY) {
      return Location.EXTERIOR;
    }
    var counter = new RayCrossingCounter(point);
    double[] edges = bands[band(point.y)];
    for (int i = 0; i < edges.length && !counter.isOnSegment(); i += 4) {
      counter.countSegment(new Coordinate(edges[i], edges[i + 1]), new Coordinate(edges[i + 2], edges[i + 3]));
    }
    return counter.getLocation();
  }
}
