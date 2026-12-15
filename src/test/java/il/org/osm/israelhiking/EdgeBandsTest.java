package il.org.osm.israelhiking;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.algorithm.locate.IndexedPointInAreaLocator;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Polygon;

@Tag("unit")
class EdgeBandsTest {

  private static final GeometryFactory GF = new GeometryFactory();

  /** A closed star-shaped ring of {@code n} points around the centre, snapped to a grid so edges can be level. */
  private static LinearRing star(Random random, double cx, double cy, double radius, int n) {
    var points = new Coordinate[n + 1];
    for (int i = 0; i < n; i++) {
      double angle = 2 * Math.PI * i / n;
      double r = radius * (0.5 + random.nextDouble() / 2);
      points[i] = new Coordinate(Math.round((cx + r * Math.cos(angle)) * 1e3) / 1e3,
          Math.round((cy + r * Math.sin(angle)) * 1e3) / 1e3);
    }
    points[n] = points[0];
    return GF.createLinearRing(points);
  }

  private static void assertSameAsLocator(Geometry area, Random random) {
    var locator = new IndexedPointInAreaLocator(area);
    var bands = new EdgeBands(area);
    var envelope = area.getEnvelopeInternal();
    List<Coordinate> points = new ArrayList<>();
    for (int i = 0; i < 2_000; i++) {
      points.add(new Coordinate(envelope.getMinX() - 0.1 + random.nextDouble() * (envelope.getWidth() + 0.2),
          envelope.getMinY() - 0.1 + random.nextDouble() * (envelope.getHeight() + 0.2)));
    }
    var vertices = area.getCoordinates();
    for (int i = 1; i < vertices.length; i++) {
      points.add(vertices[i]);
      points.add(new Coordinate((vertices[i - 1].x + vertices[i].x) / 2, (vertices[i - 1].y + vertices[i].y) / 2));
      points.add(new Coordinate(vertices[i].x + 1e-3, vertices[i].y));
      points.add(new Coordinate(vertices[i].x - 1e-3, vertices[i].y));
    }
    for (var point : points) {
      assertEquals(locator.locate(point), bands.locate(point), () -> "at " + point + " in " + area);
    }
  }

  @Test
  void locatesLikeJtsInPolygonsWithHoles() {
    var random = new Random(1);
    for (int i = 0; i < 50; i++) {
      var shell = star(random, 35, 32, 1, 3 + random.nextInt(400));
      var hole = star(random, 35, 32, 0.2, 3 + random.nextInt(40));
      Polygon polygon = GF.createPolygon(shell, new LinearRing[] { hole });
      assertSameAsLocator(polygon, random);
    }
  }

  @Test
  void locatesLikeJtsInMultiPolygons() {
    var random = new Random(2);
    for (int i = 0; i < 20; i++) {
      var parts = new Polygon[2 + random.nextInt(5)];
      for (int p = 0; p < parts.length; p++) {
        parts[p] = GF.createPolygon(star(random, 35 + 3 * p, 32, 1, 3 + random.nextInt(200)));
      }
      assertSameAsLocator(GF.createMultiPolygon(parts), random);
    }
  }

  @Test
  void locatesLikeJtsInATriangle() {
    var triangle = GF.createPolygon(new Coordinate[] { new Coordinate(0, 0), new Coordinate(2, 0),
        new Coordinate(1, 1), new Coordinate(0, 0) });
    assertSameAsLocator(triangle, new Random(3));
  }
}
