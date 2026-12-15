package il.org.osm.israelhiking;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("unit")
public class WayStartTest {

    /** Fails when a Planetiler upgrade renames the fields read, which would silently bring back whole-line lookups. */
    @Test
    public void readsTheFirstNodeOfPlanetilerWays() {
        assertTrue(WayStart.readsFirstNodeOnly());
    }
}
