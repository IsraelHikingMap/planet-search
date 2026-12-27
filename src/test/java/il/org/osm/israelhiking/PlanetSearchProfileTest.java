package il.org.osm.israelhiking;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;

import com.onthegomap.planetiler.FeatureCollector;
import com.onthegomap.planetiler.config.PlanetilerConfig;
import com.onthegomap.planetiler.reader.SimpleFeature;
import com.onthegomap.planetiler.reader.osm.OsmReader;
import com.onthegomap.planetiler.reader.osm.OsmRelationInfo;
import com.onthegomap.planetiler.stats.Stats;

@Tag("unit")
public class PlanetSearchProfileTest {

    private static final GeometryFactory GF = new GeometryFactory();
    private static final PlanetilerConfig CONFIG = PlanetilerConfig.defaults();

    private static PlanetSearchProfile profile() {
        var context = new ElasticsearchHelper.ElasticRunContext(null, "points", "bbox", "points1", "bbox1",
                new String[] { "en" }, null, null, null, null);
        return new PlanetSearchProfile(CONFIG, context);
    }

    private static RelationInfo namedRoute(long id, List<Long> wayIds) {
        var relation = new RelationInfo(id);
        relation.pointDocument = new PointDocument();
        relation.pointDocument.name.put("en", "Trail");
        relation.pointDocument.poiIcon = "icon-hike";
        relation.waysMemberIds = new ArrayList<>(wayIds);
        relation.RelationMemberIds = new ArrayList<>();
        relation.firstMemberId = wayIds.isEmpty() ? -1L : wayIds.getFirst();
        relation.secondMemberId = -1L;
        relation.untrackedMembersDropped = true;
        return relation;
    }

    private static void processNode(PlanetSearchProfile profile, long nodeId, RelationInfo relation) {
        var node = SimpleFeature.createFakeOsmFeature(GF.createPoint(new Coordinate(0.5, 0.5)), Map.of(), "osm",
                null, nodeId, List.of(new OsmReader.RelationMember<OsmRelationInfo>("", relation)));
        var features = new FeatureCollector.Factory(CONFIG, Stats.inMemory()).get(node);
        profile.processFeature(node, features);
    }

    @Test
    void nodeMemberOfRouteWithoutWaysIsIgnored() {
        var relation = namedRoute(1, List.of());
        assertDoesNotThrow(() -> processNode(profile(), 10, relation));
    }

    @Test
    void nodeMemberDoesNotCountAsTheWayWithTheSameId() {
        var relation = namedRoute(1, List.of(10L, 11L));
        processNode(profile(), 10, relation);
        assertEquals(List.of(10L, 11L), relation.waysMemberIds);
    }
}
