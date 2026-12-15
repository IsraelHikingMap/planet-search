package il.org.osm.israelhiking;

import java.util.List;

import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.LineString;

import com.onthegomap.planetiler.geo.GeometryException;
import com.onthegomap.planetiler.reader.SourceFeature;
import com.onthegomap.planetiler.reader.osm.OsmRelationInfo;

// Minimal container for data we extract from OSM route relations. This is held in RAM so keep it small.
public class RelationInfo implements OsmRelationInfo {

    long _id;

    RelationInfo(long id) {
        this._id = id;
        this.length = 0;
    }

    PointDocument pointDocument;

    // OSM ID of the relation (required):
    @Override
    public long id() {
        return this._id;
    }

    boolean isSuperRelation;
    Long firstMemberId;
    Long secondMemberId;
    List<Long> waysMemberIds;
    List<Long> RelationMemberIds;
    MemberEnds firstMember;
    MemberEnds secondMember;
    double length;
    boolean untrackedMembersDropped;


    /**
     * The ends of one of a relation's first two member ways, all that is read
     * of them to place the relation's trail head: kept instead of the way
     * itself, whose node ids and geometry would otherwise stay in memory until
     * the relation's last member came past, for the longest trails the rest of
     * the input. Read on the thread that has the way, as a way builds its
     * geometry from that thread's node location reader.
     *
     * @param first     the first point of the way's geometry, which for a
     *                  closed way is its area's
     * @param lineStart the first point of the way as a line, or null when it
     *                  cannot be one
     * @param lineEnd   the last point of the way as a line, or null when it
     *                  cannot be one
     */
    record MemberEnds(Coordinate first, Coordinate lineStart, Coordinate lineEnd) {
        static MemberEnds of(SourceFeature feature) throws GeometryException {
            var first = feature.worldGeometry().getCoordinate();
            if (!feature.canBeLine()) {
                return new MemberEnds(first, null, null);
            }
            var line = (LineString) feature.line();
            return new MemberEnds(first, line.getCoordinate(), line.getCoordinateN(line.getNumPoints() - 1));
        }
    }
}
