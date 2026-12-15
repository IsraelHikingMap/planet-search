package il.org.osm.israelhiking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.onthegomap.planetiler.reader.osm.OsmElement;
import com.onthegomap.planetiler.reader.osm.OsmInputFile;

@Tag("unit")
public class OsmWayBlocksTest {

    /** Six blocks: four of nodes, one of ways, one of relations; sorted, though its header does not say so. */
    private static final Path MONACO = Path.of("src/test/resources/monaco-latest.osm.pbf");

    private static Set<Long> allWayIds() {
        Set<Long> ids = new HashSet<>();
        try (var blocks = new OsmInputFile(MONACO).get()) {
            blocks.forEachBlock(block -> {
                for (var element : block.decodeElements()) {
                    if (element instanceof OsmElement.Way way) {
                        ids.add(way.id());
                    }
                }
            });
        }
        return ids;
    }

    private static Set<Long> wayIds(OsmWayBlocks blocks) throws IOException {
        Set<Long> ids = new HashSet<>();
        blocks.forEachBlock(block -> {
            for (var element : block.get()) {
                if (element instanceof OsmElement.Way way) {
                    ids.add(way.id());
                }
            }
        });
        return ids;
    }

    @Test
    public void sortedFileIsReadFromTheLastNodeBlockToTheFirstRelationBlock() throws IOException {
        var blocks = OsmWayBlocks.of(MONACO, true);
        assertEquals(2, blocks.blockCount());
        assertEquals(6, blocks.totalBlockCount());
        Set<Long> expected = allWayIds();
        assertFalse(expected.isEmpty());
        assertEquals(expected, wayIds(blocks));
    }

    @Test
    public void fileNotMarkedSortedIsReadWhole() throws IOException {
        var blocks = OsmWayBlocks.of(MONACO);
        assertEquals(6, blocks.blockCount());
        assertEquals(allWayIds(), wayIds(blocks));
    }
}
