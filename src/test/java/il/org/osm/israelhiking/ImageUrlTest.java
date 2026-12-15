package il.org.osm.israelhiking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.onthegomap.planetiler.reader.WithTags;

@Tag("unit")
public class ImageUrlTest {

    private static String imageOf(Map<String, Object> tags) {
        return PointDocumentFactory.getImageUrl(WithTags.from(tags));
    }

    @Test
    public void imageTagWins() {
        assertEquals("a.jpg", imageOf(Map.of("image", "a.jpg", "image1", "b.jpg")));
    }

    @Test
    public void lowestNumberedImageIsTakenWhenThereIsNoImageTag() {
        assertEquals("two.jpg", imageOf(Map.of("image10", "ten.jpg", "image2", "two.jpg", "image3", "three.jpg")));
    }

    @Test
    public void keysThatOnlyLookNumberedAreIgnored() {
        assertNull(imageOf(Map.of("image:caption", "x", "imagery", "y", "image1a", "z", "image1234567890", "w")));
        assertNull(imageOf(Map.of("name", "Somewhere")));
    }
}
