package il.org.osm.israelhiking;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import com.onthegomap.planetiler.reader.WithTags;

/** Helpers for reasoning about a feature's OSM name tags. */
final class OsmNames {

  private static final List<String> ALTERNATIVE_NAME_TAGS = List.of(
      "alt_name", "loc_name", "short_name", "old_name", "official_name");

  /** Per tag, the {@code <tag>:<language>} key of each language asked for so far. */
  private static final ConcurrentHashMap<String, ConcurrentHashMap<String, String>> LOCALIZED_KEYS =
      new ConcurrentHashMap<>();

  private OsmNames() {
  }

  /** The tag holding a feature's name in the language, such as {@code name:he}. */
  static String nameKey(String language) {
    return localizedKey("name", language);
  }

  /**
   * The tag holding {@code tag} in the language, such as {@code description:he}.
   *
   * The key is made once per tag and language and handed out again after that:
   * these tags are read for every feature of the input, and a key built anew
   * each time costs an allocation and a fresh hash on every tag lookup.
   */
  static String localizedKey(String tag, String language) {
    return LOCALIZED_KEYS.computeIfAbsent(tag, t -> new ConcurrentHashMap<>())
        .computeIfAbsent(language, lang -> tag + ":" + lang);
  }

  /** Whether the feature has any name we can search on, in the default or a supported language. */
  static boolean hasSearchableName(WithTags feature, String[] languages) {
    if (feature.hasTag("name")) {
      return true;
    }
    for (String language : languages) {
      if (feature.hasTag(nameKey(language))) {
        return true;
      }
    }
    return false;
  }

  /**
   * The alternative names of a feature for one language, read from tags such as
   * {@code alt_name} / {@code loc_name}. The "default" language reads the
   * unsuffixed tags; each tag may hold several {@code ;}-separated names.
   */
  static List<String> alternativeNames(WithTags feature, String language) {
    boolean isDefault = "default".equals(language);
    return ALTERNATIVE_NAME_TAGS.stream()
        .map(tag -> feature.getString(isDefault ? tag : localizedKey(tag, language)))
        .filter(Objects::nonNull)
        .flatMap(value -> Arrays.stream(value.split(";")))
        .map(String::trim)
        .filter(s -> !s.isEmpty())
        .distinct()
        .toList();
  }
}
