package il.org.osm.israelhiking;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.onthegomap.planetiler.reader.WithTags;

/** Helpers for reasoning about a feature's OSM name tags. */
final class OsmNames {

  private static final List<String> ALTERNATIVE_NAME_TAGS = List.of(
      "alt_name", "loc_name", "short_name", "old_name", "official_name");

  /**
   * The {@code <tag>:<language>} keys made so far, by tag and then language.
   * Never changed once published: a missing key publishes a copy with it, so
   * reading a key from many threads takes no lock.
   */
  private static volatile Map<String, Map<String, String>> localizedKeys = Map.of();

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
   * each time costs an allocation and a fresh hash on every tag lookup. The
   * keys are read from an immutable map, since a concurrent map's
   * {@code computeIfAbsent} can lock even when the key is there, and every
   * worker thread asks for the same few keys.
   */
  static String localizedKey(String tag, String language) {
    var byLanguage = localizedKeys.get(tag);
    String key = byLanguage == null ? null : byLanguage.get(language);
    return key != null ? key : addLocalizedKey(tag, language);
  }

  private static synchronized String addLocalizedKey(String tag, String language) {
    var keys = new HashMap<>(localizedKeys);
    var byLanguage = new HashMap<>(keys.getOrDefault(tag, Map.of()));
    String key = byLanguage.computeIfAbsent(language, lang -> tag + ":" + lang);
    keys.put(tag, Map.copyOf(byLanguage));
    localizedKeys = Map.copyOf(keys);
    return key;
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
   * unsuffixed tags; each tag may hold several {@code ;}-separated names. Read
   * for every language of every feature, and most have none, so a feature
   * without them costs no allocation.
   */
  static List<String> alternativeNames(WithTags feature, String language) {
    boolean isDefault = "default".equals(language);
    List<String> names = null;
    for (String tag : ALTERNATIVE_NAME_TAGS) {
      String value = feature.getString(isDefault ? tag : localizedKey(tag, language));
      if (value == null) {
        continue;
      }
      for (String part : value.split(";")) {
        String name = part.trim();
        if (name.isEmpty()) {
          continue;
        }
        if (names == null) {
          names = new ArrayList<>(2);
        }
        if (!names.contains(name)) {
          names.add(name);
        }
      }
    }
    return names == null ? List.of() : List.copyOf(names);
  }
}
