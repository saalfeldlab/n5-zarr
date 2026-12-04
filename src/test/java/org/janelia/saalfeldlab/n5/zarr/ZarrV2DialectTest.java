package org.janelia.saalfeldlab.n5.zarr;

import static org.janelia.saalfeldlab.n5.zarr.ZarrKeyValueReader.ZARRAY_FILE;
import static org.janelia.saalfeldlab.n5.zarr.ZarrKeyValueReader.ZATTRS_FILE;
import static org.janelia.saalfeldlab.n5.zarr.ZarrKeyValueReader.ZGROUP_FILE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.reflect.TypeToken;
import java.io.IOException;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import org.janelia.saalfeldlab.n5.Compression;
import org.janelia.saalfeldlab.n5.ContainerDialect;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.FileSystemKeyValueRoot;
import org.janelia.saalfeldlab.n5.GzipCompression;
import org.janelia.saalfeldlab.n5.N5Exception.N5ClassCastException;
import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.janelia.saalfeldlab.n5.N5Reader;
import org.janelia.saalfeldlab.n5.RawCompression;
import org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3DatasetAttributes;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

/**
 * Tests the {@link ContainerDialect} contract for {@link ZarrV2Dialect} on the
 * file system, with and without metadata caching.
 * <p>
 * Every read is done twice, so that with caching the second read checks
 * what (if anything) the first read cached.
 */
@RunWith(Parameterized.class)
public class ZarrV2DialectTest {

	@Parameters(name = "cacheMeta={0}")
	public static Collection<Object[]> parameters() {

		return Arrays.asList(new Object[][]{{false}, {true}});
	}

	@Parameter
	public boolean cacheMeta;

	@Rule
	public final TemporaryFolder tmp = new TemporaryFolder();

	private Path root;

	private ZarrKeyValueWriter n5;

	private ContainerDialect dialect;

	@Before
	public void setUp() throws IOException {

		root = tmp.getRoot().toPath();
		n5 = new ZarrKeyValueWriter(new FileSystemKeyValueRoot(root.toString()), new GsonBuilder(), true, true, ".", cacheMeta);
		dialect = n5.getContainerDialect();
	}

	@After
	public void tearDown() {

		n5.close();
	}

	private void writeFile(final String group, final String filename, final String content) throws IOException {

		Files.createDirectories(root.resolve(group));
		Files.write(root.resolve(group).resolve(filename), content.getBytes(StandardCharsets.UTF_8));
	}

	private static final String[][] VALID_ZARRAY = {
			{"zarr_format", "2"},
			{"shape", "[20,10]"},
			{"chunks", "[4,5]"},
			{"dtype", "\"<u1\""},
			{"compressor", "null"},
			{"fill_value", "0"},
			{"order", "\"C\""},
			{"filters", "null"},
			{"dimension_separator", "\".\""}};

	/**
	 * A valid .zarray, with {@code key} set to the json {@code value}, or
	 * removed if {@code value} is {@code null}.
	 */
	private static String zarray(final String key, final String value) {

		final StringJoiner json = new StringJoiner(",", "{", "}");
		for (final String[] field : VALID_ZARRAY) {
			if (!field[0].equals(key))
				json.add("\"" + field[0] + "\":" + field[1]);
			else if (value != null)
				json.add("\"" + key + "\":" + value);
		}
		return json.toString();
	}

	private static String zarray() {

		return zarray("", null);
	}

	private static void assertIOError(final String message, final org.junit.function.ThrowingRunnable runnable) {

		final N5IOException e = assertThrows(message, N5IOException.class, runnable);
		assertFalse(message + ": expected an IO error, not a missing key: " + e, e instanceof N5NoSuchKeyException);
	}

	@Test
	public void testGetDatasetAttributes() throws IOException {

		writeFile("cOrder", ZARRAY_FILE, zarray());
		writeFile("fOrder", ZARRAY_FILE, zarray("order", "\"F\""));
		writeFile("gzip", ZARRAY_FILE, zarray("compressor", "{\"id\":\"gzip\",\"level\":5}"));
		writeFile("slash", ZARRAY_FILE, zarray("dimension_separator", "\"/\""));
		writeFile("emptyFilters", ZARRAY_FILE, zarray("filters", "[]"));
		// optional keys
		writeFile("noCompressor", ZARRAY_FILE, zarray("compressor", null));
		writeFile("noFillValue", ZARRAY_FILE, zarray("fill_value", null));
		writeFile("noSeparator", ZARRAY_FILE, zarray("dimension_separator", null));
		// unsupported dtype sizes fall back to raw bytes
		writeFile("unsupportedDtype", ZARRAY_FILE, zarray("dtype", "\"<u3\""));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : new String[]{"cOrder", "gzip", "slash", "emptyFilters", "noCompressor", "noFillValue", "noSeparator", "unsupportedDtype"}) {
				final DatasetAttributes attributes = dialect.getDatasetAttributes(N5DirectoryPath.of(path));
				// C order: shape and chunks are reversed
				assertArrayEquals(path, new long[]{10, 20}, attributes.getDimensions());
				assertArrayEquals(path, new int[]{5, 4}, attributes.getBlockSize());
				assertEquals(path, DataType.UINT8, attributes.getDataType());
				final Class<?> compression = path.equals("gzip") ? GzipCompression.class : RawCompression.class;
				assertTrue(path + ": " + attributes.getCompression(), compression.isInstance(attributes.getCompression()));
			}
			final DatasetAttributes fOrder = dialect.getDatasetAttributes(N5DirectoryPath.of("fOrder"));
			assertArrayEquals(new long[]{20, 10}, fOrder.getDimensions());
			assertArrayEquals(new int[]{4, 5}, fOrder.getBlockSize());
		}
	}

	/**
	 * {@code "filters": null} (Zarr v2 for "no filters") is read as an empty
	 * list, but only for types that accept a {@code List}. For other types, it
	 * is an ordinary json null. This applies to the attributes as returned by
	 * getAttributes, whether "filters" comes from .zarray (merged) or .zattrs
	 * (not merged; when merged, .zarray "filters" would take precedence).
	 */
	@Test
	public void testGetAttributeNullFilters() throws IOException {

		writeFile("nullFilters", ZARRAY_FILE, zarray());
		writeFile("zattrsFilters", ZARRAY_FILE, zarray("filters", "[]"));
		writeFile("zattrsFilters", ZATTRS_FILE, "{\"filters\":null}");
		final Type[] listTypes = {
				Collection.class,
				List.class,
				Iterable.class,
				Object.class,
				TypeToken.getParameterized(Collection.class, Filter.class).getType(),
				TypeToken.getParameterized(List.class, Filter.class).getType()};
		try (final ZarrKeyValueWriter noMerge = writer(false, false)) {
			// NB: run twice: second iteration may use what the first iteration cached
			for (int i = 0; i < 2; i++) {
				assertNullFiltersReadAsEmptyList(dialect, "nullFilters", listTypes);
				assertNullFiltersReadAsEmptyList(noMerge.getContainerDialect(), "zattrsFilters", listTypes);
			}
		}
	}

	private static void assertNullFiltersReadAsEmptyList(final ContainerDialect dialect, final String p, final Type[] listTypes) {

		final N5DirectoryPath path = N5DirectoryPath.of(p);
		for (final Type type : listTypes)
			assertEquals(p + ": " + type.getTypeName(), Collections.emptyList(), dialect.getAttribute(path, "filters", type));
		for (final Type type : new Type[]{Integer.class, String.class, ArrayList.class, Filter[].class})
			assertThrows(p + ": " + type.getTypeName(), N5ClassCastException.class, () -> dialect.getAttribute(path, "filters", type));
	}

	/**
	 * getAttribute reads from the attributes as returned by getAttributes
	 * (which depend on mergeAttributes): "/" is the whole attribute tree, keys
	 * of .zarray/.zgroup are only visible if merged, and a path for which
	 * getAttributes returns null has no attributes.
	 */
	@Test
	public void testGetAttributeMatchesGetAttributes() throws IOException {

		writeFile("dataset", ZARRAY_FILE, zarray());
		writeFile("dataset", ZATTRS_FILE, "{\"a\":1,\"order\":\"user\"}");
		writeFile("group", ZGROUP_FILE, "{\"zarr_format\":2}");
		writeFile("emptyGroup", ZGROUP_FILE, "{\"zarr_format\":2}");
		writeFile("emptyGroup", ZATTRS_FILE, "{}");
		writeFile("orphan", ZATTRS_FILE, "{\"a\":1}"); // neither group nor dataset
		final String[] paths = {"dataset", "group", "emptyGroup", "orphan", "missing"};
		for (final boolean merge : new boolean[]{false, true}) {
			try (final ZarrKeyValueWriter writer = new ZarrKeyValueWriter(
					new FileSystemKeyValueRoot(root.toString()), new GsonBuilder(), false, merge, ".", cacheMeta)) {
				final ContainerDialect d = writer.getContainerDialect();
				// NB: run twice: second iteration may use what the first iteration cached
				for (int i = 0; i < 2; i++) {
					for (final String p : paths) {
						final N5DirectoryPath path = N5DirectoryPath.of(p);
						final String msg = "merge=" + merge + ", " + p;
						final JsonObject attributes = d.getAttributes(path);
						assertEquals(msg, attributes, d.getAttribute(path, "/", JsonObject.class));
						for (final String key : new String[]{"a", "zarr_format", "shape", "order"}) {
							final JsonElement expected = attributes == null ? null : attributes.get(key);
							assertEquals(msg + ", " + key, expected, d.getAttribute(path, key, JsonElement.class));
						}
					}
					// .zarray takes precedence over .zattrs when merged
					assertEquals(merge ? "C" : "user", d.getAttribute(N5DirectoryPath.of("dataset"), "order", String.class));
					assertEquals(merge ? Integer.valueOf(2) : null, d.getAttribute(N5DirectoryPath.of("dataset"), "zarr_format", Integer.class));
					assertEquals(merge ? Integer.valueOf(2) : null, d.getAttribute(N5DirectoryPath.of("group"), "zarr_format", Integer.class));
				}
			}
		}
	}

	/**
	 * With mapN5Attributes, the N5 dataset attribute keys are read from the
	 * dataset attributes (in N5 order). Reading them as the wrong type throws
	 * N5ClassCastException.
	 */
	@Test
	public void testGetAttributeMappedN5Attributes() throws IOException {

		writeFile("dataset", ZARRAY_FILE, zarray());
		final N5DirectoryPath dataset = N5DirectoryPath.of("dataset");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			assertArrayEquals(new long[]{10, 20}, dialect.getAttribute(dataset, DatasetAttributes.DIMENSIONS_KEY, long[].class));
			assertArrayEquals(new int[]{5, 4}, dialect.getAttribute(dataset, DatasetAttributes.BLOCK_SIZE_KEY, int[].class));
			assertEquals(DataType.UINT8, dialect.getAttribute(dataset, DatasetAttributes.DATA_TYPE_KEY, DataType.class));
			assertTrue(dialect.getAttribute(dataset, DatasetAttributes.COMPRESSION_KEY, Compression.class) instanceof RawCompression);
			for (final String key : new String[]{
					DatasetAttributes.DIMENSIONS_KEY,
					DatasetAttributes.BLOCK_SIZE_KEY,
					DatasetAttributes.DATA_TYPE_KEY,
					DatasetAttributes.COMPRESSION_KEY})
				assertThrows(key, N5ClassCastException.class, () -> dialect.getAttribute(dataset, key, Integer.class));
		}
	}

	/**
	 * A writer on the test container, with the given mergeAttributes and
	 * mapN5Attributes. (The caller closes it.)
	 */
	private ZarrKeyValueWriter writer(final boolean merge, final boolean map) {

		return new ZarrKeyValueWriter(new FileSystemKeyValueRoot(root.toString()), new GsonBuilder(), map, merge, ".", cacheMeta);
	}

	private static JsonObject json(final String json) {

		return JsonParser.parseString(json).getAsJsonObject();
	}

	private JsonObject readJsonFile(final String group, final String filename) throws IOException {

		return json(readFile(group, filename));
	}

	/**
	 * The version ("zarr_format" of the root .zgroup, or .zarray if the root
	 * is an array) is read independently of mergeAttributes, which decides
	 * whether it is part of getAttributes. So opening a writer does not write
	 * "zarr_format" into the root .zattrs, and an incompatible version is
	 * detected. setVersion writes "zarr_format" to the root .zgroup.
	 */
	@Test
	public void testVersion() throws IOException {

		final Path arrayRoot = tmp.newFolder("arrayRoot").toPath();
		Files.write(arrayRoot.resolve(ZARRAY_FILE), zarray().getBytes(StandardCharsets.UTF_8));
		final Path incompatible = tmp.newFolder("incompatible").toPath();
		Files.write(incompatible.resolve(ZGROUP_FILE), "{\"zarr_format\":3}".getBytes(StandardCharsets.UTF_8));
		for (final boolean merge : new boolean[]{false, true}) {
			try (final ZarrKeyValueWriter writer = writer(merge, false)) {
				assertEquals(ZarrVersion.ZARR_2_VERSION, writer.getVersion());
			}
			assertFalse(Files.exists(root.resolve(ZATTRS_FILE)));
			try (final ZarrKeyValueReader reader = new ZarrKeyValueReader(new FileSystemKeyValueRoot(arrayRoot.toString()), new GsonBuilder(), false, merge, cacheMeta)) {
				assertEquals(ZarrVersion.ZARR_2_VERSION, reader.getVersion());
			}
			assertThrows(N5IOException.class, () -> new ZarrKeyValueReader(new FileSystemKeyValueRoot(incompatible.toString()), new GsonBuilder(), false, merge, cacheMeta));

			// NB: without caching, because the root .zgroup is changed on disk
			try (final ZarrKeyValueWriter writer = new ZarrKeyValueWriter(
					new FileSystemKeyValueRoot(root.toString()), new GsonBuilder(), false, merge, ".", false)) {

				// ZarrV2Dialect.setVersion writes "zarr_format" to the root
				// .zgroup, and keeps its other keys
				writeFile("", ZGROUP_FILE, "{\"x\":1}");
				((ZarrV2Dialect)writer.getContainerDialect()).setVersion();
				assertEquals(json("{\"x\":1,\"zarr_format\":2}"), readJsonFile("", ZGROUP_FILE));
				assertEquals(ZarrVersion.ZARR_2_VERSION, writer.getVersion());

				// without a version (no root .zgroup), the writer's setVersion
				// creates the root .zgroup
				Files.delete(root.resolve(ZGROUP_FILE));
				assertEquals(N5Reader.NO_VERSION, writer.getVersion());
				writer.setVersion();
				assertEquals(json("{\"zarr_format\":2}"), readJsonFile("", ZGROUP_FILE));
				assertEquals(ZarrVersion.ZARR_2_VERSION, writer.getVersion());
			}
			assertFalse(Files.exists(root.resolve(ZATTRS_FILE)));
		}
	}

	/**
	 * setAttributes modifies the attributes as returned by getAttributes:
	 * without mergeAttributes only .zattrs (.zgroup and .zarray are not
	 * changed), with mergeAttributes also the .zgroup or .zarray keys, which
	 * are written back to their file.
	 */
	@Test
	public void testSetAttributes() throws IOException {

		final Map<String, Object> attributes = new HashMap<>();
		attributes.put("b/e", 4);
		attributes.put("d", "x");
		attributes.put("f/g", true);
		attributes.put("fill_value", 5);
		final String zgroup = "{\"zarr_format\":2}";
		for (final boolean merge : new boolean[]{false, true}) {
			final String g = "group" + merge;
			final String n = "noattrs" + merge;
			final String d = "dataset" + merge;
			writeFile(g, ZGROUP_FILE, zgroup);
			writeFile(g, ZATTRS_FILE, "{\"a\":1,\"b\":{\"c\":2},\"d\":3}");
			writeFile(n, ZGROUP_FILE, zgroup);
			writeFile(d, ZARRAY_FILE, zarray());
			writeFile(d, ZATTRS_FILE, "{\"a\":1}");
			try (final ZarrKeyValueWriter writer = writer(merge, false)) {
				final ContainerDialect dialect = writer.getContainerDialect();
				for (final String p : new String[]{g, n, d})
					dialect.getAttributes(N5DirectoryPath.of(p)); // prime the cache
				dialect.setAttributes(N5DirectoryPath.of(g), attributes);
				dialect.setAttributes(N5DirectoryPath.of(n), Collections.singletonMap("a", 1));
				dialect.setAttributes(N5DirectoryPath.of(d), attributes);

				assertEquals(json("{\"a\":1,\"b\":{\"c\":2,\"e\":4},\"d\":\"x\",\"f\":{\"g\":true},\"fill_value\":5}"), readJsonFile(g, ZATTRS_FILE));
				assertEquals(json(zgroup), readJsonFile(g, ZGROUP_FILE));
				assertEquals(json("{\"a\":1}"), readJsonFile(n, ZATTRS_FILE));
				assertEquals(json(zgroup), readJsonFile(n, ZGROUP_FILE));
				if (merge) {
					// "fill_value" is a .zarray key
					assertEquals(json("{\"a\":1,\"b\":{\"e\":4},\"d\":\"x\",\"f\":{\"g\":true}}"), readJsonFile(d, ZATTRS_FILE));
					assertEquals(json(zarray("fill_value", "5")), readJsonFile(d, ZARRAY_FILE));
				} else {
					assertEquals(json("{\"a\":1,\"b\":{\"e\":4},\"d\":\"x\",\"f\":{\"g\":true},\"fill_value\":5}"), readJsonFile(d, ZATTRS_FILE));
					assertEquals(json(zarray()), readJsonFile(d, ZARRAY_FILE));
				}
				// NB: run twice: second iteration may use what the first iteration cached
				for (int i = 0; i < 2; i++) {
					final JsonObject expected = readJsonFile(d, ZATTRS_FILE);
					if (merge)
						readJsonFile(d, ZARRAY_FILE).asMap().forEach(expected::add);
					assertEquals(expected, dialect.getAttributes(N5DirectoryPath.of(d)));
				}
			}
		}
	}

	/**
	 * With mapN5Attributes, setAttribute with an N5 dataset attribute key of a
	 * dataset writes the value to .zarray (in zarr order), with and without
	 * mergeAttributes (counterpart to getAttribute). An invalid value throws
	 * IllegalArgumentException, and writes nothing. setAttributes does not map
	 * (counterpart to getAttributes), and neither does setAttribute for a
	 * group.
	 */
	@Test
	public void testSetAttributeMappedN5Attributes() throws IOException {

		for (final boolean merge : new boolean[]{false, true}) {
			final String d = "dataset" + merge;
			final String unmapped = "unmapped" + merge;
			final String g = "group" + merge;
			writeFile(d, ZARRAY_FILE, zarray());
			writeFile(unmapped, ZARRAY_FILE, zarray());
			writeFile(g, ZGROUP_FILE, "{\"zarr_format\":2}");
			try (final ZarrKeyValueWriter writer = writer(merge, true)) {
				final ContainerDialect dialect = writer.getContainerDialect();
				for (final String p : new String[]{d, unmapped, g})
					dialect.getAttributes(N5DirectoryPath.of(p)); // prime the cache
				final N5DirectoryPath path = N5DirectoryPath.of(d);

				dialect.setAttribute(path, DatasetAttributes.DIMENSIONS_KEY, new long[]{30, 40});
				dialect.setAttribute(path, DatasetAttributes.BLOCK_SIZE_KEY, new int[]{3, 4});
				dialect.setAttribute(path, DatasetAttributes.DATA_TYPE_KEY, DataType.INT16);
				dialect.setAttribute(path, DatasetAttributes.COMPRESSION_KEY, new GzipCompression(5));
				assertFalse(Files.exists(root.resolve(d).resolve(ZATTRS_FILE)));
				// NB: run twice: second iteration may use what the first iteration cached
				for (int i = 0; i < 2; i++) {
					final DatasetAttributes attributes = dialect.getDatasetAttributes(path);
					assertArrayEquals(new long[]{30, 40}, attributes.getDimensions());
					assertArrayEquals(new int[]{3, 4}, attributes.getBlockSize());
					assertEquals(DataType.INT16, attributes.getDataType());
					assertTrue(attributes.getCompression() instanceof GzipCompression);
				}
				final JsonObject zarray = readJsonFile(d, ZARRAY_FILE);
				assertEquals(JsonParser.parseString("[40,30]"), zarray.get("shape")); // C order
				assertEquals(JsonParser.parseString("[4,3]"), zarray.get("chunks"));

				final String before = readFile(d, ZARRAY_FILE);
				for (final String key : new String[]{DatasetAttributes.DIMENSIONS_KEY, DatasetAttributes.DATA_TYPE_KEY})
					assertThrows(key, IllegalArgumentException.class, () -> dialect.setAttribute(path, key, Collections.singletonMap("x", 1)));
				assertEquals(before, readFile(d, ZARRAY_FILE));

				dialect.setAttributes(N5DirectoryPath.of(unmapped), Collections.singletonMap(DatasetAttributes.DIMENSIONS_KEY, new long[]{30, 40}));
				assertEquals(json(zarray()), readJsonFile(unmapped, ZARRAY_FILE));
				assertEquals(json("{\"dimensions\":[30,40]}"), readJsonFile(unmapped, ZATTRS_FILE));

				dialect.setAttribute(N5DirectoryPath.of(g), DatasetAttributes.DIMENSIONS_KEY, new long[]{30, 40});
				assertEquals(json("{\"dimensions\":[30,40]}"), readJsonFile(g, ZATTRS_FILE));
				assertFalse(Files.exists(root.resolve(g).resolve(ZARRAY_FILE)));
			}
		}
	}

	/**
	 * Attribute path "/" replaces all attributes. Without mergeAttributes,
	 * that is .zattrs only.
	 */
	@Test
	public void testSetAttributesReplaceAll() throws IOException {

		final String zgroup = "{\"zarr_format\":2}";
		writeFile("group", ZGROUP_FILE, zgroup);
		writeFile("group", ZATTRS_FILE, "{\"a\":1}");
		writeFile("dataset", ZARRAY_FILE, zarray());
		writeFile("dataset", ZATTRS_FILE, "{\"a\":1}");
		try (final ZarrKeyValueWriter writer = writer(false, false)) {
			final ContainerDialect dialect = writer.getContainerDialect();
			for (final String p : new String[]{"group", "dataset"}) {
				dialect.getAttributes(N5DirectoryPath.of(p)); // prime the cache
				dialect.setAttributes(N5DirectoryPath.of(p), Collections.singletonMap("/", json("{\"b\":2}")));
				// NB: run twice: second iteration may use what the first iteration cached
				for (int i = 0; i < 2; i++)
					assertEquals(p, json("{\"b\":2}"), dialect.getAttributes(N5DirectoryPath.of(p)));
				assertEquals(p, json("{\"b\":2}"), readJsonFile(p, ZATTRS_FILE));
			}
			assertEquals(zgroup, readFile("group", ZGROUP_FILE));
			assertEquals(zarray(), readFile("dataset", ZARRAY_FILE));
		}
	}

	/**
	 * A {@code null} or empty map changes nothing, and does not create .zattrs.
	 */
	@Test
	public void testSetAttributesEmpty() throws IOException {

		writeFile("group", ZGROUP_FILE, "{\"zarr_format\":2}");
		writeFile("dataset", ZARRAY_FILE, zarray());
		for (final String path : new String[]{"group", "dataset"}) {
			dialect.setAttributes(N5DirectoryPath.of(path), null);
			dialect.setAttributes(N5DirectoryPath.of(path), Collections.emptyMap());
			assertFalse(path, Files.exists(root.resolve(path).resolve(ZATTRS_FILE)));
		}
		assertEquals(zarray(), readFile("dataset", ZARRAY_FILE));
	}

	/**
	 * Setting attributes of a path that is not a group or dataset (including
	 * a directory with only .zattrs) is an IO error (also for a {@code null}
	 * or empty map), and creates or changes nothing.
	 */
	@Test
	public void testSetAttributesOfNonNode() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("plain"));
		writeFile("orphan", ZATTRS_FILE, "{\"a\":1}");
		final List<Map<String, ?>> maps = Arrays.asList(Collections.singletonMap("a", 2), Collections.emptyMap(), null);
		for (final String path : new String[]{"missing", "missing/deeper", "afile", "afile/deeper", "plain", "orphan"})
			for (final Map<String, ?> map : maps)
				assertIOError(path, () -> dialect.setAttributes(N5DirectoryPath.of(path), map));
		assertFalse(Files.exists(root.resolve("missing")));
		assertEquals(3, Files.size(root.resolve("afile")));
		assertFalse(Files.exists(root.resolve("plain").resolve(ZATTRS_FILE)));
		assertEquals("{\"a\":1}", readFile("orphan", ZATTRS_FILE));
	}

	/**
	 * Attributes that cannot be read are an IO error.
	 */
	@Test
	public void testSetAttributesUnreadable() throws IOException {

		writeFile("zattrsIsDir", ZGROUP_FILE, "{\"zarr_format\":2}");
		Files.createDirectories(root.resolve("zattrsIsDir").resolve(ZATTRS_FILE));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError("zattrsIsDir", () -> dialect.setAttributes(N5DirectoryPath.of("zattrsIsDir"), Collections.singletonMap("a", 1)));
	}

	/**
	 * Stored .zattrs, .zgroup, or .zarray that cannot be parsed as json
	 * (including an empty file), or are json but not an object, are a parse
	 * error, and nothing is written.
	 */
	@Test
	public void testSetAttributesMalformed() throws IOException {

		final String[] contents = {"{ not json", "", "[1,2]", "42", "null"};
		final List<String[]> malformed = new ArrayList<>();
		for (int k = 0; k < contents.length; k++) {
			writeFile("zattrs" + k, ZGROUP_FILE, "{\"zarr_format\":2}");
			malformed.add(new String[]{"zattrs" + k, ZATTRS_FILE, contents[k]});
			malformed.add(new String[]{"zgroup" + k, ZGROUP_FILE, contents[k]});
			malformed.add(new String[]{"zarray" + k, ZARRAY_FILE, contents[k]});
		}
		for (final String[] c : malformed)
			writeFile(c[0], c[1], c[2]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.setAttributes(N5DirectoryPath.of(c[0]), Collections.singletonMap("a", 1)));
		for (final String[] c : malformed) {
			assertEquals(c[0], c[2], readFile(c[0], c[1]));
			if (!c[1].equals(ZATTRS_FILE))
				assertFalse(c[0], Files.exists(root.resolve(c[0]).resolve(ZATTRS_FILE)));
		}
	}

	/**
	 * Setting attributes such that they would no longer be a json object
	 * throws {@code IllegalArgumentException}, and writes nothing.
	 */
	@Test
	public void testSetAttributesNonObjectRoot() throws IOException {

		final String zattrs = "{\"a\":1}";
		writeFile("group", ZGROUP_FILE, "{\"zarr_format\":2}");
		writeFile("group", ZATTRS_FILE, zattrs);
		writeFile("dataset", ZARRAY_FILE, zarray());
		writeFile("dataset", ZATTRS_FILE, zattrs);
		final Object[][] cases = {
				{"/", 42},
				{"/", null},
				{"/", new int[]{1, 2}},
				{"", 42},
				{"[0]", 42}};
		for (final boolean merge : new boolean[]{false, true}) {
			try (final ZarrKeyValueWriter writer = writer(merge, false)) {
				final ContainerDialect dialect = writer.getContainerDialect();
				for (final String p : new String[]{"group", "dataset"}) {
					for (final Object[] c : cases) {
						final String message = "merge=" + merge + ", " + p + ": " + c[0] + " -> " + c[1];
						assertThrows(message, IllegalArgumentException.class,
								() -> dialect.setAttributes(N5DirectoryPath.of(p), Collections.singletonMap((String)c[0], c[1])));
						assertEquals(message, zattrs, readFile(p, ZATTRS_FILE));
					}
				}
				assertEquals(zarray(), readFile("dataset", ZARRAY_FILE));
				assertEquals("{\"zarr_format\":2}", readFile("group", ZGROUP_FILE));
			}
		}
	}

	/**
	 * Removes a top-level attribute, a nested attribute, an array element
	 * (later elements shift), an attribute whose name needs escaping, and an
	 * attribute addressed with "..", from .zattrs, with and without
	 * mergeAttributes. .zgroup is not changed. Removing a missing attribute
	 * returns {@code false} and changes nothing.
	 */
	@Test
	public void testRemoveAttribute() throws IOException {

		final String zgroup = "{\"zarr_format\":2}";
		final String content = "{\"a\":1,\"b\":{\"c\":2,\"d\":3},\"e\":[1,2,3],\"f/g\":4,\"h\":5}";
		final String[][] cases = {
				// attribute path, expected attributes after removal
				{"a", "{\"b\":{\"c\":2,\"d\":3},\"e\":[1,2,3],\"f/g\":4,\"h\":5}"},
				{"b/c", "{\"a\":1,\"b\":{\"d\":3},\"e\":[1,2,3],\"f/g\":4,\"h\":5}"},
				{"e[1]", "{\"a\":1,\"b\":{\"c\":2,\"d\":3},\"e\":[1,3],\"f/g\":4,\"h\":5}"},
				{"f\\/g", "{\"a\":1,\"b\":{\"c\":2,\"d\":3},\"e\":[1,2,3],\"h\":5}"},
				{"b/../h", "{\"a\":1,\"b\":{\"c\":2,\"d\":3},\"e\":[1,2,3],\"f/g\":4}"}};
		for (final boolean merge : new boolean[]{false, true}) {
			try (final ZarrKeyValueWriter writer = writer(merge, false)) {
				final ContainerDialect dialect = writer.getContainerDialect();
				for (int k = 0; k < cases.length; k++) {
					final String group = "group" + k + merge;
					final String[] c = cases[k];
					writeFile(group, ZGROUP_FILE, zgroup);
					writeFile(group, ZATTRS_FILE, content);
					dialect.getAttributes(N5DirectoryPath.of(group)); // prime the cache
					assertTrue(c[0], dialect.removeAttribute(N5DirectoryPath.of(group), c[0]));
					assertEquals(c[0], json(c[1]), readJsonFile(group, ZATTRS_FILE));
					assertEquals(c[0], zgroup, readFile(group, ZGROUP_FILE));
				}
				final String missing = "missing" + merge;
				writeFile(missing, ZGROUP_FILE, zgroup);
				writeFile(missing, ZATTRS_FILE, content);
				for (final String attributePath : new String[]{"x", "a/x", "b/x", "e[3]", "e/x"}) {
					assertFalse(attributePath, dialect.removeAttribute(N5DirectoryPath.of(missing), attributePath));
					assertNull(attributePath, dialect.removeAttribute(N5DirectoryPath.of(missing), attributePath, Object.class));
				}
				assertEquals(content, readFile(missing, ZATTRS_FILE));
				assertEquals(zgroup, readFile(missing, ZGROUP_FILE));
			}
		}
	}

	/**
	 * removeAttribute addresses the attributes as returned by getAttributes:
	 * without mergeAttributes, the keys of .zarray cannot be removed, with
	 * mergeAttributes they are removed from .zarray.
	 */
	@Test
	public void testRemoveAttributeZArrayKey() throws IOException {

		for (final boolean merge : new boolean[]{false, true}) {
			final String d = "dataset" + merge;
			writeFile(d, ZARRAY_FILE, zarray());
			writeFile(d, ZATTRS_FILE, "{\"a\":1}");
			try (final ZarrKeyValueWriter writer = writer(merge, false)) {
				final ContainerDialect dialect = writer.getContainerDialect();
				dialect.getAttributes(N5DirectoryPath.of(d)); // prime the cache
				assertEquals(merge, dialect.removeAttribute(N5DirectoryPath.of(d), "dimension_separator"));
				assertEquals(json(merge ? zarray("dimension_separator", null) : zarray()), readJsonFile(d, ZARRAY_FILE));
				assertEquals("{\"a\":1}", readFile(d, ZATTRS_FILE));
			}
		}
	}

	/**
	 * Removing a typed attribute returns it. An attribute that cannot be read
	 * as the requested type throws {@code N5ClassCastException}, and is not
	 * removed.
	 */
	@Test
	public void testRemoveAttributeTyped() throws IOException {

		final String content = "{\"a\":1,\"b\":\"x\"}";
		writeFile("group", ZGROUP_FILE, "{\"zarr_format\":2}");
		writeFile("group", ZATTRS_FILE, content);
		final N5DirectoryPath group = N5DirectoryPath.of("group");
		dialect.getAttributes(group); // prime the cache
		assertThrows(N5ClassCastException.class, () -> dialect.removeAttribute(group, "b", Integer.class));
		assertThrows(N5ClassCastException.class, () -> dialect.removeAttribute(group, "a", int[].class));
		assertEquals(content, readFile("group", ZATTRS_FILE));
		assertEquals(Integer.valueOf(1), dialect.removeAttribute(group, "a", Integer.class));
		assertEquals(json("{\"b\":\"x\"}"), readJsonFile("group", ZATTRS_FILE));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertEquals(json("{\"zarr_format\":2,\"b\":\"x\"}"), dialect.getAttributes(group));
	}

	/**
	 * A json null is removed. The typed variant returns {@code JsonNull} for
	 * {@code JsonElement} and {@code JsonNull}, and {@code null} for any other
	 * type.
	 */
	@Test
	public void testRemoveAttributeJsonNull() throws IOException {

		final Class<?>[] types = {null, Integer.class, String.class, Object.class, JsonElement.class, JsonNull.class};
		for (final Class<?> type : types) {
			final String group = type == null ? "untyped" : type.getSimpleName();
			writeFile(group, ZGROUP_FILE, "{\"zarr_format\":2}");
			writeFile(group, ZATTRS_FILE, "{\"a\":null,\"b\":1}");
			dialect.getAttributes(N5DirectoryPath.of(group)); // prime the cache
			if (type == null)
				assertTrue(dialect.removeAttribute(N5DirectoryPath.of(group), "a"));
			else
				assertEquals(group, type == JsonElement.class || type == JsonNull.class ? JsonNull.INSTANCE : null,
						dialect.removeAttribute(N5DirectoryPath.of(group), "a", type));
			assertEquals(group, json("{\"b\":1}"), readJsonFile(group, ZATTRS_FILE));
		}
	}

	/**
	 * Attribute path "/" (or anything that normalizes to it) removes all
	 * attributes. Without mergeAttributes, that is .zattrs only. The typed
	 * variant returns the removed attributes.
	 */
	@Test
	public void testRemoveAttributeRoot() throws IOException {

		final String zgroup = "{\"zarr_format\":2}";
		final String content = "{\"a\":1,\"b\":{\"c\":2}}";
		try (final ZarrKeyValueWriter writer = writer(false, false)) {
			final ContainerDialect dialect = writer.getContainerDialect();
			for (final String attributePath : new String[]{"/", "", "a/.."}) {
				for (final boolean typed : new boolean[]{false, true}) {
					final String group = "group" + attributePath.replaceAll("[/.]", "_") + typed;
					final String message = "\"" + attributePath + "\" typed=" + typed;
					writeFile(group, ZGROUP_FILE, zgroup);
					writeFile(group, ZATTRS_FILE, content);
					dialect.getAttributes(N5DirectoryPath.of(group)); // prime the cache
					if (typed) {
						final Map<?, ?> removed = dialect.removeAttribute(N5DirectoryPath.of(group), attributePath, Map.class);
						assertEquals(message, json(content), new GsonBuilder().create().toJsonTree(removed));
					} else
						assertTrue(message, dialect.removeAttribute(N5DirectoryPath.of(group), attributePath));
					assertEquals(message, "{}", readFile(group, ZATTRS_FILE));
					assertEquals(message, zgroup, readFile(group, ZGROUP_FILE));
					// NB: run twice: second iteration may use what the first iteration cached
					for (int i = 0; i < 2; i++)
						assertEquals(message, new JsonObject(), dialect.getAttributes(N5DirectoryPath.of(group)));
				}
			}
		}
	}

	/**
	 * Removing from a path that is not a group or dataset (including a
	 * directory with only .zattrs), or has no attributes, removes nothing, and
	 * creates or changes nothing.
	 */
	@Test
	public void testRemoveAttributeOfNonNode() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("plain"));
		writeFile("orphan", ZATTRS_FILE, "{\"a\":1}");
		writeFile("noattrs", ZGROUP_FILE, "{\"zarr_format\":2}");
		try (final ZarrKeyValueWriter writer = writer(false, false)) {
			final ContainerDialect dialect = writer.getContainerDialect();
			// NB: run twice: second iteration may use what the first iteration cached
			for (int i = 0; i < 2; i++) {
				for (final String path : new String[]{"missing", "missing/deeper", "afile", "afile/deeper", "plain", "orphan", "noattrs"}) {
					for (final String attributePath : new String[]{"a", "/"}) {
						assertFalse(path, dialect.removeAttribute(N5DirectoryPath.of(path), attributePath));
						assertNull(path, dialect.removeAttribute(N5DirectoryPath.of(path), attributePath, Object.class));
					}
				}
			}
		}
		assertFalse(Files.exists(root.resolve("missing")));
		assertEquals(3, Files.size(root.resolve("afile")));
		assertFalse(Files.exists(root.resolve("plain").resolve(ZATTRS_FILE)));
		assertEquals("{\"a\":1}", readFile("orphan", ZATTRS_FILE));
		assertFalse(Files.exists(root.resolve("noattrs").resolve(ZATTRS_FILE)));
	}

	/**
	 * Attributes that cannot be read are an IO error.
	 */
	@Test
	public void testRemoveAttributeUnreadable() throws IOException {

		writeFile("zattrsIsDir", ZGROUP_FILE, "{\"zarr_format\":2}");
		Files.createDirectories(root.resolve("zattrsIsDir").resolve(ZATTRS_FILE));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String attributePath : new String[]{"a", "/"}) {
				assertIOError(attributePath, () -> dialect.removeAttribute(N5DirectoryPath.of("zattrsIsDir"), attributePath));
				assertIOError(attributePath, () -> dialect.removeAttribute(N5DirectoryPath.of("zattrsIsDir"), attributePath, Object.class));
			}
		}
	}

	/**
	 * Stored .zattrs, .zgroup, or .zarray that cannot be parsed as json
	 * (including an empty file), or are json but not an object, are a parse
	 * error, and nothing is written (also not when removing "/").
	 */
	@Test
	public void testRemoveAttributeMalformed() throws IOException {

		final String[] contents = {"{ not json", "", "[1,2]", "42", "null"};
		final List<String[]> malformed = new ArrayList<>();
		for (int k = 0; k < contents.length; k++) {
			writeFile("zattrs" + k, ZGROUP_FILE, "{\"zarr_format\":2}");
			malformed.add(new String[]{"zattrs" + k, ZATTRS_FILE, contents[k]});
			writeFile("zgroup" + k, ZATTRS_FILE, "{\"a\":1}");
			malformed.add(new String[]{"zgroup" + k, ZGROUP_FILE, contents[k]});
			writeFile("zarray" + k, ZATTRS_FILE, "{\"a\":1}");
			malformed.add(new String[]{"zarray" + k, ZARRAY_FILE, contents[k]});
		}
		for (final String[] c : malformed)
			writeFile(c[0], c[1], c[2]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String[] c : malformed) {
				for (final String attributePath : new String[]{"a", "/"}) {
					final String message = c[0] + " " + attributePath;
					assertThrows(message, N5JsonParseException.class, () -> dialect.removeAttribute(N5DirectoryPath.of(c[0]), attributePath));
					assertThrows(message, N5JsonParseException.class, () -> dialect.removeAttribute(N5DirectoryPath.of(c[0]), attributePath, Object.class));
				}
			}
		}
		for (final String[] c : malformed) {
			assertEquals(c[0], c[2], readFile(c[0], c[1]));
			if (!c[1].equals(ZATTRS_FILE))
				assertEquals(c[0], "{\"a\":1}", readFile(c[0], ZATTRS_FILE));
		}
	}

	/**
	 * Creating a group creates it and all missing parent groups. An existing
	 * group is not changed. A dataset cannot be a group, or have children, so
	 * creating a group at, or underneath, a dataset is an IO error, and
	 * nothing is written.
	 */
	@Test
	public void testCreateGroup() throws IOException {

		final String zgroup = "{\"zarr_format\":2,\"x\":1}";
		writeFile("group", ZGROUP_FILE, zgroup);
		writeFile("group", ZATTRS_FILE, "{\"a\":1}");
		writeFile("dataset", ZARRAY_FILE, zarray());
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : new String[]{"", "/", "new", "a/b/c", "group"}) {
				dialect.createGroup(N5DirectoryPath.of(path));
				assertTrue(path, dialect.groupExists(N5DirectoryPath.of(path)));
			}
			assertTrue(dialect.groupExists(N5DirectoryPath.of("a")));
			assertTrue(dialect.groupExists(N5DirectoryPath.of("a/b")));
			for (final String path : new String[]{"dataset", "dataset/child", "dataset/child/deeper"})
				assertIOError(path, () -> dialect.createGroup(N5DirectoryPath.of(path)));
			assertTrue(dialect.datasetExists(N5DirectoryPath.of("dataset")));
		}
		assertEquals(zgroup, readFile("group", ZGROUP_FILE));
		assertEquals("{\"a\":1}", readFile("group", ZATTRS_FILE));
		assertFalse(Files.exists(root.resolve("new").resolve(ZATTRS_FILE)));
		assertFalse(Files.exists(root.resolve("dataset").resolve(ZGROUP_FILE)));
		assertFalse(Files.exists(root.resolve("dataset").resolve("child")));
	}

	/**
	 * Creating a group at, or underneath, a regular file is an IO error.
	 */
	@Test
	public void testCreateGroupIOError() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"afile", "afile/deeper"})
				assertIOError(path, () -> dialect.createGroup(N5DirectoryPath.of(path)));
		assertEquals(3, Files.size(root.resolve("afile")));
	}

	/**
	 * Creating a group at, or underneath, a path with a malformed .zgroup or
	 * .zarray throws N5JsonParseException, and nothing is written.
	 */
	@Test
	public void testCreateGroupMalformed() throws IOException {

		final String[][] malformed = {
				{"zgroupMalformed", ZGROUP_FILE, "{ not json"},
				{"zgroupEmpty", ZGROUP_FILE, ""},
				{"zgroupArray", ZGROUP_FILE, "[1,2]"},
				{"zgroupFormat3", ZGROUP_FILE, "{\"zarr_format\":3}"},
				{"zarrayMalformed", ZARRAY_FILE, "{ not json"},
				{"zarrayArray", ZARRAY_FILE, "[1,2]"},
				{"zarrayShapeNegative", ZARRAY_FILE, zarray("shape", "[-20,10]")}};
		for (final String[] c : malformed)
			writeFile(c[0], c[1], c[2]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				for (final String path : new String[]{c[0], c[0] + "/child"})
					assertThrows(path, N5JsonParseException.class, () -> dialect.createGroup(N5DirectoryPath.of(path)));
		for (final String[] c : malformed) {
			assertEquals(c[0], c[2], readFile(c[0], c[1]));
			assertFalse(c[0], Files.exists(root.resolve(c[0]).resolve("child")));
			if (c[1].equals(ZARRAY_FILE))
				assertFalse(c[0], Files.exists(root.resolve(c[0]).resolve(ZGROUP_FILE)));
		}
	}

	private String readFile(final String group, final String filename) throws IOException {

		return new String(Files.readAllBytes(root.resolve(group).resolve(filename)), StandardCharsets.UTF_8);
	}

	/**
	 * setDatasetAttributes with the attributes of the dataset (normalizing),
	 * and then with {@code withDimensions}, changes only "shape" in .zarray.
	 * Everything else, in particular non-default order, dimension separator,
	 * dtype (byte order), fill value, and compressor, is kept, and so are the
	 * user attributes in .zattrs.
	 */
	@Test
	public void testSetDatasetAttributesWithDimensions() throws IOException {

		final String nonDefault = zarray()
				.replace("\"order\":\"C\"", "\"order\":\"F\"")
				.replace("\"dimension_separator\":\".\"", "\"dimension_separator\":\"/\"")
				.replace("\"<u1\"", "\">i2\"")
				.replace("\"fill_value\":0", "\"fill_value\":7")
				.replace("\"compressor\":null", "\"compressor\":{\"id\":\"gzip\",\"level\":5}");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			// NB: a separate dataset per iteration, because the cache skips unchanged writes
			final String p = "dataset" + i;
			writeFile(p, ZARRAY_FILE, nonDefault);
			writeFile(p, ZATTRS_FILE, "{\"a\":1}");
			final N5DirectoryPath path = N5DirectoryPath.of(p);

			dialect.setDatasetAttributes(path, dialect.getDatasetAttributes(path));
			final JsonObject normalized = readJson(p, ZARRAY_FILE);
			assertEquals(JsonParser.parseString("[20,10]"), normalized.get("shape"));
			assertEquals("F", normalized.get("order").getAsString());
			assertEquals("/", normalized.get("dimension_separator").getAsString());
			assertEquals(">i2", normalized.get("dtype").getAsString());
			assertEquals(7, normalized.get("fill_value").getAsInt());
			assertEquals("gzip", normalized.getAsJsonObject("compressor").get("id").getAsString());

			final DatasetAttributes resized = dialect.getDatasetAttributes(path).withDimensions(new long[]{30, 40});
			dialect.setDatasetAttributes(path, resized);
			final JsonObject json = readJson(p, ZARRAY_FILE);
			assertEquals(JsonParser.parseString("[30,40]"), json.remove("shape")); // F order
			normalized.remove("shape");
			assertEquals(normalized, json);
			assertArrayEquals(new long[]{30, 40}, dialect.getDatasetAttributes(path).getDimensions());
			assertEquals(JsonParser.parseString("{\"a\":1}"), readJson(p, ZATTRS_FILE));
		}
	}

	private JsonObject readJson(final String group, final String filename) throws IOException {

		return JsonParser.parseString(new String(Files.readAllBytes(root.resolve(group).resolve(filename)), StandardCharsets.UTF_8)).getAsJsonObject();
	}

	/**
	 * createDataset and setDatasetAttributes require ZarrDatasetAttributes,
	 * and throw IllegalArgumentException (writing nothing) for a plain
	 * DatasetAttributes, or the DatasetAttributes of another format.
	 */
	@Test
	public void testDatasetAttributesWrongType() throws IOException {

		writeFile("dataset", ZARRAY_FILE, zarray());
		final byte[] zarray = Files.readAllBytes(root.resolve("dataset").resolve(ZARRAY_FILE));
		final DatasetAttributes[] wrongTypes = {
				new DatasetAttributes(new long[]{30, 40}, new int[]{3, 4}, DataType.INT16),
				ZarrV3DatasetAttributes.from(new DatasetAttributes(new long[]{30, 40}, new int[]{3, 4}, DataType.INT16), "/", "0")};
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final DatasetAttributes attributes : wrongTypes) {
				final String msg = attributes.getClass().getSimpleName();
				assertThrows(msg, IllegalArgumentException.class, () -> dialect.createDataset(N5DirectoryPath.of("new/dataset"), attributes));
				assertFalse(msg, Files.exists(root.resolve("new")));
				assertThrows(msg, IllegalArgumentException.class, () -> dialect.createDataset(N5DirectoryPath.of("dataset"), attributes));
				assertThrows(msg, IllegalArgumentException.class, () -> dialect.setDatasetAttributes(N5DirectoryPath.of("dataset"), attributes));
				assertArrayEquals(msg, zarray, Files.readAllBytes(root.resolve("dataset").resolve(ZARRAY_FILE)));
				assertArrayEquals(msg, new long[]{10, 20}, dialect.getDatasetAttributes(N5DirectoryPath.of("dataset")).getDimensions());
			}
		}
	}

	/**
	 * createDataset on an existing dataset replaces the mandatory dataset
	 * attributes (.zarray), and keeps the user attributes (.zattrs).
	 */
	@Test
	public void testCreateDatasetKeepsAttributes() throws IOException {

		final DatasetAttributes attributes = n5.getConvertedDatasetAttributes(
				new DatasetAttributes(new long[]{30, 40}, new int[]{3, 4}, DataType.INT16));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			// NB: a separate dataset per iteration, because the cache skips unchanged writes
			final String p = "dataset" + i;
			writeFile(p, ZARRAY_FILE, zarray());
			writeFile(p, ZATTRS_FILE, "{\"a\":1}");
			final N5DirectoryPath path = N5DirectoryPath.of(p);
			// prime the cache
			assertEquals(Integer.valueOf(1), dialect.getAttribute(path, "a", Integer.class));
			assertArrayEquals(new long[]{10, 20}, dialect.getDatasetAttributes(path).getDimensions());

			dialect.createDataset(path, attributes);

			final DatasetAttributes created = dialect.getDatasetAttributes(path);
			assertArrayEquals(new long[]{30, 40}, created.getDimensions());
			assertArrayEquals(new int[]{3, 4}, created.getBlockSize());
			assertEquals(DataType.INT16, created.getDataType());
			assertEquals(Integer.valueOf(1), dialect.getAttribute(path, "a", Integer.class));
		}
	}

	/**
	 * A path that is not a dataset (it does not exist, is a regular file, or
	 * a directory without .zarray) returns {@code null}.
	 */
	@Test
	public void testGetDatasetAttributesOfNonDataset() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("nometadata"));
		writeFile("group", ZGROUP_FILE, "{\"zarr_format\":2}");
		writeFile("zattrsOnly", ZATTRS_FILE, "{\"foo\":1}");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"missing", "afile", "afile/deeper", "nometadata", "group", "zattrsOnly"})
				assertNull(path, dialect.getDatasetAttributes(N5DirectoryPath.of(path)));
	}

	/**
	 * A .zarray that cannot be read is an IO error.
	 */
	@Test
	public void testGetDatasetAttributesUnreadable() throws IOException {

		Files.createDirectories(root.resolve("zarrayIsDir").resolve(ZARRAY_FILE));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError("zarrayIsDir", () -> dialect.getDatasetAttributes(N5DirectoryPath.of("zarrayIsDir")));
	}

	/**
	 * A .zarray that cannot be parsed as json, or is json but not an object,
	 * or is not a valid .zarray, is a parse error. (A corrupt dataset is not
	 * reported as a missing one.)
	 */
	@Test
	public void testGetDatasetAttributesMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"},
				{"formatMissing", zarray("zarr_format", null)},
				{"format3", zarray("zarr_format", "3")},
				{"formatString", zarray("zarr_format", "\"abc\"")},
				{"shapeMissing", zarray("shape", null)},
				{"shapeNull", zarray("shape", "null")},
				{"shapeString", zarray("shape", "\"abc\"")},
				{"shapeNegative", zarray("shape", "[-20,10]")},
				{"rankMismatch", zarray("shape", "[20,10,5]")},
				{"chunksMissing", zarray("chunks", null)},
				{"chunksZero", zarray("chunks", "[0,5]")},
				{"dtypeMissing", zarray("dtype", null)},
				{"dtypeUnknown", zarray("dtype", "\"foo\"")},
				{"dtypeNumber", zarray("dtype", "42")},
				{"dtypeStructured", zarray("dtype", "[[\"a\",\"<u1\"]]")},
				{"compressorUnknown", zarray("compressor", "{\"id\":\"nope\"}")},
				{"compressorNoId", zarray("compressor", "{}")},
				{"compressorString", zarray("compressor", "\"gzip\"")},
				{"compressorBadParameter", zarray("compressor", "{\"id\":\"zlib\",\"level\":\"x\"}")},
				{"fillValueObject", zarray("fill_value", "{}")},
				{"orderMissing", zarray("order", null)},
				{"orderNull", zarray("order", "null")},
				{"orderUnknown", zarray("order", "\"X\"")},
				{"orderNumber", zarray("order", "1")},
				{"filtersMissing", zarray("filters", null)},
				{"filtersUnknown", zarray("filters", "[{\"id\":\"nope\"}]")},
				{"filtersString", zarray("filters", "\"x\"")},
				{"separatorUnknown", zarray("dimension_separator", "\"x\"")},
				{"separatorNull", zarray("dimension_separator", "null")}};
		for (final String[] c : malformed)
			writeFile(c[0], ZARRAY_FILE, c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.getDatasetAttributes(N5DirectoryPath.of(c[0])));
	}

	/**
	 * A group has a .zgroup. A path that does not exist, is a regular file, a
	 * directory without .zgroup, or a dataset is not a group.
	 */
	@Test
	public void testGroupExists() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("nometadata"));
		writeFile("group", ZGROUP_FILE, "{\"zarr_format\":2}");
		writeFile("dataset", ZARRAY_FILE, zarray());
		writeFile("zattrsOnly", ZATTRS_FILE, "{\"foo\":1}");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			assertTrue(dialect.groupExists(N5DirectoryPath.of("group")));
			for (final String path : new String[]{"missing", "afile", "afile/deeper", "nometadata", "dataset", "zattrsOnly"})
				assertFalse(path, dialect.groupExists(N5DirectoryPath.of(path)));
		}
	}

	/**
	 * A .zgroup that cannot be read is an IO error.
	 */
	@Test
	public void testGroupExistsUnreadable() throws IOException {

		Files.createDirectories(root.resolve("zgroupIsDir").resolve(ZGROUP_FILE));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError("zgroupIsDir", () -> dialect.groupExists(N5DirectoryPath.of("zgroupIsDir")));
	}

	/**
	 * A .zgroup that cannot be parsed as json, or is json but not an object,
	 * or does not have "zarr_format": 2, is a parse error. (A corrupt group is
	 * not reported as a missing one.)
	 */
	@Test
	public void testGroupExistsMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"},
				{"formatMissing", "{}"},
				{"format3", "{\"zarr_format\":3}"},
				{"formatString", "{\"zarr_format\":\"2\"}"}};
		for (final String[] c : malformed)
			writeFile(c[0], ZGROUP_FILE, c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.groupExists(N5DirectoryPath.of(c[0])));
	}

	/**
	 * Lists the top-level attributes, with their inferred class. (With
	 * mergeAttributes, these include the .zgroup attributes.)
	 */
	@Test
	public void testListAttributes() throws IOException {

		writeFile("group", ZGROUP_FILE, "{\"zarr_format\":2}");
		writeFile("group", ZATTRS_FILE, "{\"a\":1,\"b\":\"x\",\"c\":[1.5]}");
		final Map<String, Class<?>> expected = new HashMap<>();
		expected.put("zarr_format", long.class);
		expected.put("a", long.class);
		expected.put("b", String.class);
		expected.put("c", double[].class);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertEquals(expected, dialect.listAttributes(N5DirectoryPath.of("group")));
	}

	/**
	 * A path that is not a group or dataset has no attributes: an empty map.
	 */
	@Test
	public void testListAttributesOfNonNode() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("nometadata"));
		writeFile("zattrsOnly", ZATTRS_FILE, "{\"foo\":1}");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"missing", "afile", "afile/deeper", "nometadata", "zattrsOnly"})
				assertEquals(path, Collections.emptyMap(), dialect.listAttributes(N5DirectoryPath.of(path)));
	}

	/**
	 * A .zattrs that cannot be read is an IO error.
	 */
	@Test
	public void testListAttributesUnreadable() throws IOException {

		writeFile("zattrsIsDir", ZGROUP_FILE, "{\"zarr_format\":2}");
		Files.createDirectories(root.resolve("zattrsIsDir").resolve(ZATTRS_FILE));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError("zattrsIsDir", () -> dialect.listAttributes(N5DirectoryPath.of("zattrsIsDir")));
	}

	/**
	 * A .zattrs that cannot be parsed as json, or is json but not an object,
	 * is a parse error.
	 */
	@Test
	public void testListAttributesMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"}};
		for (final String[] c : malformed) {
			writeFile(c[0], ZGROUP_FILE, "{\"zarr_format\":2}");
			writeFile(c[0], ZATTRS_FILE, c[1]);
		}
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.listAttributes(N5DirectoryPath.of(c[0])));
	}

	/**
	 * remove does not depend on the dialect: a directory that is not a group
	 * or dataset (no .zgroup or .zarray) is removed too, with everything
	 * underneath it.
	 */
	@Test
	public void testRemovePlainDirectory() throws IOException {

		writeFile("plain", ZATTRS_FILE, "{\"a\":1}");
		writeFile("plain/g", ZGROUP_FILE, "{\"zarr_format\":2}");
		Files.write(root.resolve("plain/other.txt"), new byte[]{1, 2, 3});
		// NB: with caching, the hierarchy may be cached
		assertFalse(dialect.groupExists(N5DirectoryPath.of("plain")));
		assertTrue(dialect.groupExists(N5DirectoryPath.of("plain/g")));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			assertTrue(dialect.remove(N5DirectoryPath.of("plain")));
			assertFalse(Files.exists(root.resolve("plain")));
			assertFalse(dialect.groupExists(N5DirectoryPath.of("plain/g")));
		}
	}
}
