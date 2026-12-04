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
import org.janelia.saalfeldlab.n5.AbstractContainerDialectTest;
import org.janelia.saalfeldlab.n5.Compression;
import org.janelia.saalfeldlab.n5.ContainerDialect;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.FileSystemKeyValueRoot;
import org.janelia.saalfeldlab.n5.GsonN5Writer;
import org.janelia.saalfeldlab.n5.GzipCompression;
import org.janelia.saalfeldlab.n5.N5Exception.N5ClassCastException;
import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.janelia.saalfeldlab.n5.N5Reader;
import org.janelia.saalfeldlab.n5.RawCompression;
import org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3DatasetAttributes;
import org.junit.Test;

/**
 * Tests the {@link ContainerDialect} contract for {@link ZarrV2Dialect} on the
 * file system, with and without metadata caching.
 * <p>
 * Every read is done twice, so that with caching the second read checks
 * what (if anything) the first read cached.
 */
public class ZarrV2DialectTest extends AbstractContainerDialectTest {

	/**
	 * The writer under test, with mapN5Attributes, without mergeAttributes.
	 * (The tests of {@link AbstractContainerDialectTest} expect getAttributes
	 * to return exactly the attributes in .zattrs. mergeAttributes is tested
	 * here.)
	 */
	@Override
	protected GsonN5Writer createWriter(final Path root, final boolean cacheMeta) {

		return new ZarrKeyValueWriter(new FileSystemKeyValueRoot(root.toString()), new GsonBuilder(), true, false, ".", cacheMeta);
	}

	private static final String ZGROUP = "{\"zarr_format\":2}";

	@Override
	protected void writeGroup(final String path, final String attributes) throws IOException {

		writeFile(path, ZGROUP_FILE, ZGROUP);
		if (attributes != null)
			writeFile(path, ZATTRS_FILE, attributes);
	}

	@Override
	protected void writeDataset(final String path, final String attributes) throws IOException {

		writeFile(path, ZARRAY_FILE, zarray());
		if (attributes != null)
			writeFile(path, ZATTRS_FILE, attributes);
	}

	@Override
	protected void writeUnreadableAttributes(final String path) throws IOException {

		writeFile(path, ZGROUP_FILE, ZGROUP);
		Files.createDirectories(root.resolve(path).resolve(ZATTRS_FILE));
	}

	/**
	 * A .zattrs (of a group), .zgroup, or .zarray that cannot be parsed as
	 * json (including an empty file), or is json but not an object.
	 */
	@Override
	protected List<String> writeMalformedNodes(final String prefix) throws IOException {

		final String[] contents = {"{ not json", "", "[1,2]", "42", "null"};
		final List<String> paths = new ArrayList<>();
		for (int k = 0; k < contents.length; k++) {
			writeFile(prefix + "zattrs" + k, ZGROUP_FILE, ZGROUP);
			writeFile(prefix + "zattrs" + k, ZATTRS_FILE, contents[k]);
			writeFile(prefix + "zgroup" + k, ZGROUP_FILE, contents[k]);
			writeFile(prefix + "zgroup" + k, ZATTRS_FILE, "{\"a\":1}");
			writeFile(prefix + "zarray" + k, ZARRAY_FILE, contents[k]);
			writeFile(prefix + "zarray" + k, ZATTRS_FILE, "{\"a\":1}");
			paths.addAll(Arrays.asList(prefix + "zattrs" + k, prefix + "zgroup" + k, prefix + "zarray" + k));
		}
		return paths;
	}

	/**
	 * A directory without .zgroup or .zarray, and one with only .zattrs.
	 */
	@Override
	protected List<String> writeNonNodeDirectories() throws IOException {

		Files.createDirectories(root.resolve("nonNodePlain"));
		writeFile("nonNodeOrphan", ZATTRS_FILE, "{\"a\":1}");
		return Arrays.asList("nonNodePlain", "nonNodeOrphan");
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
		try (final ZarrKeyValueWriter merge = writer(true, false)) {
			// NB: run twice: second iteration may use what the first iteration cached
			for (int i = 0; i < 2; i++) {
				assertNullFiltersReadAsEmptyList(merge.getContainerDialect(), "nullFilters", listTypes);
				assertNullFiltersReadAsEmptyList(dialect, "zattrsFilters", listTypes);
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
	 * With mergeAttributes, setAttributes modifies the attributes as returned
	 * by getAttributes, including the .zgroup or .zarray keys, which are
	 * written back to their file. Other attributes are written to .zattrs.
	 */
	@Test
	public void testSetAttributesMerge() throws IOException {

		final Map<String, Object> attributes = new HashMap<>();
		attributes.put("b/e", 4);
		attributes.put("fill_value", 5);
		writeFile("group", ZGROUP_FILE, ZGROUP);
		writeFile("group", ZATTRS_FILE, "{\"a\":1,\"b\":{\"c\":2}}");
		writeFile("dataset", ZARRAY_FILE, zarray());
		writeFile("dataset", ZATTRS_FILE, "{\"a\":1}");
		try (final ZarrKeyValueWriter writer = writer(true, false)) {
			final ContainerDialect dialect = writer.getContainerDialect();
			for (final String p : new String[]{"group", "dataset"})
				dialect.getAttributes(N5DirectoryPath.of(p)); // prime the cache
			dialect.setAttributes(N5DirectoryPath.of("group"), attributes);
			dialect.setAttributes(N5DirectoryPath.of("dataset"), attributes);

			assertEquals(json("{\"a\":1,\"b\":{\"c\":2,\"e\":4},\"fill_value\":5}"), readJsonFile("group", ZATTRS_FILE));
			assertEquals(json(ZGROUP), readJsonFile("group", ZGROUP_FILE));
			// "fill_value" is a .zarray key
			assertEquals(json("{\"a\":1,\"b\":{\"e\":4}}"), readJsonFile("dataset", ZATTRS_FILE));
			assertEquals(json(zarray("fill_value", "5")), readJsonFile("dataset", ZARRAY_FILE));
			// NB: run twice: second iteration may use what the first iteration cached
			for (int i = 0; i < 2; i++) {
				final JsonObject expected = readJsonFile("dataset", ZATTRS_FILE);
				readJsonFile("dataset", ZARRAY_FILE).asMap().forEach(expected::add);
				assertEquals(expected, dialect.getAttributes(N5DirectoryPath.of("dataset")));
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
	 * With mergeAttributes, setting attributes such that they would no longer
	 * be a json object throws {@code IllegalArgumentException}, and writes
	 * nothing.
	 */
	@Test
	public void testSetAttributesNonObjectRootMerge() throws IOException {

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
		try (final ZarrKeyValueWriter writer = writer(true, false)) {
			final ContainerDialect dialect = writer.getContainerDialect();
			for (final String p : new String[]{"group", "dataset"}) {
				for (final Object[] c : cases) {
					final String message = p + ": " + c[0] + " -> " + c[1];
					assertThrows(message, IllegalArgumentException.class,
							() -> dialect.setAttributes(N5DirectoryPath.of(p), Collections.singletonMap((String)c[0], c[1])));
					assertEquals(message, zattrs, readFile(p, ZATTRS_FILE));
				}
			}
			assertEquals(zarray(), readFile("dataset", ZARRAY_FILE));
			assertEquals(ZGROUP, readFile("group", ZGROUP_FILE));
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
	 * A dataset cannot have children, so a group without children becomes a
	 * dataset, keeping its attributes. Creating a dataset at a group with
	 * children (also plain directories) is an IO error, and nothing is
	 * written.
	 */
	@Test
	public void testCreateDatasetOfGroup() throws IOException {

		writeGroup("group", "{\"a\":1}");
		writeGroup("parent", null);
		writeGroup("parent/child", null);
		writeGroup("plainParent", null);
		Files.createDirectories(root.resolve("plainParent").resolve("plain"));
		final String[] paths = {"group", "parent", "plainParent"};
		// NB: with caching, the old state may be cached
		for (final String path : paths) {
			dialect.groupExists(N5DirectoryPath.of(path));
			dialect.getAttributes(N5DirectoryPath.of(path));
		}
		final DatasetAttributes attributes = n5.getConvertedDatasetAttributes(
				new DatasetAttributes(new long[]{30, 40}, new int[]{3, 4}, DataType.INT16));

		final Map<String, String> before = snapshot();
		for (final String path : new String[]{"parent", "plainParent"})
			assertIOError(path, () -> dialect.createDataset(N5DirectoryPath.of(path), attributes));
		assertEquals(before, snapshot());

		dialect.createDataset(N5DirectoryPath.of("group"), attributes);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final ContainerDialect d : new ContainerDialect[]{dialect, uncached()}) {
				final N5DirectoryPath group = N5DirectoryPath.of("group");
				assertTrue(d.datasetExists(group));
				assertFalse(d.groupExists(group));
				assertArrayEquals(new long[]{30, 40}, d.getDatasetAttributes(group).getDimensions());
				assertEquals((Integer)1, d.getAttribute(group, "a", Integer.class));
				for (final String path : new String[]{"parent", "plainParent"}) {
					assertTrue(path, d.groupExists(N5DirectoryPath.of(path)));
					assertFalse(path, d.datasetExists(N5DirectoryPath.of(path)));
				}
			}
		}
		assertFalse(Files.exists(root.resolve("group").resolve(ZGROUP_FILE)));
	}

	/**
	 * The root group, which the writer creates with the container, has no
	 * children, so it becomes a dataset. The version can still be read.
	 */
	@Test
	public void testCreateDatasetAtRoot() throws IOException {

		final N5DirectoryPath rootPath = N5DirectoryPath.of("");
		// NB: with caching, the old state may be cached
		assertTrue(dialect.groupExists(rootPath));
		dialect.createDataset(rootPath, n5.getConvertedDatasetAttributes(
				new DatasetAttributes(new long[]{30, 40}, new int[]{3, 4}, DataType.INT16)));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final ContainerDialect d : new ContainerDialect[]{dialect, uncached()}) {
				assertTrue(d.datasetExists(rootPath));
				assertFalse(d.groupExists(rootPath));
				assertArrayEquals(new long[]{30, 40}, d.getDatasetAttributes(rootPath).getDimensions());
			}
		}
		assertEquals(ZarrVersion.ZARR_2_VERSION, n5.getVersion());
		assertEquals(ZarrVersion.ZARR_2_VERSION, createWriter(root, false).getVersion());
		assertFalse(Files.exists(root.resolve(ZGROUP_FILE)));
	}

	/**
	 * A dataset cannot be a group, or have children, so creating a group at,
	 * or underneath, a dataset is an IO error, and nothing is written.
	 */
	@Test
	public void testCreateGroupOfDataset() throws IOException {

		writeFile("dataset", ZARRAY_FILE, zarray());
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : new String[]{"dataset", "dataset/child", "dataset/child/deeper"})
				assertIOError(path, () -> dialect.createGroup(N5DirectoryPath.of(path)));
			assertTrue(dialect.datasetExists(N5DirectoryPath.of("dataset")));
		}
		assertEquals(zarray(), readFile("dataset", ZARRAY_FILE));
		assertFalse(Files.exists(root.resolve("dataset").resolve(ZGROUP_FILE)));
		assertFalse(Files.exists(root.resolve("dataset").resolve("child")));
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
}
