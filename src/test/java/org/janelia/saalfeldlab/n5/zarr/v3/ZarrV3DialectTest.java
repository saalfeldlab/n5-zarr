package org.janelia.saalfeldlab.n5.zarr.v3;

import static org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3KeyValueReader.ZARR_KEY;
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
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.StringJoiner;
import org.janelia.saalfeldlab.n5.ContainerDialect;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.FileSystemKeyValueRoot;
import org.janelia.saalfeldlab.n5.N5Exception.N5ClassCastException;
import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.janelia.saalfeldlab.n5.RawCompression;
import org.janelia.saalfeldlab.n5.zarr.DType;
import org.janelia.saalfeldlab.n5.zarr.ZarrDatasetAttributes;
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
 * Tests the {@link ContainerDialect} contract for {@link ZarrV3Dialect} on the
 * file system, with and without metadata caching.
 * <p>
 * Every read is done twice, so that with caching the second read checks
 * what (if anything) the first read cached.
 */
@RunWith(Parameterized.class)
public class ZarrV3DialectTest {

	@Parameters(name = "cacheMeta={0}")
	public static Collection<Object[]> parameters() {

		return Arrays.asList(new Object[][]{{false}, {true}});
	}

	@Parameter
	public boolean cacheMeta;

	@Rule
	public final TemporaryFolder tmp = new TemporaryFolder();

	private Path root;

	private ZarrV3KeyValueWriter n5;

	private ContainerDialect dialect;

	@Before
	public void setUp() throws IOException {

		root = tmp.getRoot().toPath();
		n5 = new ZarrV3KeyValueWriter(new FileSystemKeyValueRoot(root.toString()), new GsonBuilder(), cacheMeta);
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

	private static final String BYTES = "{\"name\":\"bytes\",\"configuration\":{\"endian\":\"little\"}}";

	private static final String[][] VALID_ZARR_JSON = {
			{"zarr_format", "3"},
			{"node_type", "\"array\""},
			{"shape", "[20,10]"},
			{"chunk_grid", "{\"name\":\"regular\",\"configuration\":{\"chunk_shape\":[4,5]}}"},
			{"chunk_key_encoding", "{\"name\":\"default\",\"configuration\":{\"separator\":\"/\"}}"},
			{"data_type", "\"uint8\""},
			{"fill_value", "0"},
			{"dimension_names", "[\"y\",\"x\"]"},
			{"codecs", "[" + BYTES + "]"}};

	/**
	 * A valid array zarr.json, with {@code key} set to the json
	 * {@code value}, or removed if {@code value} is {@code null}.
	 */
	private static String zarrJson(final String key, final String value) {

		final StringJoiner json = new StringJoiner(",", "{", "}");
		for (final String[] field : VALID_ZARR_JSON) {
			if (!field[0].equals(key))
				json.add("\"" + field[0] + "\":" + field[1]);
			else if (value != null)
				json.add("\"" + key + "\":" + value);
		}
		return json.toString();
	}

	private static String zarrJson() {

		return zarrJson("", null);
	}

	private static void assertIOError(final String message, final org.junit.function.ThrowingRunnable runnable) {

		final N5IOException e = assertThrows(message, N5IOException.class, runnable);
		assertFalse(message + ": expected an IO error, not a missing key: " + e, e instanceof N5NoSuchKeyException);
	}

	@Test
	public void testGetDatasetAttributes() throws IOException {

		writeFile("array", ZARR_KEY, zarrJson());
		writeFile("gzip", ZARR_KEY, zarrJson("codecs", "[" + BYTES + ",{\"name\":\"gzip\",\"configuration\":{\"level\":5}}]"));
		// optional keys
		writeFile("noDimensionNames", ZARR_KEY, zarrJson("dimension_names", null));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : new String[]{"array", "gzip", "noDimensionNames"}) {
				final DatasetAttributes attributes = dialect.getDatasetAttributes(N5DirectoryPath.of(path));
				// C order: shape and chunk shape are reversed
				assertArrayEquals(path, new long[]{10, 20}, attributes.getDimensions());
				assertArrayEquals(path, new int[]{5, 4}, attributes.getBlockSize());
				assertEquals(path, DataType.UINT8, attributes.getDataType());
				assertEquals(path, path.equals("gzip") ? 1 : 0, attributes.getDataCodecInfos().length);
			}
		}
	}

	/**
	 * Adds an "attributes" member to a zarr.json.
	 *
	 * @param zarrJson
	 * 		the contents of a zarr.json without an "attributes" member (e.g.,
	 * 		{@code GROUP} or {@code zarrJson()})
	 * @param attributes
	 * 		the json value of the "attributes" member (e.g., {@code "{\"a\":1}"})
	 *
	 * @return {@code zarrJson} with the "attributes" member inserted
	 */
	private static String withAttributes(final String zarrJson, final String attributes) {

		return zarrJson.replaceFirst("}$", ",\"attributes\":" + attributes + "}");
	}

	private static JsonObject json(final String json) {

		return JsonParser.parseString(json).getAsJsonObject();
	}

	/**
	 * setAttributes modifies the "attributes" member of zarr.json, and keeps
	 * everything else.
	 */
	@Test
	public void testSetAttributes() throws IOException {

		final Map<String, Object> attributes = new HashMap<>();
		attributes.put("b/e", 4);
		attributes.put("d", "x");
		attributes.put("f/g", true);
		attributes.put("shape", "user");
		writeFile("group", ZARR_KEY, withAttributes(GROUP, "{\"a\":1,\"b\":{\"c\":2},\"d\":3}"));
		writeFile("noattrs", ZARR_KEY, GROUP);
		writeFile("array", ZARR_KEY, withAttributes(zarrJson(), "{\"a\":1}"));
		for (final String p : new String[]{"group", "noattrs", "array"})
			dialect.getAttributes(N5DirectoryPath.of(p)); // prime the cache
		dialect.setAttributes(N5DirectoryPath.of("group"), attributes);
		dialect.setAttributes(N5DirectoryPath.of("noattrs"), Collections.singletonMap("a", 1));
		dialect.setAttributes(N5DirectoryPath.of("array"), attributes);
		final JsonObject expectedGroup = json("{\"a\":1,\"b\":{\"c\":2,\"e\":4},\"d\":\"x\",\"f\":{\"g\":true},\"shape\":\"user\"}");
		final JsonObject expectedArray = json("{\"a\":1,\"b\":{\"e\":4},\"d\":\"x\",\"f\":{\"g\":true},\"shape\":\"user\"}");
		assertEquals(json(withAttributes(GROUP, expectedGroup.toString())), readJson("group"));
		assertEquals(json(withAttributes(GROUP, "{\"a\":1}")), readJson("noattrs"));
		assertEquals(json(withAttributes(zarrJson(), expectedArray.toString())), readJson("array"));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			assertEquals(expectedGroup, dialect.getAttributes(N5DirectoryPath.of("group")));
			assertEquals(json("{\"a\":1}"), dialect.getAttributes(N5DirectoryPath.of("noattrs")));
			assertEquals(expectedArray, dialect.getAttributes(N5DirectoryPath.of("array")));
			assertArrayEquals(new long[]{10, 20}, dialect.getDatasetAttributes(N5DirectoryPath.of("array")).getDimensions());
		}
	}

	/**
	 * Attribute path "/" replaces all attributes (the "attributes" member of
	 * zarr.json), and keeps everything else.
	 */
	@Test
	public void testSetAttributesReplaceAll() throws IOException {

		writeFile("group", ZARR_KEY, withAttributes(GROUP, "{\"a\":1}"));
		writeFile("array", ZARR_KEY, withAttributes(zarrJson(), "{\"a\":1}"));
		for (final String p : new String[]{"group", "array"}) {
			dialect.getAttributes(N5DirectoryPath.of(p)); // prime the cache
			dialect.setAttributes(N5DirectoryPath.of(p), Collections.singletonMap("/", json("{\"b\":2}")));
			// NB: run twice: second iteration may use what the first iteration cached
			for (int i = 0; i < 2; i++)
				assertEquals(p, json("{\"b\":2}"), dialect.getAttributes(N5DirectoryPath.of(p)));
		}
		assertEquals(json(withAttributes(GROUP, "{\"b\":2}")), readJson("group"));
		assertEquals(json(withAttributes(zarrJson(), "{\"b\":2}")), readJson("array"));
	}

	/**
	 * A {@code null} or empty map changes nothing.
	 */
	@Test
	public void testSetAttributesEmpty() throws IOException {

		writeFile("group", ZARR_KEY, GROUP);
		writeFile("array", ZARR_KEY, zarrJson());
		for (final String path : new String[]{"group", "array"}) {
			dialect.setAttributes(N5DirectoryPath.of(path), null);
			dialect.setAttributes(N5DirectoryPath.of(path), Collections.emptyMap());
		}
		assertEquals(GROUP, readFile("group", ZARR_KEY));
		assertEquals(zarrJson(), readFile("array", ZARR_KEY));
	}

	/**
	 * Setting attributes of a path that is not a group or dataset is an IO
	 * error (also for a {@code null} or empty map), and creates nothing.
	 */
	@Test
	public void testSetAttributesOfNonNode() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("plain"));
		final java.util.List<Map<String, ?>> maps = Arrays.asList(Collections.singletonMap("a", 1), Collections.emptyMap(), null);
		for (final String path : new String[]{"missing", "missing/deeper", "afile", "afile/deeper", "plain"})
			for (final Map<String, ?> map : maps)
				assertIOError(path, () -> dialect.setAttributes(N5DirectoryPath.of(path), map));
		assertFalse(Files.exists(root.resolve("missing")));
		assertEquals(3, Files.size(root.resolve("afile")));
		assertFalse(Files.exists(root.resolve("plain").resolve(ZARR_KEY)));
	}

	/**
	 * A zarr.json that cannot be read is an IO error.
	 */
	@Test
	public void testSetAttributesUnreadable() throws IOException {

		Files.createDirectories(root.resolve("zarrJsonIsDir").resolve(ZARR_KEY));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError("zarrJsonIsDir", () -> dialect.setAttributes(N5DirectoryPath.of("zarrJsonIsDir"), Collections.singletonMap("a", 1)));
	}

	/**
	 * A zarr.json that cannot be parsed as json (including an empty file), or
	 * is json but not an object, or whose "attributes" are not an object, is a
	 * parse error, and is not overwritten.
	 */
	@Test
	public void testSetAttributesMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"},
				{"attributesArray", withAttributes(GROUP, "[1,2]")},
				{"attributesPrimitive", withAttributes(GROUP, "42")},
				{"attributesNull", withAttributes(GROUP, "null")}};
		for (final String[] c : malformed)
			writeFile(c[0], ZARR_KEY, c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.setAttributes(N5DirectoryPath.of(c[0]), Collections.singletonMap("a", 1)));
		for (final String[] c : malformed)
			assertEquals(c[0], c[1], readFile(c[0], ZARR_KEY));
	}

	/**
	 * Setting attributes such that they would no longer be a json object
	 * throws {@code IllegalArgumentException}, and writes nothing.
	 */
	@Test
	public void testSetAttributesNonObjectRoot() throws IOException {

		final String content = withAttributes(GROUP, "{\"a\":1}");
		writeFile("group", ZARR_KEY, content);
		final Object[][] cases = {
				{"/", 42},
				{"/", null},
				{"/", new int[]{1, 2}},
				{"", 42},
				{"[0]", 42}};
		for (final Object[] c : cases) {
			final String message = c[0] + " -> " + c[1];
			assertThrows(message, IllegalArgumentException.class,
					() -> dialect.setAttributes(N5DirectoryPath.of("group"), Collections.singletonMap((String)c[0], c[1])));
			assertEquals(message, content, readFile("group", ZARR_KEY));
			assertEquals(message, json("{\"a\":1}"), dialect.getAttributes(N5DirectoryPath.of("group")));
		}
	}

	/**
	 * Removes a top-level attribute, a nested attribute, an array element
	 * (later elements shift), an attribute whose name needs escaping, and an
	 * attribute addressed with "..", from the "attributes" member of
	 * zarr.json. Everything else is kept. Removing a missing attribute
	 * returns {@code false} and changes nothing.
	 */
	@Test
	public void testRemoveAttribute() throws IOException {

		final String content = "{\"a\":1,\"b\":{\"c\":2,\"d\":3},\"e\":[1,2,3],\"f/g\":4,\"h\":5}";
		final String[][] cases = {
				// attribute path, expected attributes after removal
				{"a", "{\"b\":{\"c\":2,\"d\":3},\"e\":[1,2,3],\"f/g\":4,\"h\":5}"},
				{"b/c", "{\"a\":1,\"b\":{\"d\":3},\"e\":[1,2,3],\"f/g\":4,\"h\":5}"},
				{"e[1]", "{\"a\":1,\"b\":{\"c\":2,\"d\":3},\"e\":[1,3],\"f/g\":4,\"h\":5}"},
				{"f\\/g", "{\"a\":1,\"b\":{\"c\":2,\"d\":3},\"e\":[1,2,3],\"h\":5}"},
				{"b/../h", "{\"a\":1,\"b\":{\"c\":2,\"d\":3},\"e\":[1,2,3],\"f/g\":4}"}};
		for (int k = 0; k < cases.length; k++) {
			final String group = "group" + k;
			final String[] c = cases[k];
			writeFile(group, ZARR_KEY, withAttributes(GROUP, content));
			dialect.getAttributes(N5DirectoryPath.of(group)); // prime the cache
			assertTrue(c[0], dialect.removeAttribute(N5DirectoryPath.of(group), c[0]));
			assertEquals(c[0], json(withAttributes(GROUP, c[1])), readJson(group));
			// NB: run twice: second iteration may use what the first iteration cached
			for (int i = 0; i < 2; i++)
				assertEquals(c[0], json(c[1]), dialect.getAttributes(N5DirectoryPath.of(group)));
		}
		writeFile("array", ZARR_KEY, withAttributes(zarrJson(), "{\"a\":1}"));
		assertTrue(dialect.removeAttribute(N5DirectoryPath.of("array"), "a"));
		assertEquals(json(zarrJson()), readJson("array")); // NB: empty "attributes" are removed
		assertArrayEquals(new long[]{10, 20}, dialect.getDatasetAttributes(N5DirectoryPath.of("array")).getDimensions());

		final String missing = withAttributes(GROUP, content);
		writeFile("missing", ZARR_KEY, missing);
		for (final String attributePath : new String[]{"x", "a/x", "b/x", "e[3]", "e/x", "shape", "zarr_format"}) {
			assertFalse(attributePath, dialect.removeAttribute(N5DirectoryPath.of("missing"), attributePath));
			assertNull(attributePath, dialect.removeAttribute(N5DirectoryPath.of("missing"), attributePath, Object.class));
		}
		assertEquals(missing, readFile("missing", ZARR_KEY));
	}

	/**
	 * Removing a typed attribute returns it. An attribute that cannot be read
	 * as the requested type throws {@code N5ClassCastException}, and is not
	 * removed.
	 */
	@Test
	public void testRemoveAttributeTyped() throws IOException {

		final String content = withAttributes(GROUP, "{\"a\":1,\"b\":\"x\"}");
		writeFile("group", ZARR_KEY, content);
		final N5DirectoryPath group = N5DirectoryPath.of("group");
		dialect.getAttributes(group); // prime the cache
		assertThrows(N5ClassCastException.class, () -> dialect.removeAttribute(group, "b", Integer.class));
		assertThrows(N5ClassCastException.class, () -> dialect.removeAttribute(group, "a", int[].class));
		assertEquals(content, readFile("group", ZARR_KEY));
		assertEquals(Integer.valueOf(1), dialect.removeAttribute(group, "a", Integer.class));
		assertEquals(json(withAttributes(GROUP, "{\"b\":\"x\"}")), readJson("group"));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertEquals(json("{\"b\":\"x\"}"), dialect.getAttributes(group));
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
			writeFile(group, ZARR_KEY, withAttributes(GROUP, "{\"a\":null,\"b\":1}"));
			dialect.getAttributes(N5DirectoryPath.of(group)); // prime the cache
			if (type == null)
				assertTrue(dialect.removeAttribute(N5DirectoryPath.of(group), "a"));
			else
				assertEquals(group, type == JsonElement.class || type == JsonNull.class ? JsonNull.INSTANCE : null,
						dialect.removeAttribute(N5DirectoryPath.of(group), "a", type));
			assertEquals(group, json(withAttributes(GROUP, "{\"b\":1}")), readJson(group));
		}
	}

	/**
	 * Attribute path "/" (or anything that normalizes to it) removes all
	 * attributes (the "attributes" member of zarr.json), and keeps everything
	 * else. The typed variant returns the removed attributes.
	 */
	@Test
	public void testRemoveAttributeRoot() throws IOException {

		final String content = "{\"a\":1,\"b\":{\"c\":2}}";
		for (final String attributePath : new String[]{"/", "", "a/.."}) {
			for (final boolean typed : new boolean[]{false, true}) {
				final String group = "group" + attributePath.replaceAll("[/.]", "_") + typed;
				final String message = "\"" + attributePath + "\" typed=" + typed;
				writeFile(group, ZARR_KEY, withAttributes(GROUP, content));
				dialect.getAttributes(N5DirectoryPath.of(group)); // prime the cache
				if (typed) {
					final Map<?, ?> removed = dialect.removeAttribute(N5DirectoryPath.of(group), attributePath, Map.class);
					assertEquals(message, json(content), new GsonBuilder().create().toJsonTree(removed));
				} else
					assertTrue(message, dialect.removeAttribute(N5DirectoryPath.of(group), attributePath));
				assertEquals(message, json(GROUP), readJson(group));
				// NB: run twice: second iteration may use what the first iteration cached
				for (int i = 0; i < 2; i++)
					assertEquals(message, new JsonObject(), dialect.getAttributes(N5DirectoryPath.of(group)));
			}
		}
	}

	/**
	 * Removing from a path that is not a group or dataset, or has no
	 * attributes, removes nothing, and creates or changes nothing.
	 */
	@Test
	public void testRemoveAttributeOfNonNode() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("plain"));
		writeFile("noattrs", ZARR_KEY, GROUP);
		writeFile("emptyattrs", ZARR_KEY, withAttributes(GROUP, "{}"));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : new String[]{"missing", "missing/deeper", "afile", "afile/deeper", "plain", "noattrs", "emptyattrs"}) {
				for (final String attributePath : new String[]{"a", "/"}) {
					assertFalse(path, dialect.removeAttribute(N5DirectoryPath.of(path), attributePath));
					assertNull(path, dialect.removeAttribute(N5DirectoryPath.of(path), attributePath, Object.class));
				}
			}
		}
		assertFalse(Files.exists(root.resolve("missing")));
		assertEquals(3, Files.size(root.resolve("afile")));
		assertFalse(Files.exists(root.resolve("plain").resolve(ZARR_KEY)));
		assertEquals(GROUP, readFile("noattrs", ZARR_KEY));
		assertEquals(withAttributes(GROUP, "{}"), readFile("emptyattrs", ZARR_KEY));
	}

	/**
	 * A zarr.json that cannot be read is an IO error.
	 */
	@Test
	public void testRemoveAttributeUnreadable() throws IOException {

		Files.createDirectories(root.resolve("zarrJsonIsDir").resolve(ZARR_KEY));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String attributePath : new String[]{"a", "/"}) {
				assertIOError(attributePath, () -> dialect.removeAttribute(N5DirectoryPath.of("zarrJsonIsDir"), attributePath));
				assertIOError(attributePath, () -> dialect.removeAttribute(N5DirectoryPath.of("zarrJsonIsDir"), attributePath, Object.class));
			}
		}
	}

	/**
	 * A zarr.json that cannot be parsed as json (including an empty file), or
	 * is json but not an object, or whose "attributes" are not an object, is a
	 * parse error, and is not overwritten (also not when removing "/").
	 */
	@Test
	public void testRemoveAttributeMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"},
				{"attributesArray", withAttributes(GROUP, "[1,2]")},
				{"attributesPrimitive", withAttributes(GROUP, "42")},
				{"attributesNull", withAttributes(GROUP, "null")}};
		for (final String[] c : malformed)
			writeFile(c[0], ZARR_KEY, c[1]);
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
		for (final String[] c : malformed)
			assertEquals(c[0], c[1], readFile(c[0], ZARR_KEY));
	}

	/**
	 * Creating a group creates it and all missing parent groups. An existing
	 * group is not changed. A dataset cannot be a group, or have children, so
	 * creating a group at, or underneath, a dataset is an IO error, and
	 * nothing is written.
	 */
	@Test
	public void testCreateGroup() throws IOException {

		final String group = "{\"zarr_format\":3,\"node_type\":\"group\",\"attributes\":{\"a\":1}}";
		writeFile("group", ZARR_KEY, group);
		final String dataset = zarrJson();
		writeFile("dataset", ZARR_KEY, dataset);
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
		assertEquals(group, readFile("group", ZARR_KEY));
		assertEquals(dataset, readFile("dataset", ZARR_KEY));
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
	 * Creating a group at, or underneath, a path with a malformed zarr.json
	 * throws N5JsonParseException, and nothing is written.
	 */
	@Test
	public void testCreateGroupMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"format2", "{\"zarr_format\":2,\"node_type\":\"group\"}"},
				{"nodeTypeUnknown", "{\"zarr_format\":3,\"node_type\":\"nope\"}"},
				{"arrayShapeMissing", zarrJson("shape", null)}};
		for (final String[] c : malformed)
			writeFile(c[0], ZARR_KEY, c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				for (final String path : new String[]{c[0], c[0] + "/child"})
					assertThrows(path, N5JsonParseException.class, () -> dialect.createGroup(N5DirectoryPath.of(path)));
		for (final String[] c : malformed) {
			assertEquals(c[0], c[1], readFile(c[0], ZARR_KEY));
			assertFalse(c[0], Files.exists(root.resolve(c[0]).resolve("child")));
		}
	}

	private String readFile(final String group, final String filename) throws IOException {

		return new String(Files.readAllBytes(root.resolve(group).resolve(filename)), StandardCharsets.UTF_8);
	}

	/**
	 * setDatasetAttributes with the attributes of the dataset (normalizing),
	 * and then with {@code withDimensions}, changes only "shape" in zarr.json.
	 * Everything else, in particular non-default chunk key encoding, data
	 * type, fill value, dimension names, codecs, and the user attributes, is
	 * kept.
	 */
	@Test
	public void testSetDatasetAttributesWithDimensions() throws IOException {

		final String nonDefault = zarrJson()
				.replace("{\"name\":\"default\",\"configuration\":{\"separator\":\"/\"}}", "{\"name\":\"v2\",\"configuration\":{\"separator\":\".\"}}")
				.replace("\"uint8\"", "\"int16\"")
				.replace("\"fill_value\":0", "\"fill_value\":7")
				.replace("[" + BYTES + "]", "[{\"name\":\"transpose\",\"configuration\":{\"order\":[1,0]}},"
						+ "{\"name\":\"bytes\",\"configuration\":{\"endian\":\"big\"}},"
						+ "{\"name\":\"gzip\",\"configuration\":{\"level\":5}}]")
				.replaceFirst("}$", ",\"attributes\":{\"a\":1}}");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			// NB: a separate dataset per iteration, because the cache skips unchanged writes
			final String p = "dataset" + i;
			writeFile(p, ZARR_KEY, nonDefault);
			final N5DirectoryPath path = N5DirectoryPath.of(p);

			dialect.setDatasetAttributes(path, dialect.getDatasetAttributes(path));
			final JsonObject normalized = readJson(p);
			assertEquals(JsonParser.parseString("[20,10]"), normalized.get("shape"));
			assertEquals(JsonParser.parseString("{\"a\":1}"), normalized.get("attributes"));
			assertEquals("v2", normalized.getAsJsonObject("chunk_key_encoding").get("name").getAsString());
			assertEquals("int16", normalized.get("data_type").getAsString());
			assertEquals(7, normalized.get("fill_value").getAsInt());
			assertEquals(JsonParser.parseString("[\"y\",\"x\"]"), normalized.get("dimension_names"));
			assertEquals(normalized.toString(), 3, normalized.getAsJsonArray("codecs").size());

			final DatasetAttributes resized = dialect.getDatasetAttributes(path).withDimensions(new long[]{30, 40});
			dialect.setDatasetAttributes(path, resized);
			final JsonObject json = readJson(p);
			assertEquals(JsonParser.parseString("[40,30]"), json.remove("shape")); // C order
			normalized.remove("shape");
			assertEquals(normalized, json);
			assertArrayEquals(new long[]{30, 40}, dialect.getDatasetAttributes(path).getDimensions());
		}
	}

	private JsonObject readJson(final String group) throws IOException {

		return JsonParser.parseString(new String(Files.readAllBytes(root.resolve(group).resolve(ZARR_KEY)), StandardCharsets.UTF_8)).getAsJsonObject();
	}

	/**
	 * createDataset and setDatasetAttributes require ZarrV3DatasetAttributes,
	 * and throw IllegalArgumentException (writing nothing) for a plain
	 * DatasetAttributes, or the DatasetAttributes of another format.
	 */
	@Test
	public void testDatasetAttributesWrongType() throws IOException {

		writeFile("dataset", ZARR_KEY, zarrJson());
		final byte[] zarrJson = Files.readAllBytes(root.resolve("dataset").resolve(ZARR_KEY));
		final DatasetAttributes[] wrongTypes = {
				new DatasetAttributes(new long[]{30, 40}, new int[]{3, 4}, DataType.INT16),
				new ZarrDatasetAttributes(new long[]{30, 40}, new int[]{3, 4}, new DType(DataType.INT16), new RawCompression(), true, "0")};
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final DatasetAttributes attributes : wrongTypes) {
				final String msg = attributes.getClass().getSimpleName();
				assertThrows(msg, IllegalArgumentException.class, () -> dialect.createDataset(N5DirectoryPath.of("new/dataset"), attributes));
				assertFalse(msg, Files.exists(root.resolve("new")));
				assertThrows(msg, IllegalArgumentException.class, () -> dialect.createDataset(N5DirectoryPath.of("dataset"), attributes));
				assertThrows(msg, IllegalArgumentException.class, () -> dialect.setDatasetAttributes(N5DirectoryPath.of("dataset"), attributes));
				assertArrayEquals(msg, zarrJson, Files.readAllBytes(root.resolve("dataset").resolve(ZARR_KEY)));
				assertArrayEquals(msg, new long[]{10, 20}, dialect.getDatasetAttributes(N5DirectoryPath.of("dataset")).getDimensions());
			}
		}
	}

	/**
	 * createDataset on an existing dataset replaces the mandatory dataset
	 * attributes, and keeps the user attributes.
	 */
	@Test
	public void testCreateDatasetKeepsAttributes() throws IOException {

		final DatasetAttributes attributes = n5.getConvertedDatasetAttributes(
				new DatasetAttributes(new long[]{30, 40}, new int[]{3, 4}, DataType.INT16));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			// NB: a separate dataset per iteration, because the cache skips unchanged writes
			final String p = "dataset" + i;
			writeFile(p, ZARR_KEY, zarrJson().replaceFirst("}$", ",\"attributes\":{\"a\":1}}"));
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
	 * A path that is not a dataset (it does not exist, is a regular file, a
	 * directory without zarr.json, or a group) returns {@code null}.
	 */
	@Test
	public void testGetDatasetAttributesOfNonDataset() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("nometadata"));
		writeFile("group", ZARR_KEY, GROUP);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"missing", "afile", "afile/deeper", "nometadata", "group"})
				assertNull(path, dialect.getDatasetAttributes(N5DirectoryPath.of(path)));
	}

	/**
	 * A zarr.json that cannot be read is an IO error.
	 */
	@Test
	public void testGetDatasetAttributesUnreadable() throws IOException {

		Files.createDirectories(root.resolve("zarrJsonIsDir").resolve(ZARR_KEY));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError("zarrJsonIsDir", () -> dialect.getDatasetAttributes(N5DirectoryPath.of("zarrJsonIsDir")));
	}

	/**
	 * A zarr.json that cannot be parsed as json, or is json but not an object,
	 * or is not a valid group or array, is a parse error. (A corrupt dataset
	 * is not reported as a missing one.)
	 */
	@Test
	public void testGetDatasetAttributesMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"},
				{"nodeTypeMissing", zarrJson("node_type", null)},
				{"nodeTypeUnknown", zarrJson("node_type", "\"nope\"")},
				{"formatMissing", zarrJson("zarr_format", null)},
				{"format2", zarrJson("zarr_format", "2")},
				{"shapeMissing", zarrJson("shape", null)},
				{"shapeNull", zarrJson("shape", "null")},
				{"shapeString", zarrJson("shape", "\"abc\"")},
				{"shapeNegative", zarrJson("shape", "[-20,10]")},
				{"rankMismatch", zarrJson("shape", "[20,10,5]")},
				{"chunkGridMissing", zarrJson("chunk_grid", null)},
				{"chunkGridUnknown", zarrJson("chunk_grid", "{\"name\":\"nope\",\"configuration\":{\"chunk_shape\":[4,5]}}")},
				{"chunkGridNoConfiguration", zarrJson("chunk_grid", "{\"name\":\"regular\"}")},
				{"chunkShapeZero", zarrJson("chunk_grid", "{\"name\":\"regular\",\"configuration\":{\"chunk_shape\":[0,5]}}")},
				{"chunkKeyEncodingMissing", zarrJson("chunk_key_encoding", null)},
				{"chunkKeyEncodingUnknown", zarrJson("chunk_key_encoding", "{\"name\":\"nope\"}")},
				{"dataTypeMissing", zarrJson("data_type", null)},
				{"dataTypeUnknown", zarrJson("data_type", "\"nope\"")},
				{"dataTypeObject", zarrJson("data_type", "{}")},
				{"fillValueMissing", zarrJson("fill_value", null)},
				{"dimensionNamesString", zarrJson("dimension_names", "\"x\"")},
				{"codecsMissing", zarrJson("codecs", null)},
				{"codecsEmpty", zarrJson("codecs", "[]")},
				{"codecsUnknown", zarrJson("codecs", "[" + BYTES + ",{\"name\":\"nope\"}]")},
				{"codecsOrder", zarrJson("codecs", "[{\"name\":\"gzip\",\"configuration\":{\"level\":5}}," + BYTES + "]")},
				{"codecsMissingConfiguration", zarrJson("codecs", "[" + BYTES + ",{\"name\":\"blosc\"}]")},
				{"codecsBadConfiguration", zarrJson("codecs", "[" + BYTES + ",{\"name\":\"gzip\",\"configuration\":{\"level\":\"x\"}}]")}};
		for (final String[] c : malformed)
			writeFile(c[0], ZARR_KEY, c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.getDatasetAttributes(N5DirectoryPath.of(c[0])));
	}

	private static final String GROUP = "{\"zarr_format\":3,\"node_type\":\"group\"}";

	/**
	 * A group has a zarr.json with node_type "group". A path that does not
	 * exist, is a regular file, a directory without zarr.json, or an array is
	 * not a group. (The array definition is not validated.)
	 */
	@Test
	public void testGroupExists() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("nometadata"));
		writeFile("group", ZARR_KEY, GROUP);
		writeFile("array", ZARR_KEY, zarrJson());
		writeFile("invalidArray", ZARR_KEY, zarrJson("shape", null));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			assertTrue(dialect.groupExists(N5DirectoryPath.of("group")));
			for (final String path : new String[]{"missing", "afile", "afile/deeper", "nometadata", "array", "invalidArray"})
				assertFalse(path, dialect.groupExists(N5DirectoryPath.of(path)));
		}
	}

	/**
	 * A zarr.json that cannot be read is an IO error.
	 */
	@Test
	public void testGroupExistsUnreadable() throws IOException {

		Files.createDirectories(root.resolve("zarrJsonIsDir").resolve(ZARR_KEY));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError("zarrJsonIsDir", () -> dialect.groupExists(N5DirectoryPath.of("zarrJsonIsDir")));
	}

	/**
	 * A zarr.json that cannot be parsed as json, or is json but not an object,
	 * or does not have "zarr_format": 3 and a known node_type, is a parse
	 * error. (A corrupt group is not reported as a missing one.)
	 */
	@Test
	public void testGroupExistsMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"},
				{"formatMissing", "{\"node_type\":\"group\"}"},
				{"format2", "{\"zarr_format\":2,\"node_type\":\"group\"}"},
				{"nodeTypeMissing", "{\"zarr_format\":3}"},
				{"nodeTypeUnknown", "{\"zarr_format\":3,\"node_type\":\"nope\"}"},
				{"nodeTypeObject", "{\"zarr_format\":3,\"node_type\":{}}"}};
		for (final String[] c : malformed)
			writeFile(c[0], ZARR_KEY, c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.groupExists(N5DirectoryPath.of(c[0])));
	}

	/**
	 * Lists the top-level members of "attributes" in zarr.json, with their
	 * inferred class.
	 */
	@Test
	public void testListAttributes() throws IOException {

		writeFile("group", ZARR_KEY, "{\"zarr_format\":3,\"node_type\":\"group\",\"attributes\":{\"a\":1,\"b\":\"x\",\"c\":[1.5]}}");
		final Map<String, Class<?>> expected = new HashMap<>();
		expected.put("a", long.class);
		expected.put("b", String.class);
		expected.put("c", double[].class);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertEquals(expected, dialect.listAttributes(N5DirectoryPath.of("group")));
	}

	/**
	 * A path that is not a group or dataset, or a group without "attributes",
	 * has no attributes: an empty map.
	 */
	@Test
	public void testListAttributesOfNonNode() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("nometadata"));
		writeFile("noattrs", ZARR_KEY, GROUP);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"missing", "afile", "afile/deeper", "nometadata", "noattrs"})
				assertEquals(path, Collections.emptyMap(), dialect.listAttributes(N5DirectoryPath.of(path)));
	}

	/**
	 * A zarr.json that cannot be read is an IO error.
	 */
	@Test
	public void testListAttributesUnreadable() throws IOException {

		Files.createDirectories(root.resolve("zarrJsonIsDir").resolve(ZARR_KEY));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError("zarrJsonIsDir", () -> dialect.listAttributes(N5DirectoryPath.of("zarrJsonIsDir")));
	}

	/**
	 * A zarr.json that cannot be parsed as json, or is json but not an object,
	 * or has "attributes" that are not an object, is a parse error.
	 */
	@Test
	public void testListAttributesMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"},
				{"attributesArray", "{\"zarr_format\":3,\"node_type\":\"group\",\"attributes\":[1,2]}"},
				{"attributesPrimitive", "{\"zarr_format\":3,\"node_type\":\"group\",\"attributes\":42}"}};
		for (final String[] c : malformed)
			writeFile(c[0], ZARR_KEY, c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.listAttributes(N5DirectoryPath.of(c[0])));
	}

	/**
	 * remove does not depend on the dialect: a directory that is not a group
	 * or dataset (no zarr.json) is removed too, with everything underneath it.
	 */
	@Test
	public void testRemovePlainDirectory() throws IOException {

		writeFile("plain/g", ZARR_KEY, GROUP);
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
