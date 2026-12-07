package org.janelia.saalfeldlab.n5.zarr.v3;

import static org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3KeyValueReader.ZARR_KEY;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.StringJoiner;
import org.janelia.saalfeldlab.n5.AbstractContainerDialectTest;
import org.janelia.saalfeldlab.n5.ContainerDialect;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.FileSystemKeyValueRoot;
import org.janelia.saalfeldlab.n5.GsonN5Writer;
import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.janelia.saalfeldlab.n5.RawCompression;
import org.janelia.saalfeldlab.n5.zarr.DType;
import org.janelia.saalfeldlab.n5.zarr.ZarrDatasetAttributes;
import org.junit.Test;
import java.util.Map;
import org.janelia.saalfeldlab.n5.zarr.ZarrVersion;

/**
 * Tests the {@link ContainerDialect} contract for {@link ZarrV3Dialect} on the
 * file system, with and without metadata caching.
 * <p>
 * Every read is done twice, so that with caching the second read checks
 * what (if anything) the first read cached.
 */
public class ZarrV3DialectTest extends AbstractContainerDialectTest {

	@Override
	protected GsonN5Writer createWriter(final Path root, final boolean cacheMeta) {

		return new ZarrV3KeyValueWriter(new FileSystemKeyValueRoot(root.toString()), new GsonBuilder(), cacheMeta);
	}

	@Override
	protected void writeGroup(final String path, final String attributes) throws IOException {

		writeFile(path, ZARR_KEY, attributes == null ? GROUP : withAttributes(GROUP, attributes));
	}

	@Override
	protected void writeDataset(final String path, final String attributes) throws IOException {

		writeFile(path, ZARR_KEY, attributes == null ? zarrJson() : withAttributes(zarrJson(), attributes));
	}

	@Override
	protected void writeUnreadableAttributes(final String path) throws IOException {

		Files.createDirectories(root.resolve(path).resolve(ZARR_KEY));
	}

	/**
	 * A zarr.json that cannot be parsed as json (including an empty file), or
	 * is json but not an object, or whose "attributes" are not an object.
	 */
	@Override
	protected List<String> writeMalformedNodes(final String prefix) throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"},
				{"attributesArray", withAttributes(GROUP, "[1,2]")},
				{"attributesPrimitive", withAttributes(GROUP, "42")},
				{"attributesNull", withAttributes(GROUP, "null")}};
		final List<String> paths = new ArrayList<>();
		for (final String[] c : malformed) {
			writeFile(prefix + c[0], ZARR_KEY, c[1]);
			paths.add(prefix + c[0]);
		}
		return paths;
	}

	/**
	 * A directory without zarr.json.
	 */
	@Override
	protected List<String> writeNonNodeDirectories() throws IOException {

		Files.createDirectories(root.resolve("nonNodePlain"));
		return Collections.singletonList("nonNodePlain");
	}

	private void writeFile(final String group, final String filename, final String content) throws IOException {

		Files.createDirectories(root.resolve(group));
		Files.write(root.resolve(group).resolve(filename), content.getBytes(StandardCharsets.UTF_8));
	}

	private String readFile(final String group, final String filename) throws IOException {

		return new String(Files.readAllBytes(root.resolve(group).resolve(filename)), StandardCharsets.UTF_8);
	}

	private JsonObject readJson(final String group) throws IOException {

		return json(readFile(group, ZARR_KEY));
	}

	private static final String GROUP = "{\"zarr_format\":3,\"node_type\":\"group\"}";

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
	 * setAttributes modifies the "attributes" member of zarr.json, and keeps
	 * everything else. Attribute names that are zarr.json keys (like "shape")
	 * are ordinary attributes.
	 */
	@Test
	public void testSetAttributesKeepsMetadata() throws IOException {

		writeFile("group", ZARR_KEY, GROUP);
		writeFile("array", ZARR_KEY, withAttributes(zarrJson(), "{\"a\":1}"));
		for (final String p : new String[]{"group", "array"}) {
			dialect.getAttributes(N5DirectoryPath.of(p)); // prime the cache
			dialect.setAttributes(N5DirectoryPath.of(p), Collections.singletonMap("shape", "user"));
		}
		assertEquals(json(withAttributes(GROUP, "{\"shape\":\"user\"}")), readJson("group"));
		assertEquals(json(withAttributes(zarrJson(), "{\"a\":1,\"shape\":\"user\"}")), readJson("array"));
	}

	/**
	 * removeAttribute modifies the "attributes" member of zarr.json, and keeps
	 * everything else: Empty "attributes" are removed, and zarr.json keys
	 * (like "shape") are not attributes. Removing "/" removes the "attributes"
	 * member.
	 */
	@Test
	public void testRemoveAttributeKeepsMetadata() throws IOException {

		writeFile("array", ZARR_KEY, withAttributes(zarrJson(), "{\"a\":1}"));
		dialect.getAttributes(N5DirectoryPath.of("array")); // prime the cache
		assertTrue(dialect.removeAttribute(N5DirectoryPath.of("array"), "a"));
		assertEquals(json(zarrJson()), readJson("array"));
		assertArrayEquals(new long[]{10, 20}, dialect.getDatasetAttributes(N5DirectoryPath.of("array")).getDimensions());

		final String group = withAttributes(GROUP, "{\"a\":1}");
		writeFile("group", ZARR_KEY, group);
		for (final String attributePath : new String[]{"shape", "zarr_format", "node_type"}) {
			assertFalse(attributePath, dialect.removeAttribute(N5DirectoryPath.of("group"), attributePath));
			assertNull(attributePath, dialect.removeAttribute(N5DirectoryPath.of("group"), attributePath, Object.class));
		}
		assertEquals(group, readFile("group", ZARR_KEY));

		assertTrue(dialect.removeAttribute(N5DirectoryPath.of("group"), "/"));
		assertEquals(json(GROUP), readJson("group"));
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
		assertEquals(ZarrVersion.ZARR_3_VERSION, n5.getVersion());
		assertEquals(ZarrVersion.ZARR_3_VERSION, createWriter(root, false).getVersion());
	}

	/**
	 * A dataset cannot be a group, or have children, so creating a group at,
	 * or underneath, a dataset is an IO error, and nothing is written.
	 */
	@Test
	public void testCreateGroupOfDataset() throws IOException {

		final String dataset = zarrJson();
		writeFile("dataset", ZARR_KEY, dataset);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : new String[]{"dataset", "dataset/child", "dataset/child/deeper"})
				assertIOError(path, () -> dialect.createGroup(N5DirectoryPath.of(path)));
			assertTrue(dialect.datasetExists(N5DirectoryPath.of("dataset")));
		}
		assertEquals(dataset, readFile("dataset", ZARR_KEY));
		assertFalse(Files.exists(root.resolve("dataset").resolve("child")));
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
}
