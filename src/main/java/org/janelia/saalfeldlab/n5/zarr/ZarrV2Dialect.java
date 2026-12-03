package org.janelia.saalfeldlab.n5.zarr;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonIOException;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.google.gson.JsonSyntaxException;
import com.google.gson.reflect.TypeToken;
import java.lang.reflect.Type;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.janelia.saalfeldlab.n5.Compression;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.GsonUtils;
import org.janelia.saalfeldlab.n5.N5Exception;
import org.janelia.saalfeldlab.n5.N5Exception.N5ClassCastException;
import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.janelia.saalfeldlab.n5.ContainerDialect;
import org.janelia.saalfeldlab.n5.N5Reader.Version;
import org.janelia.saalfeldlab.n5.N5URI;
import org.janelia.saalfeldlab.n5.RawCompression;
import org.janelia.saalfeldlab.n5.HierarchyStore;
import org.janelia.saalfeldlab.n5.serialization.JsonArrayUtils;

import static java.util.Objects.requireNonNullElseGet;
import static org.janelia.saalfeldlab.n5.GsonUtils.parseAttributeElement;
import static org.janelia.saalfeldlab.n5.N5Reader.NO_VERSION;
import static org.janelia.saalfeldlab.n5.zarr.ZarrKeyValueReader.ZARRAY_FILE;
import static org.janelia.saalfeldlab.n5.zarr.ZarrKeyValueReader.ZATTRS_FILE;
import static org.janelia.saalfeldlab.n5.zarr.ZarrKeyValueReader.ZGROUP_FILE;
import static org.janelia.saalfeldlab.n5.zarr.ZarrVersion.ZARR_2_VERSION;
import static org.janelia.saalfeldlab.n5.zarr.ZarrVersion.ZARR_FORMAT_KEY;

/**
 * {@code ContainerDialect} for Zarr v2.
 * <ul>
 * <li>Every directory that has a ".zgroup" file is a group.</li>
 * <li>Every directory that has a ".zarray" file is a dataset.</li>
 * <li>User-defined attributes are in an additional ".zattrs" file.</li>
 * </ul>
 */
public final class ZarrV2Dialect implements ContainerDialect {

	private final HierarchyStore store;
	private final Gson gson;
	private final boolean mapN5Attributes;
	private final boolean mergeAttributes;

	private static final JsonPrimitive versionAttr = new JsonPrimitive(ZARR_2_VERSION.getMajor());
	private static final JsonObject groupAttr = new JsonObject();
	static {
		groupAttr.add(ZARR_FORMAT_KEY, versionAttr);
	}

	/**
	 * @param mapN5DatasetAttributes
	 * 		If true, getAttributes and variants of getAttribute methods will contain keys used by n5 datasets, and
	 * 		whose values are those for their corresponding zarr fields. For example, if true, the key "dimensions"
	 * 		(from n5) may be used to obtain the value of the key "shape" (from zarr).
	 * @param mergeAttributes
	 * 		If true, fields from .zgroup, .zarray, and .zattrs will be merged when calling getAttributes, and
	 * 		variants of getAttribute
	 */
	public ZarrV2Dialect(
			final HierarchyStore store,
			final Gson gson,
			final boolean mapN5DatasetAttributes,
			final boolean mergeAttributes) {

		this.store = store;
		this.gson = gson;
		this.mapN5Attributes = mapN5DatasetAttributes;
		this.mergeAttributes = mergeAttributes;
	}

	@Override
	public HierarchyStore getHierarchyStore() {
		return store;
	}

	@Override
	public Gson getGson() {
		return gson;
	}

	@Override
	public ContainerDialect withStore(final HierarchyStore store) {
		return new ZarrV2Dialect(store, gson, mapN5Attributes, mergeAttributes);
	}

	@Override
	public ContainerDialect withGson(final Gson gson) {
		return new ZarrV2Dialect(store, gson, mapN5Attributes, mergeAttributes);
	}

	private static final List<String> mappedN5Attributes = Arrays.asList(
			DatasetAttributes.DIMENSIONS_KEY,
			DatasetAttributes.BLOCK_SIZE_KEY,
			DatasetAttributes.DATA_TYPE_KEY,
			DatasetAttributes.COMPRESSION_KEY);

	@Override
	public <T> T getAttribute(
			final N5DirectoryPath path,
			final String attributePath,
			final Type type) throws N5IOException, N5JsonParseException, N5ClassCastException {

		final String normalizedAttributePath = N5URI.normalizeAttributePath(attributePath);

		if (mapN5Attributes && mappedN5Attributes.contains(normalizedAttributePath)) {
			final DatasetAttributes attr = getDatasetAttributes(path);
			if (attr != null) {
				try {
					switch (normalizedAttributePath) {
					case DatasetAttributes.DIMENSIONS_KEY:
						return parseAttributeElement(gson.toJsonTree(attr.getDimensions()), gson, type);
					case DatasetAttributes.BLOCK_SIZE_KEY:
						return parseAttributeElement(gson.toJsonTree(attr.getBlockSize()), gson, type);
					case DatasetAttributes.DATA_TYPE_KEY:
						return parseAttributeElement(gson.toJsonTree(attr.getDataType()), gson, type);
					case DatasetAttributes.COMPRESSION_KEY:
						return parseAttributeElement(gson.toJsonTree(attr.getCompression()), gson, type);
					}
				} catch (JsonIOException | JsonSyntaxException | NumberFormatException | ClassCastException e) {
					// NB: The mapped values are valid (they come from the dataset
					// attributes), so parsing only fails if the requested type is
					// wrong.
					throw new N5ClassCastException(e);
				}
			}
		}

		final JsonObject attributes = getAttributes(path);
		if (attributes == null)
			return null;

		if (isNullFilters(attributes, normalizedAttributePath)
				&& TypeToken.get(type).getRawType().isAssignableFrom(List.class)) {
			@SuppressWarnings("unchecked")
			final T empty = (T) Collections.emptyList();
			return empty;
		}

		try {
			return GsonUtils.readAttribute(attributes, normalizedAttributePath, type, gson);
		} catch (JsonIOException | JsonSyntaxException | NumberFormatException | ClassCastException e) {
			throw new N5ClassCastException(e);
		}
	}

	/**
	 * Whether {@code normalizedAttributePath} is the "filters" attribute, and
	 * it is {@code null} in {@code attributes}. ({@code "filters": null} is
	 * how Zarr v2 stores "no filters" in .zarray.) {@link #getAttribute}
	 * reports it as an empty list to callers that ask for a {@code List} (or a
	 * supertype).
	 */
	private static boolean isNullFilters(
			final JsonObject attributes,
			final String normalizedAttributePath) {

		if (!normalizedAttributePath.equals(ZArrayAttributes.filtersKey))
			return false;
		final JsonElement filters = attributes.get(ZArrayAttributes.filtersKey);
		return filters != null && filters.isJsonNull();
	}

	@Override
	public DatasetAttributes getDatasetAttributes(
			final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		final JsonObject json = readAttributesJsonObject(path, ZARRAY_FILE);
		if (json == null)
			return null; // no .zarray: not a dataset
		try {
			final ZArrayAttributes zarray = gson.fromJson(json, ZArrayAttributes.class);
			return new ZarrDatasetAttributes(zarray);
		} catch (final N5Exception e) {
			throw e;
		} catch (final RuntimeException e) {
			// NB: Invalid values surface as JsonParseException from Gson and
			// the adapters, but also as arbitrary RuntimeExceptions from
			// deserializers and the ZarrDatasetAttributes constructor.
			throw new N5JsonParseException("Invalid dataset attributes in " + path.resolve(ZARRAY_FILE).normalPath(), e);
		}
	}

	/**
	 * Read the attributes file {@code filename} in {@code path}, and require
	 * it to be a json object.
	 *
	 * @return the attributes, or {@code null} if the file does not exist
	 *
	 * @throws N5JsonParseException
	 * 		if the file cannot be parsed as json, or is json but not an object
	 */
	private JsonObject readAttributesJsonObject(final N5DirectoryPath path, final String filename)
			throws N5IOException, N5JsonParseException {

		return GsonUtils.asJsonObject(
				store.readAttributesJson(path, filename, gson),
				() -> path.resolve(filename).normalPath());
	}

	@Override
	public boolean groupExists(
			final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		final JsonObject json = readAttributesJsonObject(path, ZGROUP_FILE);
		if (json == null)
			return false; // no .zgroup: not a group

		if (!versionAttr.equals(json.get(ZARR_FORMAT_KEY)))
			throw new N5JsonParseException("Invalid " + ZARR_FORMAT_KEY + " in " + path.resolve(ZGROUP_FILE).normalPath()
					+ ": " + json.get(ZARR_FORMAT_KEY));
		return true;
	}

	@Override
	public String[] list(
			final N5DirectoryPath path) throws N5IOException, N5NoSuchKeyException {

		return store.listDirectories(path);
	}

	// NB: does not do any attribute mapping
	@Override
	public JsonObject getAttributes(final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		if (mergeAttributes) {
			final JsonObject zgroup = readAttributesJsonObject(path, ZGROUP_FILE);
			final JsonObject zarray = readAttributesJsonObject(path, ZARRAY_FILE);
			if (zgroup == null && zarray == null) {
				return null;
			}
			final JsonObject zattrs = readAttributesJsonObject(path, ZATTRS_FILE);
			final JsonObject merged = new JsonObject();
			for (final JsonObject obj : new JsonObject[] {zgroup, zarray, zattrs})
				if (obj != null)
					obj.asMap().forEach(merged::add);
			return merged;
		} else {
			// NB: Lenient. Returns the .zattrs attributes even if path is
			// neither a group (no .zgroup) nor a dataset (no .zarray).
			final JsonObject json = readAttributesJsonObject(path, ZATTRS_FILE);
			if (json == null)
				return (groupExists(path) || datasetExists(path)) ? new JsonObject() : null;
			return json;
		}
	}

	@Override
	public <T> void setAttribute(
			final N5DirectoryPath path,
			final String attributePath,
			final T attribute) throws N5IOException, N5JsonParseException {

		final String normalizedAttributePath = N5URI.normalizeAttributePath(attributePath);

		// NB: With mapN5Attributes, the N5 dataset attribute keys of a dataset
		// address .zarray (counterpart to getAttribute).
		if (mapN5Attributes && mappedN5Attributes.contains(normalizedAttributePath) && datasetExists(path)) {
			final JsonObject zarray = readAttributesJsonObject(path, ZARRAY_FILE);
			zarray.add(normalizedAttributePath, gson.toJsonTree(attribute));
			try {
				final Order order = order(zarray);
				redirectDimensions(zarray, order);
				redirectBlockSize(zarray, order);
				redirectDataType(zarray);
				redirectCompression(zarray, gson);
			} catch (final RuntimeException e) {
				throw new IllegalArgumentException("Invalid value for " + normalizedAttributePath + ": " + attribute, e);
			}
			store.writeAttributesJson(path, ZARRAY_FILE, zarray, gson);
			return;
		}

		setAttributes(path, Collections.singletonMap(attributePath, attribute));
	}

	private enum Order {
		C,
		F
	}

	private static Order order(final JsonObject src) {
		final JsonElement e = src.get(ZArrayAttributes.orderKey);
		return e != null && "C".equals(e.getAsString()) ? Order.C : Order.F;
	}

	private static void redirectDimensions(final JsonObject obj, final Order order) {
		final JsonElement element = obj.remove(DatasetAttributes.DIMENSIONS_KEY);
		if (element != null) {
			final JsonArray shape = element.getAsJsonArray();
			if (order == Order.C)
				JsonArrayUtils.reverse(shape);
			obj.add(ZArrayAttributes.shapeKey, shape);
		}
	}

	private static void redirectBlockSize(final JsonObject obj, final Order order) {
		final JsonElement element = obj.remove(DatasetAttributes.BLOCK_SIZE_KEY);
		if (element != null) {
			final JsonArray chunkSize = element.getAsJsonArray();
			if (order == Order.C)
				JsonArrayUtils.reverse(chunkSize);
			obj.add(ZArrayAttributes.chunksKey, chunkSize);
		}
	}

	private static void redirectDataType(final JsonObject obj) {
		final JsonElement element = obj.remove(DatasetAttributes.DATA_TYPE_KEY);
		if (element != null) {
			obj.addProperty(ZArrayAttributes.dTypeKey, new DType(DataType.fromString(element.getAsString())).toString());
		}
	}

	private static void redirectCompression(final JsonObject obj, final Gson gson) {
		final JsonElement element = obj.remove(DatasetAttributes.COMPRESSION_KEY);
		if (element != null) {
			final Compression c = gson.fromJson(element, Compression.class);
			if (c.getClass() == RawCompression.class)
				obj.add(ZArrayAttributes.compressorKey, JsonNull.INSTANCE);
			else
				obj.add(ZArrayAttributes.compressorKey, gson.toJsonTree(ZarrCompressor.fromCompression(c)));
		}
	}

	// NB: does not do any attribute mapping (counterpart to getAttributes)
	@Override
	public void setAttributes(
			final N5DirectoryPath path,
			final Map<String, ?> attributes) throws N5IOException, N5JsonParseException {

		final JsonObject zarray = readAttributesJsonObject(path, ZARRAY_FILE);
		final JsonObject zgroup = readAttributesJsonObject(path, ZGROUP_FILE);
		if (zarray == null && zgroup == null)
			throw new N5IOException("Not a group or dataset: " + path);
		JsonObject zattrs = requireNonNullElseGet(readAttributesJsonObject(path, ZATTRS_FILE), JsonObject::new);

		if (attributes == null || attributes.isEmpty())
			return;

		if (mergeAttributes) {
			// merge zarray/zgroup attributes into zattrs
			if (zarray != null) {
				zarray.asMap().forEach(zattrs::add);
			} else {
				zgroup.asMap().forEach(zattrs::add);
			}
		}

		// merge new attributes into zattrs
		final JsonElement inserted = GsonUtils.insertAttributes(zattrs, attributes, gson);
		if (!inserted.isJsonObject())
			throw new IllegalArgumentException(
					"Attributes must be a JSON object, but setting " + attributes.keySet() + " would replace them with a non-object");
		zattrs = inserted.getAsJsonObject();

		if (mergeAttributes) {
			// extract zarray/zgroup attributes from zattrs and write them back
			if (zarray != null) { // path is an array
				store.writeAttributesJson(path,
						ZARRAY_FILE,
						extract(zattrs, ZArrayAttributes.allKeys),
						gson);
			} else { // path is a group
				store.writeAttributesJson(path,
						ZGROUP_FILE,
						extract(zattrs, ZARR_FORMAT_KEY),
						gson);
			}
		}

		// whatever remains goes into .zattrs
		store.writeAttributesJson(path, ZATTRS_FILE, zattrs, gson);
	}

	private static JsonObject extract(final JsonObject src, final String... keys) {
		final JsonObject dest = new JsonObject();
		for (final String key : keys) {
			final JsonElement value = src.remove(key);
			if (value != null) {
				dest.add(key, value);
			}
		}
		return dest;
	}

	private boolean removeAttribute(
			final N5DirectoryPath path,
			final String filename,
			final String normalizedAttributePath) throws N5IOException {

		final JsonElement root = store.readAttributesJson(path, filename, gson);
		if (root != null) {
			if (null != GsonUtils.removeAttribute(root, normalizedAttributePath)) {
				store.writeAttributesJson(path, filename, root, gson);
				return true;
			}
		}
		return false;
	}

	@Override
	public boolean removeAttribute(
			final N5DirectoryPath path,
			final String attributePath) throws N5IOException {

		final String normalizedAttributePath = N5URI.normalizeAttributePath(attributePath);
		return removeAttribute(path, ZATTRS_FILE, normalizedAttributePath) ||
				removeAttribute(path, ZARRAY_FILE, normalizedAttributePath) ||
				removeAttribute(path, ZGROUP_FILE, normalizedAttributePath);
	}

	private <T> T removeAttribute(
			final N5DirectoryPath path,
			final String filename,
			final String normalizedAttributePath,
			final Class<T> clazz) throws N5IOException, N5ClassCastException {

		final JsonElement root = store.readAttributesJson(path, filename, gson);
		if (root == null)
			return null;

		final T obj;
		try {
			obj = GsonUtils.removeAttribute(root, normalizedAttributePath, clazz, gson);
		} catch (JsonSyntaxException | NumberFormatException | ClassCastException e) {
			throw new N5ClassCastException(e);
		}

		if (obj != null)
			store.writeAttributesJson(path, filename, root, gson);

		return obj;
	}

	@Override
	public <T> T removeAttribute(
			final N5DirectoryPath path,
			final String attributePath,
			final Class<T> clazz) throws N5IOException, N5ClassCastException {

		final String normalizedAttributePath = N5URI.normalizeAttributePath(attributePath);
		T obj = removeAttribute(path, ZATTRS_FILE, normalizedAttributePath, clazz);
		if (obj == null)
			obj = removeAttribute(path, ZARRAY_FILE, normalizedAttributePath, clazz);
		if (obj == null)
			obj = removeAttribute(path, ZGROUP_FILE, normalizedAttributePath, clazz);
		return obj;
	}

	/**
	 * Returns {@code attributes} as {@code ZarrDatasetAttributes}.
	 *
	 * @throws IllegalArgumentException
	 * 		if {@code attributes} are not {@code ZarrDatasetAttributes}
	 */
	private static ZarrDatasetAttributes zarrDatasetAttributes(final DatasetAttributes attributes) {

		if (!(attributes instanceof ZarrDatasetAttributes))
			throw new IllegalArgumentException("Expected " + ZarrDatasetAttributes.class.getSimpleName() + ", but got "
					+ (attributes == null ? null : attributes.getClass().getName()));
		return (ZarrDatasetAttributes) attributes;
	}

	@Override
	public void setDatasetAttributes(
			final N5DirectoryPath path,
			final DatasetAttributes attributes) throws N5IOException, N5JsonParseException {

		final ZArrayAttributes zarray = zarrDatasetAttributes(attributes).getZArrayAttributes();
		if (!datasetExists(path))
			throw new N5IOException("Not a dataset: " + path);

		final JsonElement json = gson.toJsonTree(zarray);
		store.writeAttributesJson(path, ZARRAY_FILE, json, gson);
	}

	@Override
	public void createDataset(
			final N5DirectoryPath path,
			final DatasetAttributes attributes) throws N5IOException, N5JsonParseException {

		final ZArrayAttributes zarray = zarrDatasetAttributes(attributes).getZArrayAttributes();
		if (path.parent() != null)
			createGroup(path.parent());

		final JsonElement json = gson.toJsonTree(zarray);
		store.writeAttributesJson(path, ZARRAY_FILE, json, gson);
	}

	@Override
	public void createGroup(
			final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		// Avoid hitting the backend if this path is already a group according to the cache.
		// If path is a dataset then throw an exception to avoid overwriting / invalidating existing data.
		// NB: In Zarr, a dataset cannot be a group, or have children (via the recursion below).
		if (groupExists(path)) {
			return;
		} else if (datasetExists(path)) {
			throw new N5IOException("Can't make a group on an existing dataset: " + path);
		}

		if (path.parent() != null)
			createGroup(path.parent());

		store.writeAttributesJson(path, ZGROUP_FILE, groupAttr.deepCopy(), gson);
	}

	@Override
	public boolean remove(
			final N5DirectoryPath path) throws N5IOException {

		if (store.isDirectory(path))
			store.removeDirectory(path);

		// an IOException should have occurred if anything had failed midway
		return true;
	}

	/**
	 * Returns the version of the container, that is, "zarr_format" of the
	 * root .zgroup (or .zarray, if the root is an array).
	 * <p>
	 * NB: This reads .zgroup and .zarray directly. (Without mergeAttributes,
	 * "zarr_format" is not part of the attributes as returned by
	 * getAttribute(s).)
	 *
	 * @return the version, or {@code NO_VERSION} if there is none
	 *
	 * @throws N5IOException
	 * 		if .zgroup or .zarray cannot be read
	 * @throws N5JsonParseException
	 * 		if .zgroup or .zarray cannot be parsed, or is not a json object
	 */
	public Version getVersion() throws N5IOException, N5JsonParseException {

		final N5DirectoryPath root = N5DirectoryPath.of("");
		for (final String filename : new String[]{ZGROUP_FILE, ZARRAY_FILE}) {
			final JsonObject json = readAttributesJsonObject(root, filename);
			if (json != null) {
				final JsonElement format = json.get(ZARR_FORMAT_KEY);
				if (format != null && format.isJsonPrimitive()) {
					try {
						return new ZarrVersion(format.getAsInt());
					} catch (final NumberFormatException ignored) {
					}
				}
				throw new N5JsonParseException("Invalid zarr_format in " + filename + ": " + format);
			}
		}
		return NO_VERSION;
	}

	/**
	 * Sets the version of the container, that is, "zarr_format" of the root
	 * .zarray (if the root is an array) or .zgroup. Other existing keys are
	 * kept.
	 * <p>
	 * NB: This writes .zarray or .zgroup directly. Without mergeAttributes,
	 * setAttribute would write "zarr_format" to .zattrs.
	 *
	 * @throws N5IOException
	 * 		if .zgroup or .zarray cannot be read or written
	 * @throws N5JsonParseException
	 * 		if .zgroup or .zarray cannot be parsed, or is not a json object
	 */
	public void setVersion() throws N5IOException, N5JsonParseException {

		final N5DirectoryPath root = N5DirectoryPath.of("");
		final JsonObject zarray = readAttributesJsonObject(root, ZARRAY_FILE);
		if (zarray != null) {
			zarray.addProperty(ZARR_FORMAT_KEY, ZARR_2_VERSION.getMajor());
			store.writeAttributesJson(root, ZARRAY_FILE, zarray, gson);
		} else {
			final JsonObject zgroup = requireNonNullElseGet(readAttributesJsonObject(root, ZGROUP_FILE), JsonObject::new);
			zgroup.addProperty(ZARR_FORMAT_KEY, ZARR_2_VERSION.getMajor());
			store.writeAttributesJson(root, ZGROUP_FILE, zgroup, gson);
		}
	}
}
