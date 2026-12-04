package org.janelia.saalfeldlab.n5.zarr.v3;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonIOException;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.google.gson.JsonSyntaxException;
import java.lang.reflect.Type;
import java.util.Collections;
import java.util.Map;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.GsonUtils;
import org.janelia.saalfeldlab.n5.N5Exception.N5ClassCastException;
import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.janelia.saalfeldlab.n5.ContainerDialect;
import org.janelia.saalfeldlab.n5.N5URI;
import org.janelia.saalfeldlab.n5.HierarchyStore;

import static org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3KeyValueReader.ZARR_KEY;
import static org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3Node.ATTRIBUTES_KEY;
import static org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3Node.NODE_TYPE_KEY;
import static org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3Node.NodeType.GROUP;
import static org.janelia.saalfeldlab.n5.zarr.ZarrVersion.ZARR_3_VERSION;
import static org.janelia.saalfeldlab.n5.zarr.ZarrVersion.ZARR_FORMAT_KEY;

/**
 * {@code ContainerDialect} for Zarr v3.
 * <ul>
 * <li>Every directory that has a "zarr.json" file is a group or dataset.</li>
 * <li>All attributes of a group or dataset are stored in "zarr.json".</li>
 * <li>The "node_type" attribute declares whether a directory is a group or a dataset.</li>
 * <li>User-defined attributes are nested under the "attributes/" path in "zarr.json"</li>
 * </ul>
 * The attributes in "zarr.json" can be accessed in two ways:
 * <p>
 * <b>User attributes.</b> The {@code ContainerDialect} methods
 * {@link #getAttribute}, {@link #getAttributes}, {@link #setAttributes}, and
 * {@link #removeAttribute} work on the "attributes" member of "zarr.json"
 * only. Attribute paths are relative to that member, so {@code
 * getAttribute(path, "a/b", ...)} reads "attributes/a/b" from "zarr.json", and
 * attribute path "/" means all user attributes.
 * <p>
 * The group and array metadata ("zarr_format", "node_type", "shape", "codecs",
 * etc.) cannot be read or modified this way. It is written by {@link
 * #createGroup}, {@link #createDataset} and {@link #setDatasetAttributes}, and
 * read by {@link #getDatasetAttributes}.
 * <p>
 * <b>Raw access.</b> {@link #getRawAttributes}, {@link #getRawAttribute},
 * {@link #setRawAttribute} and {@link #setRawAttributes} work on the whole
 * "zarr.json". Attribute paths are relative to its root, so user attributes are
 * at "attributes/...". Values are not processed in any way. In particular,
 * dimensions etc. are in Zarr (C-order) and are not reordered to the n5/imglib2
 * convention (F-order). Raw writes are not validated, so they can make
 * "zarr.json" an invalid group or array. These methods are meant for
 * Zarr-specific keys that the other methods don't cover (e.g., "zarr_format"
 * for {@code getVersion}/{@code setVersion}).
 */
public final class ZarrV3Dialect implements ContainerDialect {

	private final HierarchyStore store;
	private final Gson gson;

	private static final JsonPrimitive versionAttr = new JsonPrimitive(ZARR_3_VERSION.getMajor());
	private static final JsonObject groupAttr = new JsonObject();
	static {
		groupAttr.add(ZARR_FORMAT_KEY, versionAttr);
		groupAttr.addProperty(NODE_TYPE_KEY, ZarrV3Node.NodeType.GROUP.toString());
	}

	public ZarrV3Dialect(
			final HierarchyStore store,
			final Gson gson) {
		this.store = store;
		this.gson = gson;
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
		return new ZarrV3Dialect(store, gson);
	}

	@Override
	public ContainerDialect withGson(final Gson gson) {
		return new ZarrV3Dialect(store, gson);
	}

	/**
	 * Read an attribute from the raw contents of "zarr.json" in the given
	 * {@code path} (see {@link #getRawAttributes}). User attributes are under
	 * the "attributes/" path.
	 *
	 * @param path
	 * 		group or dataset path
	 * @param key
	 * 		attribute path, relative to the root of "zarr.json"
	 * @param type
	 * 		attribute Type (use this for specifying generic types)
	 * @param <T>
	 * 		the attribute type
	 *
	 * @return the attribute, or {@code null} if "zarr.json" or the attribute
	 * does not exist
	 *
	 * @throws N5IOException
	 * 		if "zarr.json" cannot be read
	 * @throws N5JsonParseException
	 * 		if "zarr.json" is empty, or cannot be parsed as json, or is json
	 * 		but not an object
	 * @throws N5ClassCastException
	 * 		if the attribute exists but is not of the specified {@code type}
	 */
	public <T> T getRawAttribute(
			final N5DirectoryPath path,
			final String key,
			final Type type) throws N5IOException, N5JsonParseException, N5ClassCastException {

		final JsonObject attributes = getRawAttributes(path);
		final String normalizedKey = N5URI.normalizeAttributePath(key);
		try {
			return GsonUtils.readAttribute(attributes, normalizedKey, type, gson);
		} catch (JsonIOException | JsonSyntaxException | NumberFormatException | ClassCastException e) {
			throw new N5ClassCastException(e);
		}
	}

	@Override
	public <T> T getAttribute(
			final N5DirectoryPath path,
			final String key,
			final Type type) throws N5IOException, N5JsonParseException, N5ClassCastException {

		final JsonObject attributes = getAttributes(path);
		final String normalizedKey = N5URI.normalizeAttributePath(key);
		try {
			return GsonUtils.readAttribute(attributes, normalizedKey, type, gson);
		} catch (JsonIOException | JsonSyntaxException | NumberFormatException | ClassCastException e) {
			throw new N5ClassCastException(e);
		}
	}

	@Override
	public DatasetAttributes getDatasetAttributes(
			final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		final JsonObject json = getRawAttributes(path);
		if (json == null || getNodeType(path, json) == GROUP)
			return null; // no zarr.json, or a group: not a dataset
		try {
			return gson.fromJson(json, ZarrV3DatasetAttributes.class);
		} catch (final N5JsonParseException e) {
			throw e;
		} catch (final RuntimeException e) {
			// NB: Invalid values surface as JsonParseException from Gson and
			// the adapters, but also as arbitrary RuntimeExceptions from
			// deserializers and the ZarrV3DatasetAttributes constructor, and
			// as plain N5Exception from CodecParser.
			throw new N5JsonParseException("Invalid dataset attributes in " + path.resolve(ZARR_KEY).normalPath(), e);
		}
	}

	/**
	 * Returns the node type of a zarr.json.
	 *
	 * @throws N5JsonParseException
	 * 		if {@code zarr_format} is not 3, or {@code node_type} is neither
	 * 		"group" nor "array"
	 */
	private static ZarrV3Node.NodeType getNodeType(final N5DirectoryPath path, final JsonObject json)
			throws N5JsonParseException {

		if (!versionAttr.equals(json.get(ZARR_FORMAT_KEY)))
			throw new N5JsonParseException("Invalid " + ZARR_FORMAT_KEY + " in " + path.resolve(ZARR_KEY).normalPath()
					+ ": " + json.get(ZARR_FORMAT_KEY));
		final JsonElement type = json.get(NODE_TYPE_KEY);
		final ZarrV3Node.NodeType nodeType = type != null && type.isJsonPrimitive()
				? ZarrV3Node.NodeType.of(type.getAsString())
				: null;
		if (nodeType == null)
			throw new N5JsonParseException("Invalid " + NODE_TYPE_KEY + " in " + path.resolve(ZARR_KEY).normalPath()
					+ ": " + type);
		return nodeType;
	}

	@Override
	public boolean groupExists(
			final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		// NB: A well-formed node of type "array" is not a group. The array
		// definition is not validated here.
		final JsonObject json = getRawAttributes(path);
		return json != null && getNodeType(path, json) == GROUP;
	}

	@Override
	public String[] list(
			final N5DirectoryPath path) throws N5IOException, N5NoSuchKeyException {

		return store.listDirectories(path);
	}

	/**
	 * Returns the contents of "zarr.json" in the given {@code path} as a
	 * {@code JsonObject}, or {@code null} if the requested "zarr.json" does
	 * not exist.
	 * <p>
	 * This returns the raw attributes tree, not processed in any way.
	 * In particular
	 * <ul>
	 * <li>User attributes are nested under the "attributes/" path.</li>
	 * <li>Dataset dimensions etc. are not re-ordered to conform to
	 * imglib2/n5 convention (F-Order).</li>
	 * </ul>
	 *
	 * @param path
	 * 		the path of the group or dataset for which to read the attributes.
	 *
	 * @return the attributes as a json object, or {@code null} if the
	 * attributes file does not exist
	 *
	 * @throws N5IOException
	 * 		if "zarr.json" cannot be read
	 * @throws N5JsonParseException
	 * 		if "zarr.json" is empty, or cannot be parsed as json,
	 * 		or is json but not an object (an array, a primitive, or
	 *        {@code null}).
	 */
	public JsonObject getRawAttributes(final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		return GsonUtils.asJsonObject(
				store.readAttributesJson(path, ZARR_KEY, gson),
				() -> path.resolve(ZARR_KEY).normalPath());
	}

	@Override
	public JsonObject getAttributes(final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		final JsonObject json = getRawAttributes(path);
		if (json == null)
			return null;
		return attributesOf(path, json);
	}

	/**
	 * Returns the "attributes" member of {@code root} (the contents of
	 * zarr.json at {@code path}), or an empty {@code JsonObject} if there is
	 * none. (The empty {@code JsonObject} is not added to {@code root}.)
	 *
	 * @throws N5IOException
	 * 		if {@code root} is {@code null} ({@code path} is not a group or
	 * 		dataset)
	 * @throws N5JsonParseException
	 * 		if "attributes" is not a json object
	 */
	private static JsonObject attributesOf(final N5DirectoryPath path, final JsonObject root) throws N5IOException, N5JsonParseException {

		if (root == null)
			throw new N5IOException("Not a group or dataset: " + path);
		final JsonObject attrs = GsonUtils.asJsonObject(root.get(ATTRIBUTES_KEY),
				() -> "\"" + ATTRIBUTES_KEY + "\" of " + path.resolve(ZARR_KEY).normalPath());
		return attrs != null ? attrs : new JsonObject();
	}

	/**
	 * Sets the attribute at raw {@code attributePath} of "zarr.json" in the
	 * given {@code path}. Equivalent to {@link #setRawAttributes} with a
	 * single-entry map.
	 * <p>
	 * The {@code attributePath} refers to the raw attributes tree, not
	 * processed in any way. In particular
	 * <ul>
	 * <li>User attributes are nested under the "attributes/" path.</li>
	 * <li>Dataset dimensions etc. are not re-ordered to conform to
	 * imglib2/n5 convention (F-Order).</li>
	 * </ul>
	 *
	 * @param path
	 * 		group or dataset path
	 * @param attributePath
	 * 		attribute path, relative to the root of "zarr.json"
	 * @param attribute
	 * 		the attribute value
	 * @param <T>
	 * 		the attribute type
	 *
	 * @throws N5IOException
	 * 		if path is not a group or dataset, or "zarr.json" cannot be read or written
	 * @throws N5JsonParseException
	 * 		if "zarr.json" is empty, or cannot be parsed as json, or is json
	 * 		but not an object
	 * @throws IllegalArgumentException
	 * 		if this would make the attributes something other than a json
	 * 		object (e.g., {@code attributePath} "/" with a value that does not
	 * 		serialize to a json object, or "[0]"). Nothing is written.
	 */
	public <T> void setRawAttribute(
			final N5DirectoryPath path,
			final String attributePath,
			final T attribute) throws N5IOException, N5JsonParseException {

		setRawAttributes(path, Collections.singletonMap(attributePath, attribute));
	}

	@Override
	public <T> void setAttribute(
			final N5DirectoryPath path,
			final String attributePath,
			final T attribute) throws N5IOException {

		setAttributes(path, Collections.singletonMap(attributePath, attribute));
	}

	/**
	 * Sets a map of attributes. The passed attributes are inserted into the raw
	 * attribute tree of "zarr.json" in the given {@code path}. New attributes,
	 * including their parent objects, will be added, existing attributes whose
	 * paths are not included will remain unchanged, those whose paths are
	 * included will be overridden.
	 * <p>
	 * Attribute paths refer to the raw attributes tree, not processed in any
	 * way. In particular
	 * <ul>
	 * <li>User attributes are nested under the "attributes/" path.</li>
	 * <li>Dataset dimensions etc. are not re-ordered to conform to
	 * imglib2/n5 convention (F-Order).</li>
	 * </ul>
	 * Attribute path "/" replaces all attributes. Its value must serialize to a
	 * json object, e.g., a {@code JsonObject}, a {@code Map}, or a plain Java
	 * object with fields.
	 * <p>
	 * Entries are applied in the map's iteration order, so for overlapping
	 * paths (e.g., "a" and "a/b") the result depends on that order.
	 * <p>
	 * A {@code null} or empty map changes nothing (but {@code path} must still
	 * be a group or dataset).
	 *
	 * @param path
	 * 		group or dataset path
	 * @param attributes
	 * 		the attribute map of attribute paths and values
	 *
	 * @throws N5IOException
	 * 		if path is not a group or dataset, or "zarr.json" cannot be read or written
	 * @throws N5JsonParseException
	 * 		if "zarr.json" is empty, or cannot be parsed as json, or is json
	 * 		but not an object
	 * @throws IllegalArgumentException
	 * 		if this would make the attributes something other than a json
	 * 		object (e.g., attribute path "/" with a value that does not
	 * 		serialize to a json object, or "[0]"). Nothing is written.
	 */
	public void setRawAttributes(
			final N5DirectoryPath path,
			final Map<String, ?> attributes) throws N5IOException, N5JsonParseException {

		final JsonObject root = getRawAttributes(path);
		if (root == null)
			throw new N5IOException("Not a group or dataset: " + path);

		if (attributes == null || attributes.isEmpty())
			return;

		final JsonElement inserted = GsonUtils.insertAttributes(root, attributes, gson);
		if (!inserted.isJsonObject())
			throw new IllegalArgumentException(
					"zarr.json must be a JSON object, but setting " + attributes.keySet() + " would replace it with a non-object");

		writeZarrJson(path, inserted.getAsJsonObject());
	}

	/**
	 * Writes {@code root} as the zarr.json at {@code path}. Empty "attributes"
	 * are removed from {@code root}.
	 */
	private void writeZarrJson(final N5DirectoryPath path, final JsonObject root) throws N5IOException {

		final JsonElement attributes = root.get(ATTRIBUTES_KEY);
		if (attributes != null && attributes.isJsonObject() && attributes.getAsJsonObject().isEmpty())
			root.remove(ATTRIBUTES_KEY);
		store.writeAttributesJson(path, ZARR_KEY, root, gson);
	}

	@Override
	public void setAttributes(
			final N5DirectoryPath path,
			final Map<String, ?> attributes) throws N5IOException, N5JsonParseException {

		final JsonObject root = getRawAttributes(path);
		final JsonObject attrs = attributesOf(path, root);

		if (attributes == null || attributes.isEmpty())
			return;

		final JsonElement inserted = GsonUtils.insertAttributes(attrs, attributes, gson);
		if (!inserted.isJsonObject())
			throw new IllegalArgumentException(
					"Attributes must be a JSON object, but setting " + attributes.keySet() + " would replace them with a non-object");
		root.add(ATTRIBUTES_KEY, inserted);

		writeZarrJson(path, root);
	}

	private static boolean isRoot(final String normalizedAttributePath) {

		return normalizedAttributePath.isEmpty() || normalizedAttributePath.equals("/");
	}

	@Override
	public boolean removeAttribute(
			final N5DirectoryPath path,
			final String attributePath) throws N5IOException, N5JsonParseException {

		final JsonObject root = getRawAttributes(path);
		if (root == null)
			return false;
		final JsonObject attributes = attributesOf(path, root);
		if (attributes.isEmpty())
			return false;

		final String normalizedAttributePath = N5URI.normalizeAttributePath(attributePath);
		if (isRoot(normalizedAttributePath)) {
			root.remove(ATTRIBUTES_KEY);
			writeZarrJson(path, root);
			return true;
		}
		if (GsonUtils.removeAttribute(attributes, normalizedAttributePath) != null) {
			writeZarrJson(path, root);
			return true;
		}
		return false;
	}

	@Override
	public <T> T removeAttribute(
			final N5DirectoryPath path,
			final String attributePath,
			final Class<T> clazz) throws N5IOException, N5JsonParseException, N5ClassCastException {

		final JsonObject root = getRawAttributes(path);
		if (root == null)
			return null;
		final JsonObject attributes = attributesOf(path, root);
		if (attributes.isEmpty())
			return null;

		final String normalizedAttributePath = N5URI.normalizeAttributePath(attributePath);

		final JsonElement element = GsonUtils.getAttribute(attributes, normalizedAttributePath);
		if (element == null)
			return null;

		// NB: A json null is a valid value of any T, see GsonUtils.parseAttributeElement.
		final T obj;
		try {
			obj = GsonUtils.parseAttributeElement(element, gson, clazz);
		} catch (JsonIOException | JsonSyntaxException | NumberFormatException | ClassCastException e) {
			throw new N5ClassCastException(e);
		}

		if (isRoot(normalizedAttributePath)) {
			root.remove(ATTRIBUTES_KEY);
		} else {
			GsonUtils.removeAttribute(attributes, normalizedAttributePath);
		}
		writeZarrJson(path, root);
		return obj;
	}

	/**
	 * Returns {@code attributes} as {@code ZarrV3DatasetAttributes}.
	 *
	 * @throws IllegalArgumentException
	 * 		if {@code attributes} are not {@code ZarrV3DatasetAttributes}
	 */
	private static ZarrV3DatasetAttributes zarrV3DatasetAttributes(final DatasetAttributes attributes) {

		if (!(attributes instanceof ZarrV3DatasetAttributes))
			throw new IllegalArgumentException("Expected " + ZarrV3DatasetAttributes.class.getSimpleName() + ", but got "
					+ (attributes == null ? null : attributes.getClass().getName()));
		return (ZarrV3DatasetAttributes) attributes;
	}

	/**
	 * Writes {@code attributes} into the zarr.json at {@code path}. If there
	 * is a zarr.json already, the dataset attributes are replaced while
	 * other keys (e.g., user "attributes") are kept. Otherwise, a new zarr.json
	 * is written.
	 *
	 * @throws N5IOException
	 * 		if zarr.json cannot be read or written
	 * @throws N5JsonParseException
	 * 		if the existing zarr.json cannot be parsed as a json object (nothing
	 * 		is written)
	 */
	private void writeDatasetAttributes(
			final N5DirectoryPath path,
			final ZarrV3DatasetAttributes attributes) throws N5IOException, N5JsonParseException {

		// NB: We serialize to a JsonObject because ZarrV3DatasetAttributes.asMap()
		// is not overridden from DatasetAttributes, so will have the wrong attributes.
		final JsonElement json = gson.toJsonTree(attributes);

		JsonObject root = getRawAttributes(path);
		if (root == null) {
			root = json.getAsJsonObject();
		} else {
			json.getAsJsonObject().asMap().forEach(root::add);
		}
		writeZarrJson(path, root);
	}

	@Override
	public void setDatasetAttributes(
			final N5DirectoryPath path,
			final DatasetAttributes attributes) throws N5IOException, N5JsonParseException, IllegalArgumentException {

		final ZarrV3DatasetAttributes zarrAttributes = zarrV3DatasetAttributes(attributes);
		if (!datasetExists(path))
			throw new N5IOException("Not a dataset: " + path);

		writeDatasetAttributes(path, zarrAttributes);
	}

	@Override
	public void createDataset(
			final N5DirectoryPath path,
			final DatasetAttributes attributes) throws N5IOException, N5JsonParseException, IllegalArgumentException {

		final ZarrV3DatasetAttributes zarrAttributes = zarrV3DatasetAttributes(attributes);

		// NB: A dataset cannot have children, so only a group without children can become a dataset.
		if (groupExists(path) && store.listDirectories(path).length > 0)
			throw new N5IOException("Can't make a dataset on a group with children: " + path);

		// NB: Create explicit parent groups, as ZarrV2Dialect.createDataset does. The v3 spec
		// requires this: "Creating an array at path P implies the existence of groups at all
		// ancestor paths of P", and every group must have its own zarr.json. Implicit groups --
		// an intermediate node with no metadata document -- were part of the provisional v3 spec
		// and were removed in zarr-specs PR #292 (merged 2024-08-26), reinforced by PR #350; a
		// stale non-normative example in the spec still describes them. Without this, neither
		// groupExists nor exists reports the parents of a nested dataset.
		if (path.parent() != null)
			createGroup(path.parent());

		store.createDirectories(path);
		writeDatasetAttributes(path, zarrAttributes);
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

		writeZarrJson(path, groupAttr.deepCopy());
	}

	@Override
	public boolean remove(
			final N5DirectoryPath path) throws N5IOException {

		if (store.isDirectory(path))
			store.removeDirectory(path);

		// an IOException should have occurred if anything had failed midway
		return true;
	}
}
