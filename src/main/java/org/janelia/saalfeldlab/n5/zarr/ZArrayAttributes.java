package org.janelia.saalfeldlab.n5.zarr;

import static org.janelia.saalfeldlab.n5.zarr.ZarrVersion.ZARR_2_VERSION;
import static org.janelia.saalfeldlab.n5.zarr.ZarrVersion.ZARR_FORMAT_KEY;

import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;

import java.util.StringJoiner;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.RawCompression;
import org.janelia.saalfeldlab.n5.zarr.ZarrCompressor.Raw;

import com.google.gson.JsonDeserializationContext;
import com.google.gson.JsonDeserializer;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonPrimitive;
import com.google.gson.JsonSerializationContext;
import com.google.gson.JsonSerializer;
import com.google.gson.reflect.TypeToken;


/**
 * @author Stephan Saalfeld &lt;saalfelds@janelia.hhmi.org&gt;
 *
 */
public class ZArrayAttributes {

	public static final String shapeKey = "shape";
	public static final String chunksKey = "chunks";
	public static final String dTypeKey = "dtype";
	public static final String compressorKey = "compressor";
	public static final String fillValueKey = "fill_value";
	public static final String orderKey = "order";
	public static final String filtersKey = "filters";
	public static final String dimensionSeparatorKey = "dimension_separator";

	public static final String[] requiredKeys = new String[]{
		ZARR_FORMAT_KEY, shapeKey, chunksKey, dTypeKey, compressorKey, fillValueKey, filtersKey
	};

	public static final String[] allKeys = new String[] { ZARR_FORMAT_KEY, shapeKey, chunksKey, dTypeKey, compressorKey,
			fillValueKey, filtersKey, orderKey, dimensionSeparatorKey
	};

	protected final int zarr_format;
	protected final long[] shape;
	protected final int[] chunks;
	protected final DType dtype;
	protected final ZarrCompressor compressor;
	protected final JsonElement fillValue;
	protected final char order;
	protected final String dimensionSeparator;
	protected final List<Filter> filters = new ArrayList<>();

	public ZArrayAttributes(
			final int zarr_format,
			final long[] shape,
			final int[] chunks,
			final DType dtype,
			final ZarrCompressor compressor,
			final JsonElement fillValue,
			final char order,
			final String dimensionSeparator,
			final Collection<Filter> filters) {

		this.zarr_format = zarr_format;
		this.shape = shape;
		this.chunks = chunks;
		this.dtype = dtype;
		this.compressor = compressor == null ? new ZarrCompressor.Raw() : compressor;
		this.fillValue = fillValue;
		this.order = order;
		this.dimensionSeparator = dimensionSeparator;
		if (filters != null)
			this.filters.addAll(filters);
	}

	public ZArrayAttributes(
			final int zarr_format,
			final long[] shape,
			final int[] chunks,
			final DType dtype,
			final ZarrCompressor compressor,
			final String fill_value,
			final char order,
			final String dimensionSeparator,
			final Collection<Filter> filters) {

		this( zarr_format, shape, chunks, dtype, compressor,
				parseFillValue(fill_value, dtype.getDataType()),
				order, dimensionSeparator, filters);
	}

	public ZArrayAttributes(
			final int zarr_format,
			final long[] shape,
			final int[] chunks,
			final DType dtype,
			final ZarrCompressor compressor,
			final String fill_value,
			final char order,
			final Collection<Filter> filters) {

		// empty dimensionSeparator so that the reader's separator is used
		this(zarr_format, shape, chunks, dtype, compressor, fill_value, order, "", filters);
	}

	private static JsonElement parseFillValue(String fillValue, DataType dtype) {

		if (fillValue == null || fillValue.isEmpty() || fillValue.equals("null"))
			return JsonNull.INSTANCE;

		// Long is more than Double, so try that first
		try {
			return new JsonPrimitive(Long.parseLong(fillValue));
		} catch (final NumberFormatException ignore) {}

		return new JsonPrimitive(Double.parseDouble(fillValue));
	}

	public long[] getShape() {

		return shape;
	}

	public int getNumDimensions() {

		return shape.length;
	}

	public int[] getChunks() {

		return chunks;
	}

	public ZarrCompressor getCompressor() {

		return compressor;
	}

	public DType getDType() {

		return dtype;
	}

	public int getZarrFormat() {

		return zarr_format;
	}

	public char getOrder() {

		return order;
	}

	public String getDimensionSeparator() {
		return dimensionSeparator;
	}

	public String getFillValue() {

		return fillValue.getAsString();
	}

	public JsonElement getFillValueJson() {

		return fillValue;
	}

	public HashMap<String, Object> asMap() {

		final HashMap<String, Object> map = new HashMap<>();

		map.put(ZARR_FORMAT_KEY, zarr_format);
		map.put(shapeKey, shape);
		map.put(chunksKey, chunks);
		map.put(dTypeKey, dtype.toString());
		map.put(fillValueKey, fillValue);
		map.put(orderKey, order);
		map.put(dimensionSeparatorKey, dimensionSeparator);

		if (filters.isEmpty())
			map.put(filtersKey, EMPTY_FILTERS);
		else
			map.put(filtersKey, filters);

		// compression key is required, need to write json null
		map.put(compressorKey, compressor instanceof RawCompression ? JsonNull.INSTANCE : compressor);

		return map;
	}

	public Collection<Filter> getFilters() {

		return filters;
	}

	public static JsonAdapter jsonAdapter = new JsonAdapter();

	public static class JsonAdapter implements JsonDeserializer<ZArrayAttributes>, JsonSerializer<ZArrayAttributes> {

		@Override
		public ZArrayAttributes deserialize(JsonElement json, Type typeOfT, JsonDeserializationContext context) throws JsonParseException {

			final JsonObject obj = json.getAsJsonObject();
			final JsonElement sepElem = obj.get(dimensionSeparatorKey);
			final JsonElement fillValueJson = obj.get(fillValueKey);

			final int zarrFormat = getRequired(obj, ZARR_FORMAT_KEY).getAsInt();
			if (zarrFormat != ZARR_2_VERSION.getMajor())
				throw new JsonParseException("Invalid " + ZARR_FORMAT_KEY + ": " + zarrFormat);

			final String typestr = context.deserialize(getRequired(obj, dTypeKey), String.class);

			final JsonElement filterArr = obj.get(filtersKey);
			if (filterArr == null)
				throw new JsonParseException("Missing " + filtersKey);
			final Collection<Filter> filters;
			if (filterArr.isJsonNull())
				filters = Collections.EMPTY_LIST;
			else
				filters = context.deserialize(filterArr, TypeToken.getParameterized(Collection.class, Filter.class).getType());

			final DType dType = new DType(typestr, filters);

			final String order = getRequired(obj, orderKey).getAsString();
			if (!order.equals("C") && !order.equals("F"))
				throw new JsonParseException("Invalid " + orderKey + ": " + obj.get(orderKey));

			final String dimensionSeparator = sepElem != null ? sepElem.getAsString() : ".";
			if (!dimensionSeparator.equals(".") && !dimensionSeparator.equals("/"))
				throw new JsonParseException("Invalid " + dimensionSeparatorKey + ": " + sepElem);

			return new ZArrayAttributes(
					zarrFormat,
					context.deserialize(getRequired(obj, shapeKey), long[].class),
					context.deserialize(getRequired(obj, chunksKey), int[].class),
					dType,
					context.deserialize(obj.get(compressorKey), ZarrCompressor.class),
					fillValueJson,
					order.charAt(0),
					dimensionSeparator,
					filters);
		}

		/**
		 * Get the value of a required {@code key}, which must not be missing or
		 * json {@code null}.
		 */
		private static JsonElement getRequired(final JsonObject obj, final String key) throws JsonParseException {

			final JsonElement element = obj.get(key);
			if (element == null || element.isJsonNull())
				throw new JsonParseException("Missing " + key);
			return element;
		}

		@Override
		public JsonElement serialize(ZArrayAttributes src, Type typeOfSrc, JsonSerializationContext context) {

			final JsonObject jsonObject = new JsonObject();

			jsonObject.addProperty(ZARR_FORMAT_KEY, src.getZarrFormat());
			jsonObject.add("shape", context.serialize(src.getShape()));
			jsonObject.add("chunks", context.serialize(src.getChunks()));
			jsonObject.add("dtype", context.serialize(src.getDType().toString()));
			jsonObject.add("fill_value", src.getFillValueJson());
			jsonObject.addProperty("order", src.getOrder());
			jsonObject.addProperty("dimension_separator", src.getDimensionSeparator());

			if( src.getCompressor() instanceof RawCompression ||
				src.getCompressor() instanceof Raw  ) {
				jsonObject.add("compressor", JsonNull.INSTANCE);
			} else {
				jsonObject.add("compressor", context.serialize(src.getCompressor()));
			}

			Collection<Filter> filters = src.getFilters();
			if (filters.isEmpty())
				jsonObject.add("filters", JsonNull.INSTANCE);
			else
				jsonObject.add("filters", context.serialize(filters));

			return jsonObject;
		}
	}

	// dummy instance for serialization
	private static EmptyZarrFilters EMPTY_FILTERS = new EmptyZarrFilters();

	public static class EmptyZarrFilters { }

	@Override
	public String toString() {
		return new StringJoiner(", ", ZArrayAttributes.class.getSimpleName() + "[", "]")
				.add("zarr_format=" + zarr_format)
				.add("shape=" + Arrays.toString(shape))
				.add("chunks=" + Arrays.toString(chunks))
				.add("dtype=" + dtype)
				.add("compressor=" + compressor)
				.add("fillValue=" + fillValue)
				.add("order=" + order)
				.add("dimensionSeparator='" + dimensionSeparator + "'")
				.add("filters=" + filters)
				.toString();
	}
}
