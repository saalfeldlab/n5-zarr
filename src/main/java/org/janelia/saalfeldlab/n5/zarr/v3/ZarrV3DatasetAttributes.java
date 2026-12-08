package org.janelia.saalfeldlab.n5.zarr.v3;

import static org.janelia.saalfeldlab.n5.zarr.ZarrVersion.ZARR_3_VERSION;
import static org.janelia.saalfeldlab.n5.zarr.ZarrVersion.ZARR_FORMAT_KEY;

import java.lang.reflect.Type;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Optional;
import java.util.StringJoiner;
import java.util.stream.IntStream;

import org.apache.commons.lang3.ArrayUtils;
import org.janelia.saalfeldlab.n5.Compression;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.NameConfigAdapter;
import org.janelia.saalfeldlab.n5.RawCompression;
import org.janelia.saalfeldlab.n5.codec.BlockCodec;
import org.janelia.saalfeldlab.n5.codec.BlockCodecInfo;
import org.janelia.saalfeldlab.n5.codec.CodecInfo;
import org.janelia.saalfeldlab.n5.codec.CodecParser;
import org.janelia.saalfeldlab.n5.codec.DataCodecInfo;
import org.janelia.saalfeldlab.n5.codec.DatasetCodec;
import org.janelia.saalfeldlab.n5.codec.DatasetCodecInfo;
import org.janelia.saalfeldlab.n5.codec.N5BlockCodecInfo;
import org.janelia.saalfeldlab.n5.codec.PadCodec;
import org.janelia.saalfeldlab.n5.shard.DatasetAccess;
import org.janelia.saalfeldlab.n5.shard.DefaultDatasetAccess;
import org.janelia.saalfeldlab.n5.shard.DefaultShardCodecInfo;
import org.janelia.saalfeldlab.n5.shard.ShardCodecInfo;
import org.janelia.saalfeldlab.n5.shard.Nesting.NestedGrid;
import org.janelia.saalfeldlab.n5.shard.ShardIndex.IndexLocation;
import org.janelia.saalfeldlab.n5.zarr.chunks.ChunkAttributes;
import org.janelia.saalfeldlab.n5.zarr.chunks.ChunkKeyEncoding;
import org.janelia.saalfeldlab.n5.zarr.chunks.DefaultChunkKeyEncoding;
import org.janelia.saalfeldlab.n5.zarr.chunks.RegularChunkGrid;
import org.janelia.saalfeldlab.n5.zarr.codec.ZarrRawBlockCodecInfo;
import org.janelia.saalfeldlab.n5.zarr.codec.transpose.TransposeCodec;
import org.janelia.saalfeldlab.n5.zarr.codec.transpose.TransposeCodecInfo;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonDeserializationContext;
import com.google.gson.JsonDeserializer;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonPrimitive;
import com.google.gson.JsonSerializationContext;
import com.google.gson.JsonSerializer;

public final class ZarrV3DatasetAttributes extends DatasetAttributes implements ZarrV3Node {

	private static final long serialVersionUID = 6926530453545002018L;

	public static final String SHAPE_KEY = "shape";
	public static final String FILL_VALUE_KEY = "fill_value";
	public static final String DATA_TYPE_KEY = "data_type";
	public static final String CHUNK_GRID_KEY = "chunk_grid";
	public static final String CHUNK_KEY_ENCODING_KEY = "chunk_key_encoding";
	public static final String DIMENSION_NAMES_KEY = "dimension_names";
	public static final String CODECS_KEY = "codecs";


	public static final String[] REQUIRED_KEYS = new String[]{
			ZARR_FORMAT_KEY, NODE_TYPE_KEY,
			SHAPE_KEY, DATA_TYPE_KEY, CHUNK_GRID_KEY, CHUNK_KEY_ENCODING_KEY,
			FILL_VALUE_KEY, CODECS_KEY,
	};

	protected final ChunkAttributes chunkAttributes; // only support regular chunk grids for now
	protected final ZarrV3DataType zarrDataType;
	protected final JsonElement fillValue;
	protected final String[] dimensionNames;

	protected transient final byte[] fillBytes;

	public ZarrV3DatasetAttributes(
			final long[] dimensions,
			int[] blockSize,
			DataType dataType,
			final Compression compression) {

		this(
			dimensions,
			defaultChunkAttributes(blockSize),
			ZarrV3DataType.fromDataType(dataType),
			"0", // default fill value
			defaultDimensionNames(dimensions.length),
			null,
			null,
			ZarrV3Compressor.fromCompression(compression));
	}

	public ZarrV3DatasetAttributes(
			final long[] dimensions,
			int[] shardSize,
			int[] blockSize,
			DataType dataType,
			final DataCodecInfo... dataCodecs) {

		this(
			dimensions,
			defaultChunkAttributes(shardSize),
			ZarrV3DataType.fromDataType(dataType),
			"0", // default fill value
			defaultDimensionNames(dimensions.length),
			defaultShardCodecInfo(blockSize, dataCodecs),
			null);
	}

	public ZarrV3DatasetAttributes(
			final long[] dimensions,
			int[] shardSize,
			int[] blockSize,
			DataType dataType,
			String[] dimensionNames,
			final DataCodecInfo... dataCodecs) {

		this(
			dimensions,
			defaultChunkAttributes(shardSize),
			ZarrV3DataType.fromDataType(dataType),
			"0", // default fill value
			dimensionNames,
			defaultShardCodecInfo(blockSize, dataCodecs),
			null);
	}

	public ZarrV3DatasetAttributes(
			final long[] dimensions,
			int[] blockSize,
			DataType dataType,
			String fillValue,
			String[] dimensionNames,
			final DataCodecInfo... dataCodecs) {

		this(
				dimensions,
				defaultChunkAttributes(blockSize),
				ZarrV3DataType.fromDataType(dataType),
				fillValue,
				defaultDimensionNames(dimensions.length),
				null,
				null,
				dataCodecs);
	}

	public ZarrV3DatasetAttributes(
			final long[] dimensions,
			int[] shardSize,
			int[] blockSize,
			DataType dataType,
			String fillValue,
			String[] dimensionNames,
			final DataCodecInfo... dataCodecs) {

		this(
			dimensions,
			defaultChunkAttributes(shardSize),
			ZarrV3DataType.fromDataType(dataType),
			fillValue,
			dimensionNames,
			defaultShardCodecInfo(blockSize, dataCodecs),
			null);
	}

	public ZarrV3DatasetAttributes(
			final long[] dimensions,
			final ChunkAttributes chunkAttributes,
			final ZarrV3DataType zarrDataType,
			final String fillValue,
			final String[] dimensionNames,
			final BlockCodecInfo blockCodecInfo,
			final DatasetCodecInfo[] datasetCodecInfos,
			final DataCodecInfo... dataCodecInfos) {

		super(dimensions,
				chunkAttributes.getGrid().getShape(),
				zarrDataType.getDataType(),
				toJson(fillValue),
				blockCodecInfo,
				datasetCodecInfos,
				toZarrV3(dataCodecInfos));
		this.chunkAttributes = chunkAttributes;
		this.zarrDataType = zarrDataType;
		this.fillValue = parseFillValue(fillValue, zarrDataType.getDataType());
		this.dimensionNames = dimensionNames;
		this.fillBytes = zarrDataType.createFillBytes(fillValue);
	}

	public ZarrV3DatasetAttributes(
			final long[] dimensions,
			final int[] chunkShape,
			final ZarrV3DataType dataType,
			final String fillValue,
			final String[] dimensionNames,
			final ChunkKeyEncoding chunkKeyEncoding,
			final BlockCodecInfo blockCodecInfo,
			final DatasetCodecInfo[] datasetCodecInfos,
			final DataCodecInfo... dataCodecInfos) {

		this(dimensions, new ChunkAttributes(new RegularChunkGrid(chunkShape), chunkKeyEncoding), dataType, fillValue,
				dimensionNames, blockCodecInfo, datasetCodecInfos, dataCodecInfos );
	}

	public ZarrV3DatasetAttributes(
			final long[] dimensions,
			final int[] chunkShape,
			final ZarrV3DataType dataType,
			final String fillValue,
			final String[] dimensionNames,
			final String dimensionSeparator,
			final BlockCodecInfo blockCodecInfo,
			final DatasetCodecInfo[] datasetCodecInfos,
			final DataCodecInfo... dataCodecInfos) {

		this(dimensions, chunkShape, dataType, fillValue, dimensionNames,
				new DefaultChunkKeyEncoding(dimensionSeparator), blockCodecInfo, datasetCodecInfos, dataCodecInfos);
	}

	private static JsonElement toJson(String jsonString) {
		return new Gson().toJsonTree(jsonString);
	}

	/**
	 * Creates a dataset access that pads edge chunks with the fill value before
	 * they reach the codecs, as Zarr requires.
	 * <p>
	 * Called from the {@link DatasetAttributes} constructor, before this
	 * class's fields are assigned, so it may only use state set by the super
	 * constructor.
	 */
	@Override
	protected DatasetAccess<?> createDatasetAccess() {

		final NestedGrid grid = createGrid(this);
		// createFillBytes writes big-endian, which is the byte order PadCodec reads
		final byte[] padFillBytes = ZarrV3DataType.fromDataType(getDataType())
				.createFillBytes(fillValueFromJson(getDefaultValue()));

		// prepend innermost with pad codec
		final BlockCodec<?>[] blockCodecs = createBlockCodecs(this, grid);
		blockCodecs[0] = DatasetCodec.concatenate(
				new PadCodec<>(grid.getBlockSize(0), getDataType(), padFillBytes),
				blockCodecs[0]);

		return new DefaultDatasetAccess<>(grid, blockCodecs);
	}

	private static String fillValueFromJson(final JsonElement fillValue) {
		return fillValue == null || fillValue.isJsonNull() ? null : fillValue.getAsString();
	}

	protected BlockCodecInfo defaultBlockCodecInfo() {

		return new ZarrRawBlockCodecInfo(ByteOrder.nativeOrder());
	}

	protected static BlockCodecInfo defaultShardCodecInfo(int[] innerBlockSize, DataCodecInfo[] dataCodecInfos,
			DataCodecInfo[] shardIndexDataCodecInfos) {

		return new DefaultShardCodecInfo(
				innerBlockSize,
				new ZarrRawBlockCodecInfo(),
				toZarrV3(dataCodecInfos),
				new ZarrRawBlockCodecInfo(),
				shardIndexDataCodecInfos,
				IndexLocation.END);
	}

	protected static BlockCodecInfo defaultShardCodecInfo(int[] blockSize, DataCodecInfo[] dataCodecInfos) {

		return defaultShardCodecInfo(blockSize, dataCodecInfos, new DataCodecInfo[]{});
	}

	protected static DataCodecInfo[] toZarrV3(DataCodecInfo[] dataCodecInfos) {

		return Arrays.stream(dataCodecInfos)
			.filter(it -> it != null && !(it instanceof RawCompression))
			.map(c -> {
				final ZarrV3Compressor zarrCodec = ZarrV3Compressor.fromCompression(c);
				if (zarrCodec != null)
					return zarrCodec;
				else
					return c;
			})
			.toArray(DataCodecInfo[]::new);
	}

	protected static String[] defaultDimensionNames(int nd) {

		return IntStream.range(0, nd)
				.mapToObj(i -> "dim_" + i)
				.toArray(i -> new String[nd]);
	}

	protected static ChunkAttributes defaultChunkAttributes(int[] blockSize) {

		return new ChunkAttributes(new RegularChunkGrid(blockSize), new DefaultChunkKeyEncoding("/"));
	}

	protected static int[] defaultChunkShape(long[] dimensions) {

		if (dimensions.length == 1) {
			return min(new int[]{1024}, dimensions);
		} else if (dimensions.length == 2) {
			return min(new int[]{256, 256}, dimensions);
		} else if (dimensions.length == 3) {
			return min(new int[]{128, 128, 128}, dimensions);
		}

		final int[] blkSize = new int[dimensions.length];
		Arrays.fill(blkSize, 64);
		return min(blkSize, dimensions);
	}

	private static int[] min( int[] a, long[] b ) {

		return IntStream.range(0, a.length).map(i -> {
			return Math.min(a[i], (int)b[i]);
		}).toArray();
	}

	protected static int[] deepestChunkShape(final BlockCodecInfo blockCodecInfo) {

		// this code somewhat duplicates code in ShardedDatasetAccess
		int[] blockSize = null;
		BlockCodecInfo tmpInfo = blockCodecInfo;
		while (tmpInfo instanceof ShardCodecInfo) {
			final ShardCodecInfo info = (ShardCodecInfo)tmpInfo;
			blockSize = info.getInnerBlockSize();
			tmpInfo = info.getInnerBlockCodecInfo();
		}
		return blockSize;
	}

	public static ZarrV3DatasetAttributes from(final DatasetAttributes datasetAttributes,
			final String dimensionSeparator,
			final String fillValue) {

		if (datasetAttributes instanceof ZarrV3DatasetAttributes)
			return (ZarrV3DatasetAttributes)datasetAttributes;

		final long[] dimensions = datasetAttributes.getDimensions().clone();
		final int[] chunkShape = datasetAttributes.getChunkSize().clone();

		// TODO this may not be correct when sharding?
		final ChunkAttributes chunkAttrs = new ChunkAttributes(
				new RegularChunkGrid(chunkShape),
				new DefaultChunkKeyEncoding(dimensionSeparator));

		final ZarrV3DataType dType = ZarrV3DataType.fromDataType(datasetAttributes.getDataType());
		return new ZarrV3DatasetAttributes(dimensions, chunkAttrs,
				dType, fillValue, defaultDimensionNames(dimensions.length),
				replaceBlockCodec(datasetAttributes.getBlockCodecInfo(), dType, fillValue),
				datasetAttributes.getDatasetCodecInfos(),
				datasetAttributes.getDataCodecInfos());
	}

	private static BlockCodecInfo replaceBlockCodec(final BlockCodecInfo codecInfo,
			ZarrV3DataType dType,
			final String fillValue) {

		// return null so that the DatasetAttribute's default block codec is used
		if (codecInfo instanceof N5BlockCodecInfo)
			return new ZarrRawBlockCodecInfo(ByteOrder.nativeOrder());
		else
			return codecInfo;
	}

	public String relativeBlockPath(long... gridPosition) {

		return chunkAttributes.getChunkPath(gridPosition);
	}

	/**
	 * Returns a copy of these {@code ZarrV3DatasetAttributes} with the given
	 * {@code dimensions} (in N5 order). Everything else (chunk grid, chunk key
	 * encoding, data type, fill value, dimension names, codecs) is kept.
	 */
	@Override
	public ZarrV3DatasetAttributes withDimensions(final long[] dimensions) {

		if (dimensions.length != getNumDimensions())
			throw new IllegalArgumentException("Expected " + getNumDimensions() + " dimensions, but got " + dimensions.length);
		return new ZarrV3DatasetAttributes(
				dimensions.clone(),
				chunkAttributes,
				zarrDataType,
				fillValue.isJsonNull() ? null : fillValue.getAsString(),
				dimensionNames,
				getBlockCodecInfo(),
				getDatasetCodecInfos(),
				getDataCodecInfos());
	}

	@Deprecated
	public Compression getCompression() {

		// if we have a Compression instance return it
		final Optional<DataCodecInfo> compressionOpt = Arrays.stream(getDataCodecInfos())
				.filter(it -> it instanceof Compression)
				.findFirst();

		if (compressionOpt.isPresent())
			return (Compression)compressionOpt.get();

		// but not every Compression is a DataCodecInfo, so
		// convert from a DataCodecInfo to a Compression if possible
		return Arrays.stream(getDataCodecInfos())
				.filter(it -> it instanceof DataCodecInfo )
				.map(it -> ZarrV3Compressor.codecToCompression(it))
				.findFirst()
				.orElse(new RawCompression());
	}

	private static JsonElement parseFillValue(String fillValue, DataType dtype) {

		if (fillValue == null || fillValue.isEmpty())
			return JsonNull.INSTANCE;

		// Long is more than Double, so try that first
		try {
			return new JsonPrimitive(Long.parseLong(fillValue));
		} catch (final NumberFormatException ignore) {}

		try {
			// try Double next
			return new JsonPrimitive(Double.parseDouble(fillValue));
		} catch (final NumberFormatException ignore) {}

		// will fall through here if fillValue is a double or float
		// encoded as a String or if fillValue is an object
		return new Gson().toJsonTree(fillValue);
	}

	public ChunkAttributes getChunkAttributes() {

		return chunkAttributes;
	}

	public ZarrV3DataType getDType() {

		return zarrDataType;
	}

	public int getZarrFormat() {

		return ZARR_3_VERSION.getMajor();
	}

	public String getFillValue() {

		return fillValue.getAsString();
	}

	public String[] getDimensionNames() {

		return dimensionNames;
	}

	public byte[] getFillBytes() {

		return fillBytes != null ? fillBytes : new byte[8];
	}

	@Override
	public NodeType getType() {

		return NodeType.ARRAY;
	}

	public static JsonAdapter jsonAdapter = new JsonAdapter();

	static NameConfigAdapter<CodecInfo> codecAdapter = NameConfigAdapter.getJsonAdapter(CodecInfo.class);

	public static class JsonAdapter implements JsonDeserializer<ZarrV3DatasetAttributes>, JsonSerializer<ZarrV3DatasetAttributes> {

		@Override
		public ZarrV3DatasetAttributes deserialize(JsonElement json, Type typeOfT, JsonDeserializationContext context) {

			final JsonObject obj = json.getAsJsonObject();
			final int zarrFormat = getRequired(obj, ZARR_FORMAT_KEY).getAsInt();
			if (zarrFormat != ZARR_3_VERSION.getMajor())
				throw new JsonParseException("Invalid " + ZARR_FORMAT_KEY + ": " + zarrFormat);

			final String nodeType = getRequired(obj, NODE_TYPE_KEY).getAsString();
			if (!nodeType.equals(NodeType.ARRAY.toString()))
				throw new JsonParseException("Invalid " + NODE_TYPE_KEY + ": " + obj.get(NODE_TYPE_KEY));

			final CodecInfo[] codecs = context.deserialize(getRequired(obj, CODEC_KEY), CodecInfo[].class);
			if (Arrays.asList(codecs).contains(null))
				throw new JsonParseException("Invalid " + CODEC_KEY + ": " + obj.get(CODEC_KEY));
			final CodecParser parsedCodecs = new CodecParser(codecs);
			final DatasetCodecInfo[] datasetCodecs = simplifyDatasetCodecs(parsedCodecs.datasetCodecInfos);
			final BlockCodecInfo blockCodec = parsedCodecs.blockCodecInfo;
			final DataCodecInfo[] dataCodecs = parsedCodecs.dataCodecInfos;
			if (blockCodec == null)
				throw new JsonParseException("Missing array-to-bytes codec in " + CODEC_KEY + ": " + obj.get(CODEC_KEY));

			final String typestr = getRequired(obj, DATA_TYPE_KEY).getAsString();
			final ZarrV3DataType dataType = ZarrV3DataType.valueOf(typestr.toLowerCase());

			final long[] dimensions = context.deserialize(getRequired(obj, SHAPE_KEY), long[].class);
			final String[] dimensionNames = context.deserialize(obj.get(DIMENSION_NAMES_KEY), String[].class);

			ArrayUtils.reverse(dimensions); // c- to f-order
			ArrayUtils.reverse(dimensionNames); // c- to f-order

			getRequired(obj, CHUNK_GRID_KEY);
			getRequired(obj, CHUNK_KEY_ENCODING_KEY);
			final ChunkAttributes chunkAttributes = context.deserialize(obj, ChunkAttributes.class);
			if (chunkAttributes.getGrid() == null)
				throw new JsonParseException("Invalid " + CHUNK_GRID_KEY + ": " + obj.get(CHUNK_GRID_KEY));
			if (chunkAttributes.getKeyEncoding() == null)
				throw new JsonParseException("Invalid " + CHUNK_KEY_ENCODING_KEY + ": " + obj.get(CHUNK_KEY_ENCODING_KEY));

			return new ZarrV3DatasetAttributes(
					dimensions,
					chunkAttributes,
					dataType,
					getRequired(obj, FILL_VALUE_KEY).getAsString(),
					dimensionNames,
					blockCodec,
					datasetCodecs,
					dataCodecs);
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
		public JsonElement serialize(ZarrV3DatasetAttributes src, Type typeOfSrc, JsonSerializationContext context) {

			final JsonObject jsonObject = new JsonObject();
			jsonObject.addProperty(ZarrV3Node.NODE_TYPE_KEY, ZarrV3Node.NodeType.ARRAY.toString());
			jsonObject.addProperty(ZARR_FORMAT_KEY, src.getZarrFormat());

			final JsonElement shapeArray = context.serialize(src.getDimensions());
			jsonObject.add(SHAPE_KEY, reverseJsonArray(shapeArray));

			final JsonObject chunkAttrs = context.serialize(src.chunkAttributes).getAsJsonObject();
			chunkAttrs.entrySet().forEach(entry -> jsonObject.add(entry.getKey(), entry.getValue()));

			jsonObject.add(DATA_TYPE_KEY, context.serialize(src.getDType().toString()));

			jsonObject.add(FILL_VALUE_KEY, src.fillValue);

			final String[] dimNames = src.getDimensionNames();
			if( dimNames != null ) {
				final JsonElement dimNamesArray = context.serialize(src.getDimensionNames());
				jsonObject.add(DIMENSION_NAMES_KEY, reverseJsonArray(dimNamesArray));
			}

			jsonObject.add(CODECS_KEY, serializeCodecs(CodecParser.concatenateCodecs(src), CodecInfo[].class, context));
			return jsonObject;
		}

		private JsonArray serializeCodecs( CodecInfo[] codecs, Type typeOfSrc, JsonSerializationContext context ) {

			JsonArray array = new JsonArray(codecs.length);
			for( CodecInfo c : codecs)
				array.add(codecAdapter.serialize(c, typeOfSrc, context));

			return array;
		}

		private static JsonArray reverseJsonArray(JsonElement paramJson) {

			final JsonArray reversedJson = new JsonArray(paramJson.getAsJsonArray().size());
			for (int i = paramJson.getAsJsonArray().size() - 1; i >= 0; i--) {
				reversedJson.add(paramJson.getAsJsonArray().get(i));
			}
			return reversedJson;
		}

		/**
		 * Returns a simplified set of {@link DatasetCodecInfo}s.
		 * <p>
		 * <ol>
		 * 	<li>Combines any adjacent {@link TransposeCodecInfo}s.</li>
		 * 	<li>Removes the resulting TransposeCodec if it is the identity.</li>
		 * </ol>
		 * Simplification only applies when every codec is a {@link ZarrTransposeCodecInfo}.
		 * Any other dataset codec (for example {@code scale_offset} or {@code cast_value})
		 * is passed through untouched, since dropping it would silently return encoded
		 * values as if they were raw.
		 *
		 * @param datasetCodecs
		 *            the input codecs
		 * @return the simplified codecs
		 */
		private static DatasetCodecInfo[] simplifyDatasetCodecs(DatasetCodecInfo[] datasetCodecs) {

			for (int i = 0; i < datasetCodecs.length; i++)
				if (!(datasetCodecs[i] instanceof TransposeCodecInfo))
					return datasetCodecs;

			TransposeCodecInfo[] transposeCodecs = new TransposeCodecInfo[datasetCodecs.length];
			for( int i = 0; i < datasetCodecs.length; i++ )
				transposeCodecs[i] = (TransposeCodecInfo)datasetCodecs[i];

			TransposeCodecInfo info = TransposeCodecInfo.concatenate(transposeCodecs);
			if (info == null || TransposeCodec.isIdentity(info.getOrder()))
				return new DatasetCodecInfo[0];
			else
				return new DatasetCodecInfo[]{info};
		}

	}

	public static final ByteOrderAdapter byteOrderAdapter = new ByteOrderAdapter();

	public static class ByteOrderAdapter implements JsonDeserializer<ByteOrder>, JsonSerializer<ByteOrder> {

		@Override
		public JsonElement serialize(ByteOrder src, Type typeOfSrc, JsonSerializationContext context) {

			if( src == ByteOrder.BIG_ENDIAN)
				 return new JsonPrimitive("big");
			else
				 return new JsonPrimitive("little");
		}

		@Override
		public ByteOrder deserialize(JsonElement json, Type typeOfT, JsonDeserializationContext context) throws JsonParseException {

			if( json.getAsString().equals("big"))
				return ByteOrder.BIG_ENDIAN;
			else if( json.getAsString().equals("little"))
				return ByteOrder.LITTLE_ENDIAN;

			return null;
		}
	}

	/**
	 * The codecs in the order zarr lists them: array-to-array (the dataset
	 * codecs), then array-to-bytes (the block codec), then bytes-to-bytes (the
	 * data codecs).
	 */
	private static CodecInfo[] concatenateCodecs(ZarrV3DatasetAttributes attributes) {

		final DatasetCodecInfo[] datasetCodecs = attributes.getDatasetCodecInfos();
		final DataCodecInfo[] dataCodecs = attributes.getDataCodecInfos();

		final CodecInfo[] codecs = new CodecInfo[datasetCodecs.length + 1 + dataCodecs.length];
		System.arraycopy(datasetCodecs, 0, codecs, 0, datasetCodecs.length);
		codecs[datasetCodecs.length] = attributes.getBlockCodecInfo();
		System.arraycopy(dataCodecs, 0, codecs, datasetCodecs.length + 1, dataCodecs.length);
		return codecs;
	}

	public static Builder builder(final long[] dimensions, final DataType dataType) {

		return new Builder(dimensions, dataType);
	}

	public static Builder builder(DatasetAttributes attributes) {

		return new Builder(attributes);
	}

	/**
	 * Builder for constructing {@link ZarrV3DatasetAttributes} instances.
	 * <p>
	 * Required parameters are {@code shape} and {@code dataType}, which must be
	 * provided via the constructor. All other parameters have sensible defaults.
	 * <p>
	 * Example usage:
	 * <pre>{@code
	 * ZarrV3DatasetAttributes attrs = new ZarrV3DatasetAttributes.Builder(
	 *         new long[]{100, 100, 100}, DataType.FLOAT32)
	 *     .blockSize(new int[]{32, 32, 32})
	 *     .fillValue("0.0")
	 *     .compression(new GzipCompression())
	 *     .build();
	 * }</pre>
	 */
	public static class Builder extends DatasetAttributes.Builder {

		// Required parameters
		private final long[] dimensions;
		private final ZarrV3DataType dataType;

		// Optional parameters with defaults
		private int[] blockSize;
		private String fillValue = "0";
		private String[] dimensionNames;
		private String dimensionSeparator = "/";
		private ChunkKeyEncoding chunkKeyEncoding;
		private BlockCodecInfo blockCodecInfo;
		private DatasetCodecInfo[] datasetCodecInfos;
		private DataCodecInfo[] dataCodecInfos = new DataCodecInfo[0];
		private DataCodecInfo[] shardIndexDataCodecInfos = new DataCodecInfo[0];

		// For sharding
		private int[] chunkSize;

		/**
		 * Creates a new builder with the required parameters.
		 *
		 * @param dimensions the dimensions of the array
		 * @param dataType the N5 data type
		 */
		public Builder(final long[] dimensions, final DataType dataType) {


			super(dimensions, dataType);
			this.dimensions = dimensions.clone();
			this.dataType = ZarrV3DataType.fromDataType(dataType);
			this.blockSize = defaultChunkShape(dimensions);
		}

		/**
		 * Creates a new builder with the required parameters.
		 *
		 * @param dimensions the dimensions of the array
		 * @param dataType the Zarr v3 data type
		 */
		public Builder(final long[] dimensions, final ZarrV3DataType dataType) {

			super(dimensions, dataType.getDataType());
			this.dimensions = dimensions.clone();
			this.dataType = dataType;
			this.blockSize = defaultChunkShape(dimensions);
		}

		public Builder(final DatasetAttributes attributes) {

			super( attributes.getDimensions(), attributes.getDataType());
			this.dimensions = attributes.getDimensions();
			this.dataType = ZarrV3DataType.fromDataType(attributes.getDataType());
			dataCodecInfos(attributes.getDataCodecInfos());
			if (attributes.isSharded()) {
				chunkSize(attributes.getChunkSize());
				blockSize(attributes.getBlockSize());
			} else {
				blockSize(attributes.getBlockSize());
			}
		}

		/**
		 * Sets the shard shape (block size).
		 *
		 * @param blockSize the shard dimensions
		 * @return this builder
		 */
		public Builder blockSize(final int[] blockSize) {

			this.blockSize = blockSize.clone();
			return this;
		}

		/**
		 * Sets the chunk shape for sharded arrays.
		 * When set, chunks will be grouped into shards of {@link #blockSize}.
		 *
		 * @param chunkSize the shard dimensions
		 * @return this builder
		 */
		public Builder chunkSize(final int[] chunkSize) {

			validateLength("chunk size", chunkSize.length);
			validateBlockChunkSize(blockSize, chunkSize);

			this.chunkSize = chunkSize.clone();
			return this;
		}

		private void validateBlockChunkSize(final int[] blockSize, final int[] chunkSize) {

			if (blockSize != null && chunkSize != null) {
				for (int i = 0; i < chunkSize.length; i++) {
					if (chunkSize[i] > blockSize[i])
						throw new IllegalArgumentException(
								String.format("index %d: chunk size (%d) is greater than block size (%d)",
										i, chunkSize[i], blockSize[i]));
				}
			}
		}

		private void validateLength(final String name, final int length) {
			if (length != dimensions.length)
				throw new IllegalArgumentException(name + " must be same length as dimensions (" +
						+dimensions.length + ") but is (" + length + ")");
		}

		/**
		 * Sets the fill value for uninitialized chunks.
		 *
		 * @param fillValue the fill value as a string
		 * @return this builder
		 */
		public Builder fillValue(final String fillValue) {

			this.fillValue = fillValue;
			return this;
		}

		/**
		 * Sets the dimension names.
		 *
		 * @param dimensionNames the names for each dimension
		 * @return this builder
		 */
		public Builder dimensionNames(final String[] dimensionNames) {

			this.dimensionNames = dimensionNames.clone();
			return this;
		}

		/**
		 * Sets the dimension separator used in chunk keys.
		 *
		 * @param dimensionSeparator the separator (must be "/" or ".")
		 * @return this builder
		 */
		public Builder dimensionSeparator(final String dimensionSeparator) {

			this.dimensionSeparator = dimensionSeparator;
			return this;
		}

		/**
		 * Sets the chunk key encoding.
		 *
		 * @param chunkKeyEncoding the chunk key encoding
		 * @return this builder
		 */
		public Builder chunkKeyEncoding(final ChunkKeyEncoding chunkKeyEncoding) {

			this.chunkKeyEncoding = chunkKeyEncoding;
			return this;
		}

		/**
		 * Sets the compression codec.
		 *
		 * @param compression the compression to use
		 * @return this builder
		 */
		public Builder compression(final Compression compression) {

			if (compression != null && !(compression instanceof RawCompression)) {
				this.dataCodecInfos = new DataCodecInfo[]{compression};
			}
			return this;
		}

		/**
		 * Sets the block codec info.
		 *
		 * @param blockCodecInfo the block codec
		 * @return this builder
		 */
		public Builder blockCodecInfo(final BlockCodecInfo blockCodecInfo) {

			this.blockCodecInfo = blockCodecInfo;
			return this;
		}

		/**
		 * Sets the dataset codec infos.
		 *
		 * @param datasetCodecInfos the dataset codecs
		 * @return this builder
		 */
		public Builder datasetCodecInfos(final DatasetCodecInfo... datasetCodecInfos) {

			this.datasetCodecInfos = datasetCodecInfos;
			return this;
		}

		/**
		 * Sets the data codec infos (e.g., compression).
		 *
		 * @param dataCodecInfos the data codecs
		 * @return this builder
		 */
		public Builder dataCodecInfos(final DataCodecInfo... dataCodecInfos) {

			this.dataCodecInfos = dataCodecInfos;
			return this;
		}

		/**
		 * Sets the data codec infos for the shard index;
		 *
		 * @param shardIndexDataCodecInfos the data codecs
		 * @return this builder
		 */
		public Builder shardIndexDataCodecInfos(final DataCodecInfo... shardIndexDataCodecInfos) {

			this.shardIndexDataCodecInfos = shardIndexDataCodecInfos;
			return this;
		}

		/**
		 * Builds the {@link ZarrV3DatasetAttributes} instance.
		 *
		 * @return the constructed dataset attributes
		 */
		public ZarrV3DatasetAttributes build() {

			// Resolve dimension names
			final String[] resolvedDimensionNames = dimensionNames != null
					? dimensionNames
					: defaultDimensionNames(dimensions.length);

			// Resolve chunk key encoding
			final ChunkKeyEncoding resolvedChunkKeyEncoding = chunkKeyEncoding != null
					? chunkKeyEncoding
					: new DefaultChunkKeyEncoding(dimensionSeparator);


			// Determine if sharding is enabled
			if (blockSize != null && chunkSize != null) {
				// if both blockSize and chunkSize are specified, the dataset is sharded
				final int[] innerBlockSize = chunkSize;

				// Sharded configuration
				final BlockCodecInfo resolvedBlockCodecInfo = blockCodecInfo != null
						? blockCodecInfo
						: defaultShardCodecInfo(innerBlockSize, dataCodecInfos, shardIndexDataCodecInfos);

				// For sharding, the outer chunk is the shard size
				return new ZarrV3DatasetAttributes(
						dimensions,
						blockSize,
						dataType,
						fillValue,
						resolvedDimensionNames,
						resolvedChunkKeyEncoding,
						resolvedBlockCodecInfo,
						datasetCodecInfos);
			} else {
				// one or both of blockSize or chunkSize is null.
				// either one sets the block size
				final int[] resolvedBlockSize;
				if( chunkSize != null )
					resolvedBlockSize = chunkSize;
				else if( blockSize != null )
					resolvedBlockSize = blockSize;
				else
					resolvedBlockSize = defaultChunkShape(dimensions);

				// Non-sharded configuration
				final BlockCodecInfo resolvedBlockCodecInfo = blockCodecInfo != null
						? blockCodecInfo
						: new ZarrRawBlockCodecInfo();

				return new ZarrV3DatasetAttributes(
						dimensions,
						resolvedBlockSize,
						dataType,
						fillValue,
						resolvedDimensionNames,
						resolvedChunkKeyEncoding,
						resolvedBlockCodecInfo,
						datasetCodecInfos,
						dataCodecInfos);
			}
		}
	}

	@Override
	public String toString() {
		return new StringJoiner(", ", ZarrV3DatasetAttributes.class.getSimpleName() + "[", "]")
				.add("chunkAttributes=" + chunkAttributes)
				.add("zarrDataType=" + zarrDataType)
				.add("fillValue=" + fillValue)
				.add("dimensionNames=" + Arrays.toString(dimensionNames))
				.add("fillBytes=" + Arrays.toString(fillBytes))
				.add("super=" + super.toString())
				.toString();
	}
}
