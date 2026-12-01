package org.janelia.saalfeldlab.n5.zarr;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import java.util.Arrays;
import java.util.StringJoiner;
import org.apache.commons.lang3.ArrayUtils;
import org.janelia.saalfeldlab.n5.Compression;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.codec.BlockCodec;
import org.janelia.saalfeldlab.n5.codec.BlockCodecInfo;
import org.janelia.saalfeldlab.n5.codec.DatasetCodec;
import org.janelia.saalfeldlab.n5.codec.DatasetCodecInfo;
import org.janelia.saalfeldlab.n5.codec.PadCodec;
import org.janelia.saalfeldlab.n5.shard.DatasetAccess;
import org.janelia.saalfeldlab.n5.shard.DefaultDatasetAccess;
import org.janelia.saalfeldlab.n5.shard.Nesting.NestedGrid;
import org.janelia.saalfeldlab.n5.zarr.codec.ZarrRawBlockCodecInfo;

import static org.janelia.saalfeldlab.n5.zarr.ZarrVersion.ZARR_2_VERSION;

/**
 * @author Stephan Saalfeld &lt;saalfelds@janelia.hhmi.org&gt;
 *
 */
public final class ZarrDatasetAttributes extends DatasetAttributes {

	protected final ZArrayAttributes zarray;
	protected final transient byte[] fillBytes;

	public ZarrDatasetAttributes(final ZArrayAttributes zarray) {
		super(
				dimensionsFromZArray(zarray),
				blockSizeFromZArray(zarray),
				zarray.getDType().getDataType(),
				toJson(fillValueFromJson(zarray.fillValue)),
				new ZarrRawBlockCodecInfo(zarray.getDType().getOrder()),
				(DatasetCodecInfo[])null,
				zarray.getCompressor().getCompression()
		);
		this.zarray = zarray;
		this.fillBytes = zarray.getDType().createFillBytes(fillValueFromJson(zarray.fillValue));
	}

	public ZarrDatasetAttributes(
			final long[] dimensions,
			final int[] blockSize,
			final DType dType,
			final Compression compression,
			final boolean isRowMajor,
			final String fill_value,
			final String dimensionSeparator ) {

		super(dimensions, blockSize, dType.getDataType(),
				toJson(fill_value),
				new ZarrRawBlockCodecInfo(dType.getOrder()),
				(DatasetCodecInfo[])null, compression);

		this.zarray = createZArrayAttributes(dType, dimensionSeparator, isRowMajor ? 'C' : 'F', this);
		this.fillBytes = dType.createFillBytes(fill_value);
	}

	public ZarrDatasetAttributes(
			final long[] dimensions,
			final int[] blockSize,
			final DType dType,
			final Compression compression,
			final boolean isRowMajor,
			final String fill_value) {

		this( dimensions, blockSize, dType, compression, isRowMajor, fill_value, ".");
	}

	private static JsonElement toJson(String jsonString) {
		return new Gson().toJsonTree(jsonString);
	}

	/**
	 * Creates a dataset access that pads edge chunks with the fill value before
	 * the other codecs run, as Zarr requires.paddedRawBlockCodecInfoFromZArray
	 * <p>
	 * Called from the {@link DatasetAttributes} constructor, before this
	 * class's fields are assigned, so it may only use state set by the super
	 * constructor.
	 */
	@Override
	protected DatasetAccess<?> createDatasetAccess() {

		final NestedGrid grid = createGrid(this);
		// DType(DataType) is big-endian, which is the byte order PadCodec reads
		final byte[] padFillBytes = new DType(getDataType()).createFillBytes(fillValueFromJson(getDefaultValue()));

		// prepend innermost with pad codec
		final BlockCodec<?>[] blockCodecs = createBlockCodecs(this, grid);
		blockCodecs[0] = DatasetCodec.concatenate(
				new PadCodec<>(grid.getBlockSize(0), getDataType(), padFillBytes),
				blockCodecs[0]);

		return new DefaultDatasetAccess<>(grid, blockCodecs);
	}

	@Override
	protected BlockCodecInfo defaultBlockCodecInfo() {

		// called from the DatasetAttributes constructor, before zarray is assigned
		return new ZarrRawBlockCodecInfo(new DType(getDataType()).getOrder());
	}

	public ZArrayAttributes getZArrayAttributes() {
		return zarray;
	}

	/**
	 * Returns a copy of these {@code ZarrDatasetAttributes} with the given
	 * {@code dimensions} (in N5 order). Everything else in .zarray (chunks,
	 * dtype, compressor, fill value, order, dimension separator, filters) is
	 * kept.
	 */
	@Override
	public ZarrDatasetAttributes withDimensions(final long[] dimensions) {

		if (dimensions.length != getNumDimensions())
			throw new IllegalArgumentException("Expected " + getNumDimensions() + " dimensions, but got " + dimensions.length);
		final long[] shape = dimensions.clone();
		if (isRowMajor())
			ArrayUtils.reverse(shape);
		return new ZarrDatasetAttributes(new ZArrayAttributes(
				zarray.getZarrFormat(),
				shape,
				zarray.getChunks().clone(),
				zarray.getDType(),
				zarray.getCompressor(),
				zarray.getFillValueJson(),
				zarray.getOrder(),
				zarray.getDimensionSeparator(),
				zarray.getFilters()));
	}

	public boolean isRowMajor() {

		return zarray.order == 'C';
	}

	public DType getDType() {

		return zarray.getDType();
	}

	/**
	 * @return {@code String} representation of the "fill_value" attribute.
	 */
	public String getFillValue() {

		return zarray.getFillValue();
	}

	public byte[] getFillBytes() {

		return fillBytes;
	}

	public String getDimensionSeparator() {
		return zarray.getDimensionSeparator();
	}

	public String relativeBlockPath(long... gridPosition) {

		final StringBuilder pathStringBuilder = new StringBuilder();
		final String dimensionSeparator = getDimensionSeparator();
		if (isRowMajor()) {
			pathStringBuilder.append(gridPosition[gridPosition.length - 1]);
			for (int i = gridPosition.length - 2; i >= 0; --i) {
				pathStringBuilder.append(dimensionSeparator);
				pathStringBuilder.append(gridPosition[i]);
			}
		} else {
			pathStringBuilder.append(gridPosition[0]);
			for (int i = 1; i < gridPosition.length; ++i) {
				pathStringBuilder.append(dimensionSeparator);
				pathStringBuilder.append(gridPosition[i]);
			}
		}

		return pathStringBuilder.toString();
	}

	private static boolean isRowMajor(final ZArrayAttributes zarray) {
		return zarray.order == 'C';
	}

	private static long[] dimensionsFromZArray(final ZArrayAttributes zarray) {

		final long[] shape = zarray.getShape().clone();
		if (isRowMajor(zarray)) {
			ArrayUtils.reverse(shape);
		}
		return shape;
	}

	private static int[] blockSizeFromZArray(final ZArrayAttributes zarray) {

		final int[] chunks = zarray.getChunks().clone();
		if (isRowMajor(zarray)) {
			ArrayUtils.reverse(chunks);
		}
		return chunks;
	}

	private static String fillValueFromJson(final JsonElement fillValue) {
		return fillValue == null || fillValue.isJsonNull() ? null : fillValue.getAsString();
	}

	public static ZArrayAttributes createZArrayAttributes(final String dimensionSeparator, final DatasetAttributes datasetAttributes) {

		return createZArrayAttributes(new DType(datasetAttributes.getDataType()), dimensionSeparator, 'C', datasetAttributes);
	}

	public static ZArrayAttributes createZArrayAttributes(final DType dType, final String dimensionSeparator, char order, final DatasetAttributes datasetAttributes) {

		if (datasetAttributes instanceof ZarrDatasetAttributes) {
			final ZArrayAttributes zarray = ((ZarrDatasetAttributes)datasetAttributes).getZArrayAttributes();
			if (zarray != null)
				return zarray;
		}

		final long[] shape = datasetAttributes.getDimensions().clone();
		final int[] chunks = datasetAttributes.getBlockSize().clone();

		// datasetAttributes has shape and chunks in F-order.
		// If we want ZArrayAttributes with C-order, reverse
		if (order == 'C') {
			ArrayUtils.reverse(shape);
			ArrayUtils.reverse(chunks);
		}

		final ZArrayAttributes zArrayAttributes = new ZArrayAttributes(
				ZARR_2_VERSION.getMajor(),
				shape,
				chunks,
				dType,
				ZarrCompressor.fromCompression(datasetAttributes.getCompression()),
				datasetAttributes.getDefaultValue(),
				order,
				dimensionSeparator,
				dType.getFilters());

		return zArrayAttributes;
	}

	@Override
	public String toString() {
		return new StringJoiner(", ", ZarrDatasetAttributes.class.getSimpleName() + "[", "]")
				.add("zarray=" + zarray)
				.add("fillBytes=" + Arrays.toString(fillBytes))
				.add("super=" + super.toString())
				.toString();
	}
}
