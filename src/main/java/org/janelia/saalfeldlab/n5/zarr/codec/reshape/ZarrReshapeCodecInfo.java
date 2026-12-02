package org.janelia.saalfeldlab.n5.zarr.codec.reshape;

import java.util.Arrays;

import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.N5Exception;
import org.janelia.saalfeldlab.n5.codec.DatasetCodec;
import org.janelia.saalfeldlab.n5.codec.DatasetCodecInfo;
import org.janelia.saalfeldlab.n5.codec.SourceBlockSize;
import org.janelia.saalfeldlab.n5.codec.reshape.ReshapeCodecInfo;
import org.janelia.saalfeldlab.n5.codec.reshape.ReshapeEntry;
import org.janelia.saalfeldlab.n5.serialization.NameConfig;

/**
 * Zarr's <a href=
 * "https://github.com/zarr-developers/zarr-extensions/blob/main/codecs/reshape/README.md">reshape
 * codec</a>.
 * <p>
 * The {@code shape} configuration is stored exactly as Zarr specifies it, in
 * C-order: entries list output dimensions slowest to fastest, and input
 * dimension indices refer to the Zarr (C-order) dimensions of the chunk.
 * <p>
 * N5 lists dimensions in the reverse (F-) order. Since a reshape preserves the
 * raveled element order, and C-order raveling of a Zarr chunk is F-order
 * raveling of the same chunk in N5, the equivalent N5 reshape is obtained by
 * reversing the entries and mapping every input dimension index {@code d} to
 * {@code n - 1 - d}, where {@code n} is the number of input dimensions (see
 * {@link ReshapeEntry#reverseDimensions(ReshapeEntry[], int)}). That requires
 * {@code n}, which is only known once the codec is used, so the conversion to
 * an n5 {@link ReshapeCodecInfo} happens when it is needed.
 * <p>
 * Example: for a Zarr chunk of shape {@code [5, 4, 4]} (N5 {@code [4, 4, 5]}),
 * Zarr {@code of(dims(0), dims(1, 2))} (JSON {@code [[0], [1, 2]]}, shape
 * {@code [5, 16]}) is N5 {@code [[0, 1], [2]]} (shape {@code [16, 5]}).
 */
@NameConfig.Prefix("data-codec")
@NameConfig.Name(value = ZarrReshapeCodecInfo.TYPE)
public class ZarrReshapeCodecInfo implements DatasetCodecInfo {

	public static final String TYPE = "reshape";

	@NameConfig.Parameter
	private ReshapeEntry[] shape;

	public ZarrReshapeCodecInfo() {
		// for serialization
	}

	/**
	 * @param shape
	 *            the reshape configuration in Zarr (C-order) convention
	 * @throws N5Exception
	 *             if the configuration is invalid
	 */
	public ZarrReshapeCodecInfo(final ReshapeEntry[] shape) {

		this.shape = shape.clone();
		// the order-independent constraints are the same in both conventions
		ReshapeEntry.validate(this.shape);
	}

	/**
	 * Creates a reshape from entries in Zarr (C-order) convention, one per
	 * output dimension.
	 *
	 * @param shape
	 *            the reshape configuration
	 * @return the reshape codec info
	 * @throws N5Exception
	 *             if the configuration is invalid
	 */
	public static ZarrReshapeCodecInfo of(final ReshapeEntry... shape) {

		return new ZarrReshapeCodecInfo(shape);
	}

	@Override
	public String getType() {

		return TYPE;
	}

	/**
	 * @return the shape configuration in Zarr (C-order) convention (a copy of
	 *         the array; entries are immutable)
	 */
	public ReshapeEntry[] getShape() {

		return shape.clone();
	}

	/**
	 * Converts this Zarr reshape to the equivalent n5 reshape for inputs with
	 * {@code numInputDimensions} dimensions.
	 *
	 * @param numInputDimensions
	 *            the number of dimensions of the blocks the codec receives
	 * @return the equivalent n5 reshape
	 */
	public ReshapeCodecInfo toN5(final int numInputDimensions) {

		try {
			ReshapeEntry.validate(shape);
			return ReshapeCodecInfo.of(ReshapeEntry.reverseDimensions(shape, numInputDimensions));
		} catch (final N5Exception e) {
			throw new N5Exception("Invalid zarr reshape " + this + ": " + e.getMessage(), e);
		}
	}

	@Override
	public int[] encodedBlockSize(final int[] blockSize) {

		return toN5(blockSize.length).encodedBlockSize(blockSize);
	}

	@Override
	public DatasetCodec<?, ?> create(final DatasetAttributes attributes) {

		return create(attributes, attributes.getDataType());
	}

	@Override
	public DatasetCodec<?, ?> create(final DatasetAttributes attributes, final DataType sourceDataType) {

		return toN5(attributes.getNumDimensions()).create(attributes, sourceDataType);
	}

	@Override
	public DatasetCodec<?, ?> create(final DatasetAttributes attributes, final DataType sourceDataType,
			final SourceBlockSize sourceBlockSize) {

		return toN5(sourceBlockSize.full().length).create(attributes, sourceDataType, sourceBlockSize);
	}

	@Override
	public boolean equals(final Object obj) {

		return obj instanceof ZarrReshapeCodecInfo && Arrays.equals(shape, ((ZarrReshapeCodecInfo)obj).shape);
	}

	@Override
	public int hashCode() {

		return Arrays.hashCode(shape);
	}

	@Override
	public String toString() {

		return TYPE + Arrays.toString(shape);
	}
}
