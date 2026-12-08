package org.janelia.saalfeldlab.n5.zarr.v3.codecs;

import static org.janelia.saalfeldlab.n5.codec.reshape.ReshapeEntry.dims;
import static org.junit.Assert.assertArrayEquals;

import java.util.Random;
import java.util.function.UnaryOperator;

import org.janelia.saalfeldlab.n5.DataBlock;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.IntArrayDataBlock;
import org.janelia.saalfeldlab.n5.codec.BlockCodecInfo;
import org.janelia.saalfeldlab.n5.codec.DataCodecInfo;
import org.janelia.saalfeldlab.n5.codec.DatasetCodecInfo;
import org.janelia.saalfeldlab.n5.codec.N5BlockCodecInfo;
import org.janelia.saalfeldlab.n5.codec.SourceBlockSize;
import org.janelia.saalfeldlab.n5.codec.reshape.ReshapeCodecInfo;
import org.janelia.saalfeldlab.n5.shard.DatasetAccess;
import org.janelia.saalfeldlab.n5.shard.PositionValueAccess;
import org.janelia.saalfeldlab.n5.shard.TestPositionValueAccess;
import org.janelia.saalfeldlab.n5.zarr.codec.transpose.TransposeCodecInfo;
import org.junit.Ignore;
import org.junit.Test;

/**
 * Reshape chained with transpose. The rest of the reshape tests live in n5
 * ({@code org.janelia.saalfeldlab.n5.codec.reshape.ReshapeCodecTests}); these
 * are here because {@link TransposeCodecInfo} is part of n5-zarr.
 */
public class ReshapeCodecTests {

	private static final Random random = new Random(4321);

	@Test
	public void roundTripReshapeThenTranspose() {

		// transpose sees the reshaped (2D) block
		final long[] dimensions = {4, 3, 5};
		final int[] chunkSize = {4, 3, 5};
		final ReshapeAttributes attributes = new ReshapeAttributes(dimensions, chunkSize, DataType.INT32,
				new N5BlockCodecInfo(), ReshapeCodecInfo.of(dims(0, 1), dims(2)),
				new TransposeCodecInfo(new int[]{1, 0}));

		roundTripAllChunks(attributes, dimensions, chunkSize, true);
	}

	@Ignore("TransposeCodec.encode returns blocks with the decoded (unpermuted) size, so a following reshape "
			+ "sees the wrong shape. Enable once the transpose encoded-size fix lands.")
	@Test
	public void roundTripTransposeThenReshape() {

		final long[] dimensions = {4, 3, 5};
		final int[] chunkSize = {4, 3, 5};
		// transpose [4, 3, 5] -> [3, 5, 4], then merge the first two dimensions -> [15, 4]
		final ReshapeAttributes attributes = new ReshapeAttributes(dimensions, chunkSize, DataType.INT32,
				new N5BlockCodecInfo(), new TransposeCodecInfo(new int[]{1, 2, 0}),
				ReshapeCodecInfo.of(dims(0, 1), dims(2)));

		roundTripAllChunks(attributes, dimensions, chunkSize, true);
	}

	/*
	 * helpers
	 */

	private static void roundTripAllChunks(final ReshapeAttributes attributes, final long[] dimensions,
			final int[] chunkSize, final boolean cropEdges) {

		final PositionValueAccess store = new TestPositionValueAccess();
		final DatasetAccess<int[]> access = attributes.getDatasetAccess();

		final int n = dimensions.length;
		final long[] gridSize = new long[n];
		long numChunks = 1;
		for (int d = 0; d < n; ++d) {
			gridSize[d] = (dimensions[d] + chunkSize[d] - 1) / chunkSize[d];
			numChunks *= gridSize[d];
		}

		final SourceBlockSize cropped = SourceBlockSize.of(dimensions, chunkSize, UnaryOperator.identity());
		final DataBlock<?>[] written = new DataBlock[(int)numChunks];
		for (int i = 0; i < numChunks; ++i) {
			final long[] gridPosition = gridPosition(i, gridSize);
			final int[] size = cropEdges ? cropped.at(gridPosition) : chunkSize.clone();
			final DataBlock<int[]> block = randomIntBlock(size, gridPosition);
			written[i] = new IntArrayDataBlock(size.clone(), gridPosition.clone(), block.getData().clone());
			access.writeChunk(store, block);
		}

		for (int i = 0; i < numChunks; ++i) {
			final long[] gridPosition = gridPosition(i, gridSize);
			final DataBlock<int[]> read = access.readChunk(store, gridPosition);
			assertArrayEquals("size at " + i, written[i].getSize(), read.getSize());
			assertArrayEquals("grid position at " + i, gridPosition, read.getGridPosition());
			assertArrayEquals("data at " + i, (int[])written[i].getData(), read.getData());
		}
	}

	private static long[] gridPosition(long index, final long[] gridSize) {

		final long[] position = new long[gridSize.length];
		for (int d = 0; d < gridSize.length; ++d) {
			position[d] = index % gridSize[d];
			index /= gridSize[d];
		}
		return position;
	}

	private static DataBlock<int[]> randomIntBlock(final int[] size, final long[] gridPosition) {

		final int[] data = new int[DataBlock.getNumElements(size)];
		for (int i = 0; i < data.length; ++i)
			data[i] = random.nextInt();
		return new IntArrayDataBlock(size, gridPosition, data);
	}

	private static class ReshapeAttributes extends DatasetAttributes {

		ReshapeAttributes(final long[] dimensions, final int[] chunkSize, final DataType dataType,
				final BlockCodecInfo blockCodecInfo, final DatasetCodecInfo... datasetCodecInfos) {

			super(dimensions, chunkSize, dataType, blockCodecInfo, datasetCodecInfos, new DataCodecInfo[0]);
		}

		@Override // to make this accessible for the test
		protected <T> DatasetAccess<T> getDatasetAccess() {

			return super.getDatasetAccess();
		}
	}
}
