package org.janelia.saalfeldlab.n5.zarr.v3.codecs;

import static org.janelia.saalfeldlab.n5.codec.reshape.ReshapeEntry.dims;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.janelia.saalfeldlab.n5.ByteArrayDataBlock;
import org.janelia.saalfeldlab.n5.DataBlock;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.FileSystemKeyValueAccess;
import org.janelia.saalfeldlab.n5.FloatArrayDataBlock;
import org.janelia.saalfeldlab.n5.N5Writer;
import org.janelia.saalfeldlab.n5.N5Writer.DataBlockSupplier;
import org.janelia.saalfeldlab.n5.ShortArrayDataBlock;
import org.janelia.saalfeldlab.n5.codec.DatasetCodecInfo;
import org.janelia.saalfeldlab.n5.codec.PadCodecInfo;
import org.janelia.saalfeldlab.n5.zarr.codec.reshape.ZarrReshapeCodecInfo;
import org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3DatasetAttributes;
import org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3KeyValueWriter;
import org.junit.After;
import org.junit.Test;

import com.google.gson.GsonBuilder;

/**
 * Zarr stores every chunk at the full chunk size: chunks cropped at the array
 * border are padded with the fill value before any codec runs. n5 does this in
 * the {@link org.janelia.saalfeldlab.n5.zarr.PaddingDatasetAccess} that Zarr
 * attributes return, for every write method. Padding is not a codec and is not
 * written to {@code zarr.json}.
 */
public class ZarrV3EdgeChunkPaddingTests {

	private final HashSet<N5Writer> tempWriters = new HashSet<>();

	private N5Writer createTempN5Writer() {

		try {
			final String path = Files.createTempDirectory("zarr-v3-padding-test").toUri().getPath();
			final N5Writer writer = new ZarrV3KeyValueWriter(
					new FileSystemKeyValueAccess(), path, new GsonBuilder(), false);
			tempWriters.add(writer);
			return writer;
		} catch (final IOException e) {
			throw new RuntimeException(e);
		}
	}

	@After
	public void removeTempWriters() {

		for (final N5Writer writer : tempWriters) {
			try {
				writer.remove();
			} catch (final Exception e) {}
		}
		tempWriters.clear();
	}

	// n5 (10, 7), chunks (4, 4): the chunk at [2, 1] holds [2, 3]
	private static final long[] DIMENSIONS = {10, 7};
	private static final int[] CHUNK_SIZE = {4, 4};
	private static final long[] EDGE = {2, 1};
	private static final int[] EDGE_SIZE = {2, 3};

	@Test
	public void bytesEdgeChunkIsPaddedWithTheFillValue() {

		final ZarrV3DatasetAttributes attrs = ZarrV3DatasetAttributes.builder(DIMENSIONS, DataType.UINT8)
				.blockSize(CHUNK_SIZE)
				.fillValue("7")
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("edge", attrs);
			n5.writeChunk("edge", attrs, new ByteArrayDataBlock(EDGE_SIZE, EDGE, new byte[]{1, 2, 3, 4, 5, 6}));

			final byte[] expected = {
					1, 2, 7, 7,
					3, 4, 7, 7,
					5, 6, 7, 7,
					7, 7, 7, 7};
			assertChunk(expected, n5.readChunk("edge", attrs, EDGE));
			// the same through the attributes read back from zarr.json
			assertChunk(expected, n5.readChunk("edge", n5.getDatasetAttributes("edge"), EDGE));
		}
	}

	@Test
	public void negativeFillValueForInt16() {

		final ZarrV3DatasetAttributes attrs = ZarrV3DatasetAttributes.builder(DIMENSIONS, DataType.INT16)
				.blockSize(CHUNK_SIZE)
				.fillValue("-2")
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("edge", attrs);
			n5.writeChunk("edge", attrs, new ShortArrayDataBlock(EDGE_SIZE, EDGE, new short[]{1, 2, 3, 4, 5, 6}));

			final DataBlock<?> read = n5.readChunk("edge", n5.getDatasetAttributes("edge"), EDGE);
			assertNotNull(read);
			assertArrayEquals(CHUNK_SIZE, read.getSize());
			assertArrayEquals(new short[]{
					1, 2, -2, -2,
					3, 4, -2, -2,
					5, 6, -2, -2,
					-2, -2, -2, -2}, (short[])read.getData());
		}
	}

	@Test
	public void hexFloatFillValue() {

		// zarr v3 hex form of the float bits: 0x3fc00000 is 1.5
		final ZarrV3DatasetAttributes attrs = ZarrV3DatasetAttributes.builder(DIMENSIONS, DataType.FLOAT32)
				.blockSize(CHUNK_SIZE)
				.fillValue("0x3fc00000")
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("edge", attrs);
			n5.writeChunk("edge", attrs, new FloatArrayDataBlock(EDGE_SIZE, EDGE, new float[]{1, 2, 3, 4, 5, 6}));

			final DataBlock<?> read = n5.readChunk("edge", n5.getDatasetAttributes("edge"), EDGE);
			assertNotNull(read);
			assertArrayEquals(new float[]{
					1, 2, 1.5f, 1.5f,
					3, 4, 1.5f, 1.5f,
					5, 6, 1.5f, 1.5f,
					1.5f, 1.5f, 1.5f, 1.5f}, (float[])read.getData(), 0f);
		}
	}

	@Test
	public void shardedEdgeChunkIsPaddedWithTheFillValue() {

		// shards (8, 8) of chunks (4, 4)
		final ZarrV3DatasetAttributes attrs = ZarrV3DatasetAttributes.builder(DIMENSIONS, DataType.UINT8)
				.blockSize(new int[]{8, 8})
				.chunkSize(CHUNK_SIZE)
				.fillValue("7")
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("edge", attrs);
			n5.writeChunk("edge", attrs, new ByteArrayDataBlock(EDGE_SIZE, EDGE, new byte[]{1, 2, 3, 4, 5, 6}));

			assertChunk(new byte[]{
					1, 2, 7, 7,
					3, 4, 7, 7,
					5, 6, 7, 7,
					7, 7, 7, 7}, n5.readChunk("edge", n5.getDatasetAttributes("edge"), EDGE));
		}
	}

	@Test
	public void noPadCodecInMetadata() {

		// padding is not a codec: it is not in the attributes' codecs or in zarr.json
		final ZarrReshapeCodecInfo reshape = ZarrReshapeCodecInfo.of(dims(0, 1));
		final ZarrV3DatasetAttributes attrs = ZarrV3DatasetAttributes.builder(DIMENSIONS, DataType.UINT8)
				.blockSize(CHUNK_SIZE)
				.datasetCodecInfos(reshape)
				.build();

		assertArrayEquals(new DatasetCodecInfo[]{reshape}, attrs.getDatasetCodecInfos());

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("meta", attrs);
			final DatasetAttributes reopened = n5.getDatasetAttributes("meta");
			assertEquals(1, reopened.getDatasetCodecInfos().length);
			for (final DatasetCodecInfo info : reopened.getDatasetCodecInfos())
				assertFalse(info instanceof PadCodecInfo);
		}
	}

	/*
	 * every write method, unsharded and sharded, fill 7
	 */

	private static ZarrV3DatasetAttributes fill7(final boolean sharded) {

		final ZarrV3DatasetAttributes.Builder builder = ZarrV3DatasetAttributes.builder(DIMENSIONS, DataType.UINT8)
				.fillValue("7");
		// shards (8, 8) of chunks (4, 4)
		return (sharded ? builder.blockSize(new int[]{8, 8}).chunkSize(CHUNK_SIZE) : builder.blockSize(CHUNK_SIZE))
				.build();
	}

	private static final byte[] EDGE_DATA = {1, 2, 3, 4, 5, 6};

	private static final byte[] EDGE_PADDED = {
			1, 2, 7, 7,
			3, 4, 7, 7,
			5, 6, 7, 7,
			7, 7, 7, 7};

	@Test
	public void writeChunksPadsEdgeChunks() {

		for (final boolean sharded : new boolean[]{false, true}) {
			final ZarrV3DatasetAttributes attrs = fill7(sharded);
			final byte[] interior = new byte[16];
			for (int i = 0; i < interior.length; ++i)
				interior[i] = (byte)(i + 20);

			try (final N5Writer n5 = createTempN5Writer()) {
				n5.createDataset("edge", attrs);
				n5.writeChunks("edge", attrs,
						new ByteArrayDataBlock(CHUNK_SIZE, new long[]{0, 0}, interior),
						new ByteArrayDataBlock(EDGE_SIZE, EDGE, EDGE_DATA));

				final DatasetAttributes reopened = n5.getDatasetAttributes("edge");
				assertChunk(EDGE_PADDED, n5.readChunk("edge", reopened, EDGE));
				assertChunk(interior, n5.readChunk("edge", reopened, 0, 0));
			}
		}
	}

	@Test
	public void writeRegionPadsSuppliedChunks() throws Exception {

		for (final boolean sharded : new boolean[]{false, true}) {
			for (final boolean withExecutor : new boolean[]{false, true}) {
				final ZarrV3DatasetAttributes attrs = fill7(sharded);

				// region x 4..9, y 4..6 covers chunks [1, 1] and [2, 1]; the supplier
				// skips [1, 1] (null) and gives a cropped block for [2, 1]
				final DataBlockSupplier<byte[]> supplier = (gridPos, existing) -> gridPos[0] == 1
						? null
						: new ByteArrayDataBlock(EDGE_SIZE, gridPos.clone(), EDGE_DATA);
				final long[] min = {4, 4};
				final long[] size = {6, 3};

				try (final N5Writer n5 = createTempN5Writer()) {
					n5.createDataset("edge", attrs);
					if (withExecutor) {
						final ExecutorService exec = Executors.newFixedThreadPool(2);
						try {
							n5.writeRegion("edge", attrs, min, size, supplier, true, exec);
						} finally {
							exec.shutdown();
						}
					} else
						n5.writeRegion("edge", attrs, min, size, supplier, true);

					final DatasetAttributes reopened = n5.getDatasetAttributes("edge");
					final String what = "sharded=" + sharded + ", executor=" + withExecutor;
					assertChunk(EDGE_PADDED, n5.readChunk("edge", reopened, EDGE));
					assertNull(what + ": chunk the supplier skipped", n5.readChunk("edge", reopened, 1, 1));
				}
			}
		}
	}

	@Test
	public void writeBlockPadsAnEdgeChunk() {

		// unsharded: the block is a chunk
		final ZarrV3DatasetAttributes attrs = fill7(false);
		try (final N5Writer n5 = createTempN5Writer()) {
			n5.createDataset("edge", attrs);
			n5.writeBlock("edge", attrs, new ByteArrayDataBlock(EDGE_SIZE, EDGE, EDGE_DATA));
			assertChunk(EDGE_PADDED, n5.readChunk("edge", n5.getDatasetAttributes("edge"), EDGE));
		}
	}

	@Test
	public void writeBlockPadsAnEdgeShard() {

		// the shard at [1, 0] covers x 8..15, y 0..7; the array ends at x 9, y 6,
		// so the block is cropped to [2, 7]
		final ZarrV3DatasetAttributes attrs = fill7(true);
		final int[] blockSize = {2, 7};
		final byte[] data = new byte[2 * 7];
		for (int i = 0; i < data.length; ++i)
			data[i] = (byte)(i + 1);

		try (final N5Writer n5 = createTempN5Writer()) {
			n5.createDataset("edge", attrs);
			n5.writeBlock("edge", attrs, new ByteArrayDataBlock(blockSize, new long[]{1, 0}, data));

			final DatasetAttributes reopened = n5.getDatasetAttributes("edge");
			// inner chunks [2, 0] (y 0..3) and [2, 1] (y 4..7, 7 is outside)
			for (int cy = 0; cy < 2; ++cy) {
				final byte[] expected = new byte[16];
				for (int y = 0; y < 4; ++y)
					for (int x = 0; x < 4; ++x) {
						final int by = cy * 4 + y;
						expected[y * 4 + x] = x < 2 && by < 7 ? data[by * 2 + x] : 7;
					}
				assertChunk(expected, n5.readChunk("edge", reopened, 2, cy));
			}
			// inner chunks entirely outside the array are not written
			assertNull(n5.readChunk("edge", reopened, 3, 0));
			assertNull(n5.readChunk("edge", reopened, 3, 1));
		}
	}

	@Test
	public void plainAttributesArePaddedWhenWrittenToZarr() {

		// plain (N5) attributes with a reshape: the writer converts them to Zarr
		// attributes, which pad the edge chunk before the reshape sees it
		final DatasetAttributes plain = new DatasetAttributes(DIMENSIONS, CHUNK_SIZE, DataType.UINT8, null,
				new DatasetCodecInfo[]{ZarrReshapeCodecInfo.of(dims(0, 1))});

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("plain", plain);
			n5.writeChunk("plain", plain, new ByteArrayDataBlock(EDGE_SIZE, EDGE, new byte[]{1, 2, 3, 4, 5, 6}));

			// converted with fill value 0
			assertChunk(new byte[]{
					1, 2, 0, 0,
					3, 4, 0, 0,
					5, 6, 0, 0,
					0, 0, 0, 0}, n5.readChunk("plain", n5.getDatasetAttributes("plain"), EDGE));
		}
	}

	private static void assertChunk(final byte[] expected, final DataBlock<?> read) {

		assertNotNull("chunk not found", read);
		assertArrayEquals("chunk size", CHUNK_SIZE, read.getSize());
		assertArrayEquals("data " + Arrays.toString((byte[])read.getData()), expected, (byte[])read.getData());
	}
}
