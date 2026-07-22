package org.janelia.saalfeldlab.n5.zarr.v3.codecs;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.HashSet;

import org.janelia.saalfeldlab.n5.ByteArrayDataBlock;
import org.janelia.saalfeldlab.n5.DataBlock;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.DoubleArrayDataBlock;
import org.janelia.saalfeldlab.n5.FileSystemKeyValueAccess;
import org.janelia.saalfeldlab.n5.GsonKeyValueN5Writer;
import org.janelia.saalfeldlab.n5.GzipCompression;
import org.janelia.saalfeldlab.n5.KeyValueAccess;
import org.janelia.saalfeldlab.n5.N5Writer;
import org.janelia.saalfeldlab.n5.ShortArrayDataBlock;
import org.janelia.saalfeldlab.n5.codec.RawBlockCodecInfo;
import org.janelia.saalfeldlab.n5.codec.dataset.CastValueCodecInfo;
import org.janelia.saalfeldlab.n5.codec.dataset.ScaleOffsetCodecInfo;
import org.janelia.saalfeldlab.n5.readdata.VolatileReadData;
import org.janelia.saalfeldlab.n5.zarr.codec.transpose.ZarrTransposeCodecInfo;
import org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3DatasetAttributes;
import org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3KeyValueReader;
import org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3KeyValueWriter;
import org.junit.After;
import org.junit.Ignore;
import org.junit.Test;

import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

/**
 * End-to-end tests for {@code array -> array} dataset codecs ({@code scale_offset},
 * {@code cast_value}) driven through a Zarr v3 writer: create a dataset whose codec
 * chain contains the codec, write a block, read it back, and check both that the data
 * round-trips and that the bytes on disk are the encoded values.
 * <p>
 * The {@code cast_value} tests are {@link Ignore}d pending the remaining blocker:
 * {@code DatasetAttributes.createDatasetAccess} builds the innermost {@code BlockCodec}
 * with the dataset's own {@code dataType} and passes the unmodified attributes to every
 * {@code DatasetCodecInfo.create}, so a type-changing codec such as {@code cast_value}
 * hands the block codec a block of the wrong type (CODEC_NOTES gap #4).
 */
public class ZarrV3DatasetCodecTests {

	private final HashSet<N5Writer> tempWriters = new HashSet<>();

	private N5Writer createTempN5Writer() {

		try {
			final String path = Files.createTempDirectory("zarr-v3-dataset-codec-test").toUri().getPath();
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

	private static ByteBuffer chunkBytes(final N5Writer n5, final String dataset, final String... chunkKey) {

		final KeyValueAccess kva = ((GsonKeyValueN5Writer)n5).getKeyValueAccess();
		final String[] parts = new String[chunkKey.length + 2];
		parts[0] = dataset;
		parts[1] = "c";
		System.arraycopy(chunkKey, 0, parts, 2, chunkKey.length);

		try (final VolatileReadData rd = kva.createReadData(kva.compose(n5.getURI(), parts))) {
			return rd.materialize().toByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
		}
	}

	/**
	 * Builds attributes for a single-chunk 1D dataset with an explicit little-endian raw
	 * block codec, so the on-disk layout is fully determined.
	 */
	private static ZarrV3DatasetAttributes.Builder oneChunk(final int n, final DataType dataType) {

		return ZarrV3DatasetAttributes.builder(new long[]{n}, dataType)
				.blockSize(new int[]{n})
				.blockCodecInfo(new RawBlockCodecInfo(ByteOrder.LITTLE_ENDIAN));
	}

	/*
	 * ---------------------------------------------------------------------------
	 * scale_offset, in-memory attributes: these exercise the real chain today.
	 * ---------------------------------------------------------------------------
	 */

	@Test
	public void testScaleOffsetFloat64() {

		// encode: (in - offset) * scale; chosen so every intermediate is exact in double
		final double scale = 0.5;
		final double offset = 10.0;

		final double[] data = {10.0, 12.0, 14.0, 16.0};
		final double[] expectedOnDisk = {0.0, 1.0, 2.0, 3.0};

		final ZarrV3DatasetAttributes attrs = oneChunk(data.length, DataType.FLOAT64)
				.datasetCodecInfos(new ScaleOffsetCodecInfo(scale, offset))
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("so_f64", attrs);
			n5.writeBlock("so_f64", attrs, new DoubleArrayDataBlock(new int[]{data.length}, new long[]{0}, data));

			// round-trip is faithful
			final DataBlock<?> read = n5.readBlock("so_f64", attrs, 0);
			assertArrayEquals(data, (double[])read.getData(), 0.0);

			// and the bytes on disk are the *encoded* values, not the originals
			final ByteBuffer buf = chunkBytes(n5, "so_f64", "0");
			assertEquals("chunk size", data.length * 8, buf.remaining());
			for (int i = 0; i < expectedOnDisk.length; i++)
				assertEquals("element " + i, expectedOnDisk[i], buf.getDouble(), 0.0);
		}
	}

	@Test
	public void testScaleOffsetInt16() {

		final double scale = 2.0;
		final double offset = 100.0;

		final short[] data = {100, 101, 102, 103};
		final short[] expectedOnDisk = {0, 2, 4, 6};

		final ZarrV3DatasetAttributes attrs = oneChunk(data.length, DataType.INT16)
				.datasetCodecInfos(new ScaleOffsetCodecInfo(scale, offset))
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("so_i16", attrs);
			n5.writeBlock("so_i16", attrs, new ShortArrayDataBlock(new int[]{data.length}, new long[]{0}, data));

			assertArrayEquals(data, (short[])n5.readBlock("so_i16", attrs, 0).getData());

			final ByteBuffer buf = chunkBytes(n5, "so_i16", "0");
			assertEquals("chunk size", data.length * 2, buf.remaining());
			for (int i = 0; i < expectedOnDisk.length; i++)
				assertEquals("element " + i, expectedOnDisk[i], buf.getShort());
		}
	}

	/**
	 * {@code uint8} with {@code offset = 0}. A positive offset on an unsigned type hits
	 * gap #1 in CODEC_NOTES (no representability check) — see
	 * {@link #testScaleOffsetUint8OutOfRangeShouldThrow()}.
	 */
	@Test
	public void testScaleOffsetUint8() {

		final byte[] data = {0, 1, 2, 3};
		final byte[] expectedOnDisk = {0, 2, 4, 6};

		final ZarrV3DatasetAttributes attrs = oneChunk(data.length, DataType.UINT8)
				.datasetCodecInfos(new ScaleOffsetCodecInfo(2.0, 0.0))
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("so_u8", attrs);
			n5.writeBlock("so_u8", attrs, new ByteArrayDataBlock(new int[]{data.length}, new long[]{0}, data));

			assertArrayEquals(data, (byte[])n5.readBlock("so_u8", attrs, 0).getData());

			final ByteBuffer buf = chunkBytes(n5, "so_u8", "0");
			assertEquals("chunk size", data.length, buf.remaining());
			final byte[] onDisk = new byte[data.length];
			buf.get(onDisk);
			assertArrayEquals(expectedOnDisk, onDisk);
		}
	}

	/**
	 * The dataset codec must compose with a bytes-&gt;bytes data codec. Gzip makes the
	 * chunk unreadable as raw values, so this checks the round-trip and that the chunk is
	 * not the plain encoded buffer.
	 */
	@Test
	public void testScaleOffsetComposesWithGzip() {

		final double[] data = {10.0, 12.0, 14.0, 16.0};

		final ZarrV3DatasetAttributes attrs = oneChunk(data.length, DataType.FLOAT64)
				.datasetCodecInfos(new ScaleOffsetCodecInfo(0.5, 10.0))
				.compression(new GzipCompression())
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("so_gz", attrs);
			n5.writeBlock("so_gz", attrs, new DoubleArrayDataBlock(new int[]{data.length}, new long[]{0}, data));

			assertArrayEquals(data, (double[])n5.readBlock("so_gz", attrs, 0).getData(), 0.0);

			// gzip stream magic, i.e. the data codec really ran on top of the dataset codec
			final ByteBuffer buf = chunkBytes(n5, "so_gz", "0");
			assertEquals("gzip magic byte 0", (byte)0x1f, buf.get());
			assertEquals("gzip magic byte 1", (byte)0x8b, buf.get());
		}
	}

	@Test
	public void testScaleOffsetIdentityLeavesBytesUnchanged() {

		final double[] data = {1.0, 2.0, 3.0, 4.0};

		// scale = 1, offset = 0 is the documented default and must be a no-op
		final ZarrV3DatasetAttributes attrs = oneChunk(data.length, DataType.FLOAT64)
				.datasetCodecInfos(new ScaleOffsetCodecInfo())
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("so_id", attrs);
			n5.writeBlock("so_id", attrs, new DoubleArrayDataBlock(new int[]{data.length}, new long[]{0}, data));

			assertArrayEquals(data, (double[])n5.readBlock("so_id", attrs, 0).getData(), 0.0);

			final ByteBuffer buf = chunkBytes(n5, "so_id", "0");
			for (int i = 0; i < data.length; i++)
				assertEquals("element " + i, data[i], buf.getDouble(), 0.0);
		}
	}

	/*
	 * ---------------------------------------------------------------------------
	 * Metadata persistence.
	 * ---------------------------------------------------------------------------
	 */

	/** Reads and parses a dataset's {@code zarr.json}. */
	private static JsonObject zarrJson(final N5Writer n5, final String dataset) {

		final KeyValueAccess kva = ((GsonKeyValueN5Writer)n5).getKeyValueAccess();
		final String key = kva.compose(n5.getURI(), dataset, ZarrV3KeyValueReader.ZARR_KEY);

		try (final VolatileReadData rd = kva.createReadData(key)) {
			return new JsonParser().parse(new String(rd.allBytes())).getAsJsonObject();
		}
	}

	/** The named entry of the {@code codecs} array, or null if absent. */
	private static JsonObject findCodec(final JsonObject zarrJson, final String name) {

		final JsonArray codecs = zarrJson.getAsJsonArray("codecs");
		if (codecs == null)
			return null;

		for (final JsonElement codec : codecs) {
			final JsonElement codecName = codec.getAsJsonObject().get("name");
			if (codecName != null && name.equals(codecName.getAsString()))
				return codec.getAsJsonObject();
		}
		return null;
	}

	@Test
	public void testScaleOffsetIsWrittenToZarrJson() {

		final ZarrV3DatasetAttributes attrs = oneChunk(4, DataType.FLOAT64)
				.datasetCodecInfos(new ScaleOffsetCodecInfo(0.5, 10.0))
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("so_meta", attrs);

			final JsonObject zarrJson = zarrJson(n5, "so_meta");
			final JsonObject codec = findCodec(zarrJson, ScaleOffsetCodecInfo.TYPE);
			assertTrue("no scale_offset codec in zarr.json codecs array: "
					+ zarrJson.getAsJsonArray("codecs"), codec != null);

			final JsonObject config = codec.getAsJsonObject("configuration");
			assertEquals("scale", 0.5, config.get("scale").getAsDouble(), 0.0);
			assertEquals("offset", 10.0, config.get("offset").getAsDouble(), 0.0);

			// the dataset codec must come before the block codec, per the zarr v3 spec
			final JsonArray codecs = zarrJson.getAsJsonArray("codecs");
			assertEquals("scale_offset must be first", ScaleOffsetCodecInfo.TYPE,
					codecs.get(0).getAsJsonObject().get("name").getAsString());
		}
	}

	@Test
	public void testScaleOffsetSurvivesReopen() {

		final double scale = 0.5;
		final double offset = 10.0;
		final double[] data = {10.0, 12.0, 14.0, 16.0};

		final ZarrV3DatasetAttributes attrs = oneChunk(data.length, DataType.FLOAT64)
				.datasetCodecInfos(new ScaleOffsetCodecInfo(scale, offset))
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("so_reopen", attrs);
			n5.writeBlock("so_reopen", attrs, new DoubleArrayDataBlock(new int[]{data.length}, new long[]{0}, data));

			// re-read the attributes from zarr.json rather than reusing the in-memory object
			final DataBlock<?> read = n5.readBlock("so_reopen", n5.getDatasetAttributes("so_reopen"), 0);
			assertArrayEquals(data, (double[])read.getData(), 0.0);
		}
	}

	/**
	 * Regression test for the serialization fix: {@code transpose} is a shipped codec that
	 * implements {@code DatasetCodecInfo}, so it was omitted from {@code zarr.json} by the
	 * same bug that dropped {@code scale_offset}. A non-identity order must survive both
	 * the write and the round-trip through {@code simplifyDatasetCodecs}.
	 */
	@Test
	public void testTransposeIsWrittenToZarrJsonAndSurvivesReopen() {

		final int[] order = {1, 0};

		final ZarrV3DatasetAttributes attrs = ZarrV3DatasetAttributes
				.builder(new long[]{4, 2}, DataType.INT16)
				.blockSize(new int[]{4, 2})
				.datasetCodecInfos(new ZarrTransposeCodecInfo(order))
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("transposed", attrs);

			final JsonObject zarrJson = zarrJson(n5, "transposed");
			final JsonObject codec = findCodec(zarrJson, ZarrTransposeCodecInfo.TYPE);
			assertTrue("no transpose codec in zarr.json codecs array: "
					+ zarrJson.getAsJsonArray("codecs"), codec != null);

			final DatasetAttributes reopened = n5.getDatasetAttributes("transposed");
			assertEquals("dataset codec count", 1, reopened.getDatasetCodecInfos().length);
			assertArrayEquals("transpose order", order,
					((ZarrTransposeCodecInfo)reopened.getDatasetCodecInfos()[0]).getOrder());
		}
	}

	/*
	 * ---------------------------------------------------------------------------
	 * Blocked: cast_value.
	 * ---------------------------------------------------------------------------
	 */

	@Test
	@Ignore("CODEC_NOTES gap #4: DatasetAttributes.createDatasetAccess builds the block "
			+ "codec with the dataset's own dataType, so CastValueCodec.encode hands a "
			+ "short[] block to a codec expecting double[].")
	public void testCastValueFloat64ToInt16() {

		final double[] data = {-2.0, -1.0, 0.0, 1.0, 2.0};
		final short[] expectedOnDisk = {-2, -1, 0, 1, 2};

		final ZarrV3DatasetAttributes attrs = oneChunk(data.length, DataType.FLOAT64)
				.datasetCodecInfos(new CastValueCodecInfo(DataType.INT16))
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("cast_i16", attrs);
			n5.writeBlock("cast_i16", attrs, new DoubleArrayDataBlock(new int[]{data.length}, new long[]{0}, data));

			assertArrayEquals(data, (double[])n5.readBlock("cast_i16", attrs, 0).getData(), 0.0);

			// the whole point: the chunk is int16 on disk, half the size of the source block
			final ByteBuffer buf = chunkBytes(n5, "cast_i16", "0");
			assertEquals("chunk size", data.length * 2, buf.remaining());
			for (int i = 0; i < expectedOnDisk.length; i++)
				assertEquals("element " + i, expectedOnDisk[i], buf.getShort());
		}
	}

	@Test
	@Ignore("CODEC_NOTES gap #4, plus the ordering trap in CODEC_NOTES section 4: "
			+ "cast_value must precede scale_offset so the shift happens in int8 semantics.")
	public void testCastThenScaleOffsetUint8ToInt8() {

		// uint8 [0,10] -> int8 [-5,5]; casting first is the only correct order
		final byte[] data = {0, 5, 10};
		final byte[] expectedOnDisk = {-5, 0, 5};

		final ZarrV3DatasetAttributes attrs = oneChunk(data.length, DataType.UINT8)
				.datasetCodecInfos(
						new CastValueCodecInfo(DataType.INT8),
						new ScaleOffsetCodecInfo(1.0, 5.0))
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("cast_so", attrs);
			n5.writeBlock("cast_so", attrs, new ByteArrayDataBlock(new int[]{data.length}, new long[]{0}, data));

			assertArrayEquals(data, (byte[])n5.readBlock("cast_so", attrs, 0).getData());

			final ByteBuffer buf = chunkBytes(n5, "cast_so", "0");
			final byte[] onDisk = new byte[data.length];
			buf.get(onDisk);
			assertArrayEquals(expectedOnDisk, onDisk);
		}
	}

	/*
	 * ---------------------------------------------------------------------------
	 * Blocked: representability.
	 * ---------------------------------------------------------------------------
	 */

	@Test
	@Ignore("CODEC_NOTES gap #1: ScaleOffsetCodec does not enforce the spec's "
			+ "representability rule, so this silently stores wrapped values instead of "
			+ "throwing. zarr-python raises here.")
	public void testScaleOffsetUint8OutOfRangeShouldThrow() {

		// (0 - 5) * 1 = -5, which uint8 cannot represent; the spec requires an error
		final byte[] data = {0, 5, 10};

		final ZarrV3DatasetAttributes attrs = oneChunk(data.length, DataType.UINT8)
				.datasetCodecInfos(new ScaleOffsetCodecInfo(1.0, 5.0))
				.build();

		try (final N5Writer n5 = createTempN5Writer()) {

			n5.createDataset("so_oob", attrs);
			org.junit.Assert.assertThrows(
					org.janelia.saalfeldlab.n5.N5Exception.class,
					() -> n5.writeBlock("so_oob", attrs,
							new ByteArrayDataBlock(new int[]{data.length}, new long[]{0}, data)));
		}
	}
}
