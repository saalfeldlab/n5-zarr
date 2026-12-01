package org.janelia.saalfeldlab.n5.zarr.codec;

import java.nio.ByteOrder;
import java.util.Arrays;

import org.janelia.saalfeldlab.n5.DataBlock;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.codec.BlockCodec;
import org.janelia.saalfeldlab.n5.codec.DataCodec;
import org.janelia.saalfeldlab.n5.codec.DeterministicSizeDataCodec;
import org.janelia.saalfeldlab.n5.codec.IdentityCodec;
import org.janelia.saalfeldlab.n5.codec.RawBlockCodecs;
import org.janelia.saalfeldlab.n5.readdata.ReadData;
import org.janelia.saalfeldlab.n5.zarr.DType;
import org.janelia.saalfeldlab.n5.zarr.ZarrKeyValueWriter;

/**
 * Raw block codecs that pad cropped blocks with a fill value.
 *
 * @deprecated Edge chunks of Zarr datasets are padded with the fill value by a
 *              {@link org.janelia.saalfeldlab.n5.codec.PadCodec PadCodec} that runs before
 *              any other codec, so this padding only applies when the codec is used
 *              directly, outside a dataset.
 */
@Deprecated
public class PaddedRawBlockCodecs {

	public static <T> BlockCodec<T> create(
			final DataType dataType,
			final ByteOrder byteOrder,
			final int[] blockSize,
			final DataCodec codec,
			final byte[] fillBytes ) {

		final BlockCodec<T> baseCodec = RawBlockCodecs.create(dataType, byteOrder, blockSize, new IdentityCodec());
		return new PaddedRawBlockCodec<T>( baseCodec, blockSize, new DType(dataType), codec, fillBytes);
	}

	private static class PaddedRawBlockCodec<T> implements BlockCodec<T> {

		private final BlockCodec<T> wrappedBlockCodec;
		private final int[] blockSize;
		private final DataCodec codec;
		private final DType dtype;
		private final byte[] fillBytes;

		PaddedRawBlockCodec(
				final BlockCodec<T> wrappedBlockCodec,
				final int[] blockSize,
				final DType dtype,
				final DataCodec codec,
				final byte[] fillBytes) {

			this.wrappedBlockCodec = wrappedBlockCodec;
			this.blockSize = blockSize;
			this.dtype = dtype;
			this.codec = codec;

			final int nBytes = dtype.getNBytes();
			this.fillBytes = new byte[nBytes];
			System.arraycopy(fillBytes, 0, this.fillBytes, 0, nBytes);
		}

		@Override
		public ReadData encode(DataBlock<T> dataBlock) throws N5IOException {

			final ReadData rawBlockData = wrappedBlockCodec.encode(dataBlock);
			final ReadData blockData;

			if (Arrays.equals(blockSize, dataBlock.getSize())) {
				blockData = rawBlockData;
			} else {
				blockData = ReadData.from(
						ZarrKeyValueWriter.padCrop(
								rawBlockData.allBytes(),
								dataBlock.getSize(),
								blockSize,
								dtype.getNBytes(),
								dtype.getNBits(),
								fillBytes));
			}
			return codec.encode(blockData);
		}

		@Override
		public DataBlock<T> decode(ReadData readData, long[] gridPosition) throws N5IOException {
			ReadData readfDataDecoded = codec.decode(readData);
			return wrappedBlockCodec.decode(readfDataDecoded, gridPosition);
		}

		@Override
		public long encodedSize(final int[] blockSize) throws UnsupportedOperationException {
			if (codec instanceof DeterministicSizeDataCodec) {
				return ((DeterministicSizeDataCodec) codec).encodedSize(wrappedBlockCodec.encodedSize(blockSize));
			} else {
				throw new UnsupportedOperationException();
			}
		}
	}

}
