package org.janelia.saalfeldlab.n5.zarr.codec;

import java.nio.ByteOrder;

import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.codec.BlockCodec;
import org.janelia.saalfeldlab.n5.codec.BlockCodecInfo;
import org.janelia.saalfeldlab.n5.codec.DataCodec;
import org.janelia.saalfeldlab.n5.codec.DataCodecInfo;
import org.janelia.saalfeldlab.n5.codec.RawBlockCodecInfo;
import org.janelia.saalfeldlab.n5.codec.RawBlockCodecs;
import org.janelia.saalfeldlab.n5.serialization.NameConfig;
import org.janelia.saalfeldlab.n5.zarr.ZarrDatasetAttributes;

@NameConfig.Name(value = ZarrRawBlockCodecInfo.TYPE)
public class ZarrRawBlockCodecInfo implements BlockCodecInfo {

	public static final String TYPE = "bytes";

	@NameConfig.Parameter(value = "endian", optional = true)
	private final ByteOrder byteOrder;

	public ZarrRawBlockCodecInfo() {

		// consider better default for fill value?
		// is 8 bytes enough?
		this(ByteOrder.nativeOrder());
	}

	/**
	 * @param byteOrder
	 *            the byte order of the encoded elements
	 */
	public ZarrRawBlockCodecInfo(final ByteOrder byteOrder ) {

		this.byteOrder = byteOrder;
	}

	@Override
	public String getType() {

		return TYPE;
	}

	public <T> BlockCodec<T> create(final ZarrDatasetAttributes attributes, final DataCodec... codecs) {

		DataType dataType = attributes.getDataType();
		RawBlockCodecInfo.ensureValidByteOrder(dataType, getByteOrder());
		return RawBlockCodecs.create(dataType, getByteOrder(),
				attributes.getChunkSize(), DataCodec.concatenate(codecs));
	}

	public ByteOrder getByteOrder() {
		return byteOrder;
	}

	@Override
	public <T> BlockCodec<T> create(DataType dataType, int[] blockSize, DataCodecInfo... codecs) {

		RawBlockCodecInfo.ensureValidByteOrder(dataType, getByteOrder());
		return RawBlockCodecs.create(dataType, getByteOrder(),
				blockSize, DataCodec.create(codecs));
	}

}
