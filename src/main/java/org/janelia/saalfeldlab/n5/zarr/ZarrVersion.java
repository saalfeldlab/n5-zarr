package org.janelia.saalfeldlab.n5.zarr;

import static org.janelia.saalfeldlab.n5.N5Reader.NO_VERSION;

import org.janelia.saalfeldlab.n5.N5Reader;
import org.janelia.saalfeldlab.n5.N5Reader.Version;

/**
 * A Zarr format version, as stored in the {@code "zarr_format"} member of the
 * Zarr metadata (<em>.zgroup</em> and <em>.zarray</em> for Zarr v2,
 * <em>zarr.json</em> for Zarr v3).
 * <p>
 * A Zarr version is only compatible with the same Zarr version (and with
 * {@link N5Reader#NO_VERSION}, an uninitialized container). It is not equal to
 * (or compatible with) a plain {@link Version} with the same numbers.
 * <p>
 * A Zarr version only has a major version: minor and patch are always 0.
 */
public final class ZarrVersion extends Version {

	/**
	 * The key of the format version in Zarr metadata.
	 */
	public static final String ZARR_FORMAT_KEY = "zarr_format";

	public static final ZarrVersion ZARR_2_VERSION = new ZarrVersion(2);

	public static final ZarrVersion ZARR_3_VERSION = new ZarrVersion(3);

	public ZarrVersion(final int major) {

		super(major, 0, 0);
	}

	@Override
	public boolean isCompatible(final Version version) {

		// NB: Override Version.isCompatible because
		// Zarr v2 is only compatible with v2, and
		// Zarr v3 is only compatible with v3.
		// We are always compatible with NO_VERSION (uninitialized container).
		return NO_VERSION.equals(version) || equals(version);
	}
}
