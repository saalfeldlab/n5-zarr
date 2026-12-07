package org.janelia.saalfeldlab.n5.zarr;

import static org.janelia.saalfeldlab.n5.N5Reader.NO_VERSION;
import static org.janelia.saalfeldlab.n5.zarr.ZarrVersion.ZARR_2_VERSION;
import static org.janelia.saalfeldlab.n5.zarr.ZarrVersion.ZARR_3_VERSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

import org.janelia.saalfeldlab.n5.N5Reader.Version;
import org.junit.Test;

public class ZarrVersionTest {

	@Test
	public void testEquals() {

		assertEquals(ZARR_2_VERSION, new ZarrVersion(2));
		assertEquals(ZARR_2_VERSION.hashCode(), new ZarrVersion(2).hashCode());
		assertNotEquals(ZARR_2_VERSION, ZARR_3_VERSION);

		// a ZarrVersion is not equal to a plain Version with the same numbers
		assertNotEquals(ZARR_2_VERSION, new Version(2, 0, 0));
		assertNotEquals(new Version(2, 0, 0), ZARR_2_VERSION);
		assertNotEquals(NO_VERSION, new ZarrVersion(0));
		assertNotEquals(new ZarrVersion(0), NO_VERSION);
	}

	@Test
	public void testIsCompatible() {

		for (final ZarrVersion zarrVersion : new ZarrVersion[]{ZARR_2_VERSION, ZARR_3_VERSION}) {
			final int major = zarrVersion.getMajor();

			// compatible with the same Zarr version, and with an uninitialized container
			assertTrue(zarrVersion.isCompatible(new ZarrVersion(major)));
			assertTrue(zarrVersion.isCompatible(NO_VERSION));

			// not compatible with other Zarr versions
			assertFalse(zarrVersion.isCompatible(new ZarrVersion(0)));
			assertFalse(zarrVersion.isCompatible(new ZarrVersion(major - 1)));
			assertFalse(zarrVersion.isCompatible(new ZarrVersion(major + 1)));

			// not compatible with a plain Version, whatever its numbers
			assertFalse(zarrVersion.isCompatible(new Version(major, 0, 0)));
			assertFalse(zarrVersion.isCompatible(new Version(major, 1, 0)));
			assertFalse(zarrVersion.isCompatible(new Version(major, 0, 1)));
		}
	}
}
