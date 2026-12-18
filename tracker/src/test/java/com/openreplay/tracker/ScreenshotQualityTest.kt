package com.openreplay.tracker

import com.openreplay.tracker.models.OROptions
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class ScreenshotQualityTest {
    @Test
    fun lossyQualityIsOptionalAndScopedToEachSession() {
        val builder = OROptions.builder()
        val first = builder.lossyWebPQuality(50).build()
        val second = builder.lossyWebPQuality(30).build()
        val lossless = builder.lossyWebPQuality(null).build()

        assertEquals(50, first.lossyWebPQuality)
        assertEquals(30, second.lossyWebPQuality)
        assertNull(lossless.lossyWebPQuality)
        assertNull(OROptions().lossyWebPQuality)
    }

    @Test
    fun bothEndpointsSelectLossyEncoding() {
        assertEquals(0, OROptions(lossyWebPQuality = 0).lossyWebPQuality)
        assertEquals(100, OROptions(lossyWebPQuality = 100).lossyWebPQuality)
    }

    @Test(expected = IllegalArgumentException::class)
    fun rejectsNegativeQuality() {
        OROptions(lossyWebPQuality = -1)
    }

    @Test(expected = IllegalArgumentException::class)
    fun rejectsQualityAbove100() {
        OROptions.builder().lossyWebPQuality(101).build()
    }
}
