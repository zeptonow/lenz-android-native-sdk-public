package com.openreplay.tracker

import com.openreplay.tracker.models.OROptions
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class BackgroundSessionTimerTest {
    private val timer = BackgroundSessionTimer()
    private val timeout = 30 * 60_000L

    @Test
    fun firstForegroundAndRepeatedForegroundDoNotExpire() {
        assertFalse(timer.foreground(0, timeout))
        assertFalse(timer.foreground(5 * timeout, timeout))
    }

    @Test
    fun onlyUninterruptedTimeInBackgroundCounts() {
        timer.background(0)
        assertFalse(timer.foreground(timeout - 1, timeout))
        timer.background(2 * timeout)
        assertFalse(timer.foreground(3 * timeout - 1, timeout))
    }

    @Test
    fun expiresAtThresholdOnceEvenWithDuplicateCallbacks() {
        timer.background(100)
        timer.background(200)
        assertTrue(timer.inBackground)
        assertTrue(timer.foreground(100 + timeout, timeout))
        assertFalse(timer.inBackground)
        assertFalse(timer.foreground(101 + timeout, timeout))
    }

    @Test
    fun twoHoursAwayExceedsClientLimit() {
        val options = OROptions.builder().backgroundSessionTimeoutMs(timeout).build()
        timer.background(10)
        assertTrue(timer.foreground(10 + 2 * 60 * 60_000L, options.backgroundSessionTimeoutMs))
    }

    @Test
    fun usesLatestLimitWhenReturningFromBackground() {
        timer.background(100)
        assertTrue(timer.foreground(60_100, 60_000))
        timer.background(70_000)
        assertFalse(timer.foreground(70_000 + timeout, 0))
    }

    @Test
    fun oldClientsCanStillResumeIndefinitely() {
        assertEquals(0L, OROptions().backgroundSessionTimeoutMs)
        timer.background(100)
        assertFalse(timer.foreground(Long.MAX_VALUE, OROptions.builder().build().backgroundSessionTimeoutMs))
    }

    @Test
    fun stopClearsPreviousBackgroundTime() {
        timer.background(100)
        timer.reset()
        assertFalse(timer.foreground(4 * timeout, timeout))
    }

    @Test(expected = IllegalArgumentException::class)
    fun negativeTimeoutIsInvalid() {
        OROptions(backgroundSessionTimeoutMs = -1)
    }
}
