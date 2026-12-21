package com.openreplay.tracker

import com.openreplay.tracker.managers.NetworkManager
import com.openreplay.tracker.models.SessionRequest
import com.openreplay.tracker.models.SessionResponse
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test

class UnauthorizedSessionTest {
    @Test
    fun unauthorizedStartRequiresNewCredentialsEvenAfterForeground() {
        val generation = SessionRequest.generation.get()
        OpenReplay.onUnauthorized(null, generation)
        assertEquals(generation + 1, SessionRequest.generation.get())
        assertEquals("", OpenReplay.getSessionID())
        OpenReplay.resume()
        OpenReplay.onForeground()
        assertTrue(OpenReplay.awaitingAuthRefresh)

        OpenReplay.onBackground()
        OpenReplay.onForeground()
        assertTrue(OpenReplay.awaitingAuthRefresh)
        OpenReplay.onAuthTokenChanged()
        assertFalse(OpenReplay.awaitingAuthRefresh)
        OpenReplay.onUnauthorized(null, generation)
        assertFalse(OpenReplay.awaitingAuthRefresh)
    }

    @Test
    fun secondRejectionRequiresAnotherTokenChange() {
        OpenReplay.onAuthTokenChanged()
        OpenReplay.onUnauthorized(null, SessionRequest.generation.get())
        assertTrue(OpenReplay.awaitingAuthRefresh)
        OpenReplay.onAuthTokenChanged()
        OpenReplay.onUnauthorized(null, SessionRequest.generation.get())
        assertTrue(OpenReplay.awaitingAuthRefresh)
        OpenReplay.onAuthTokenChanged()
    }

    @Test
    fun unownedArchiveCannotBorrowANewSessionAfterRestart() {
        val current = SessionResponse("device", "new", emptyList(), "rider-2", 1, "low", "project")
        assertNull(NetworkManager.archiveSession("rider-20-123.tar.gz", current))
        assertSame(current, NetworkManager.archiveSession("rider-2-123.tar.gz", current))
    }

    @Test
    fun backgroundRejectionSurvivesReturn() {
        OpenReplay.onBackground()
        OpenReplay.onUnauthorized(null, SessionRequest.generation.get())
        OpenReplay.onForeground()
        assertTrue(OpenReplay.awaitingAuthRefresh)
        OpenReplay.onAuthTokenChanged()
        assertFalse(OpenReplay.awaitingAuthRefresh)
    }

    @Test
    fun lateUploadRejectionDoesNotResetAnotherSession() {
        val previous = SessionResponse("device", "old", emptyList(), "1", 1, "low", "project")
        val generation = SessionRequest.generation.get()
        OpenReplay.onUnauthorized(previous)
        assertEquals(generation, SessionRequest.generation.get())
        assertFalse(OpenReplay.awaitingAuthRefresh)
    }
}
