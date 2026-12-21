package com.openreplay.tracker

/** Accessed under the tracker session lock. Only activity lifecycle transitions count. */
internal class BackgroundSessionTimer {
    private var backgroundSinceMs: Long? = null
    val inBackground: Boolean get() = backgroundSinceMs != null

    fun background(elapsedMs: Long) {
        if (!inBackground) backgroundSinceMs = elapsedMs
    }

    fun foreground(elapsedMs: Long, timeoutMs: Long): Boolean {
        val since = backgroundSinceMs ?: return false
        reset()
        return timeoutMs > 0 && elapsedMs - since >= timeoutMs
    }

    fun reset() {
        backgroundSinceMs = null
    }
}
