package com.openreplay.tracker.managers

import android.content.Context
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import android.net.TrafficStats
import android.os.Build
import com.google.gson.Gson
import com.google.gson.reflect.TypeToken
import com.openreplay.tracker.OpenReplay
import com.openreplay.tracker.models.SessionResponse
import com.openreplay.tracker.models.SessionRequest
import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import java.io.BufferedOutputStream
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.io.OutputStream
import java.net.HttpURLConnection
import java.net.URL
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.GZIPOutputStream

object NetworkManager {
    private const val START_URL = "/v1/mobile/start"
    private const val INGEST_URL = "/v1/mobile/i"
    private const val LATE_URL = "/v1/mobile/late"
    private const val IMAGES_URL = "/v1/mobile/images"
    private const val CONDITIONS = "/v1/mobile/conditions"
    
    // Network configuration
    private const val THREAD_STATS_TAG = 1000
    private const val CONNECT_TIMEOUT_MS = 30000 // 30 seconds
    private const val READ_TIMEOUT_MS = 30000 // 30 seconds

    private const val IMAGE_UPLOAD_MAX_CONCURRENCY = 2
    private const val IMAGE_BACKOFF_BASE_MS = 1_000L
    private const val IMAGE_BACKOFF_CAP_MS = 30_000L

    const val DEFAULT_MAX_IMAGE_UPLOAD_SIZE_BYTES = 5L * 1024 * 1024 // 5 MB

    // Skip uploading image archives larger than this. The archive can never be
    // ingested if it is over the limit, so we drop it instead of retrying forever.
    // Configured by the client via OROptions.maxImageArchiveSizeBytes at SDK start.
    @Volatile
    var maxImageUploadSizeBytes: Long = DEFAULT_MAX_IMAGE_UPLOAD_SIZE_BYTES

    private val networkScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val imageUploadSemaphore = Semaphore(IMAGE_UPLOAD_MAX_CONCURRENCY)
    private val consecutiveImageFailures = AtomicInteger(0)
    @Volatile
    private var imageBackoffUntilMs = 0L

    var baseUrl = "https://api.openreplay.com/ingest"

    @Volatile
    var sessionId: String? = null

    @Volatile
    var projectId: String? = null

    private var writeToFile = false
    private lateinit var appContext: Context

    private const val MAX_IMAGE_UPLOAD_RETRIES = 5
    private const val IMAGE_UPLOAD_BACKOFF_BASE_MS = 1000L

    private data class ImageUploadRetryState(
        var failureCount: Int = 0,
        var nextRetryAtMs: Long = 0L
    )

    private val imageUploadRetryStates = mutableMapOf<String, ImageUploadRetryState>()
    private val imageUploadRetryLock = Any()

    private fun shouldSkipImageUpload(name: String): Boolean {
        synchronized(imageUploadRetryLock) {
            val state = imageUploadRetryStates[name] ?: return false
            if (state.failureCount >= MAX_IMAGE_UPLOAD_RETRIES) return true
            return System.currentTimeMillis() < state.nextRetryAtMs
        }
    }

    private fun recordImageUploadFailure(name: String) {
        synchronized(imageUploadRetryLock) {
            val state = imageUploadRetryStates.getOrPut(name) { ImageUploadRetryState() }
            state.failureCount++
            if (state.failureCount < MAX_IMAGE_UPLOAD_RETRIES) {
                val backoffMs = IMAGE_UPLOAD_BACKOFF_BASE_MS * (1L shl (state.failureCount - 1))
                state.nextRetryAtMs = System.currentTimeMillis() + backoffMs
            }
        }
    }

    private fun clearImageUploadRetryState(name: String) {
        synchronized(imageUploadRetryLock) {
            imageUploadRetryStates.remove(name)
        }
    }

    /**
     * True when the archive exceeds the upload size limit and must not be sent.
     * Uses [File.length] (a single filesystem stat) so it is safe to call on the
     * hot path. A missing file reports length 0 and is therefore not "too large".
     * Visible for testing.
     */
    internal fun isImageArchiveTooLarge(archive: File): Boolean =
        archive.length() > maxImageUploadSizeBytes

    private fun discardArchive(name: String, archive: File) {
        if (!archive.exists() || archive.delete()) clearImageUploadRetryState(name)
    }

    private fun handleImageUploadFailure(name: String, archive: File) {
        recordImageUploadFailure(name)
        val retriesExhausted = synchronized(imageUploadRetryLock) {
            (imageUploadRetryStates[name]?.failureCount ?: 0) >= MAX_IMAGE_UPLOAD_RETRIES
        }
        if (!retriesExhausted) {
            return
        }
        clearImageUploadRetryState(name)
        if (!archive.exists()) {
            return
        }
        if (archive.delete()) {
            DebugUtils.log(
                "Deleted archive after $MAX_IMAGE_UPLOAD_RETRIES failed uploads: $name"
            )
        } else {
            DebugUtils.error(
                "Failed to delete archive after $MAX_IMAGE_UPLOAD_RETRIES failed uploads: $name"
            )
        }
    }

    fun initialize(context: Context) {
        appContext = context.applicationContext // Avoid memory leaks
    }

    fun getAppContext(): Context {
        if (!this::appContext.isInitialized) {
            throw IllegalStateException("NetworkManager must be initialized with a Context before usage.")
        }
        return appContext
    }

    private suspend fun createRequest(
        method: String,
        path: String,
        body: ByteArray? = null,
        headers: Map<String, String>? = null
    ): HttpURLConnection = createRequest(
        method = method,
        path = path,
        contentLength = body?.size?.toLong(),
        bodyWriter = body?.let { bytes -> { os: OutputStream -> os.write(bytes) } },
        headers = headers,
    )

    private suspend fun createRequest(
        method: String,
        path: String,
        contentLength: Long?,
        bodyWriter: ((OutputStream) -> Unit)?,
        headers: Map<String, String>?
    ): HttpURLConnection = withContext(Dispatchers.IO) {
        val url = URL(baseUrl + path)
        val connection = url.openConnection() as HttpURLConnection

        try {
            TrafficStats.setThreadStatsTag(THREAD_STATS_TAG)

            connection.requestMethod = method
            connection.doInput = true
            connection.useCaches = false
            connection.connectTimeout = CONNECT_TIMEOUT_MS
            connection.readTimeout = READ_TIMEOUT_MS

            headers?.forEach { (key, value) -> connection.setRequestProperty(key, value) }

            if (bodyWriter != null && contentLength != null) {
                connection.doOutput = true
                connection.setFixedLengthStreamingMode(contentLength)
                BufferedOutputStream(connection.outputStream).use { outputStream ->
                    bodyWriter(outputStream)
                    outputStream.flush()
                }
            }
        } catch (e: Exception) {
            connection.disconnect()
            throw e
        } finally {
            TrafficStats.clearThreadStatsTag()
        }

        return@withContext connection
    }

    /**
     * Check if network is available
     */
    private fun isNetworkAvailable(): Boolean = !OpenReplay.awaitingAuthRefresh && canStartSession(wifiOnly = false)

    internal fun canStartSession(wifiOnly: Boolean): Boolean {
        if (!this::appContext.isInitialized) return false
        
        val connectivityManager = appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
            ?: return false

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
            val network = connectivityManager.activeNetwork ?: return false
            val capabilities = connectivityManager.getNetworkCapabilities(network) ?: return false
            return capabilities.hasCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET) &&
                (!wifiOnly || capabilities.hasTransport(NetworkCapabilities.TRANSPORT_WIFI))
        } else {
            @Suppress("DEPRECATION")
            val networkInfo = connectivityManager.activeNetworkInfo
            @Suppress("DEPRECATION")
            return networkInfo?.isConnected == true && (!wifiOnly || networkInfo.type == ConnectivityManager.TYPE_WIFI)
        }
    }

    /**
     * Read error stream for better error messages
     */
    private fun readErrorStream(connection: HttpURLConnection): String? {
        return try {
            connection.errorStream?.bufferedReader()?.readText()
        } catch (e: Exception) {
            null
        }
    }


    private suspend fun rejectSession(session: SessionResponse) {
        session.unauthorized = true
        withContext(Dispatchers.Main) { OpenReplay.onUnauthorized(session) }
        UserDefaults.clearRejectedToken(session.token)
    }

    internal fun clearSession() {
        projectId = null
        sessionId = null
    }

    fun createSession(params: Map<String, Any>, completion: (SessionResponse?) -> Unit) {
        val generation = SessionRequest.generation.get()
        networkScope.launch {
            if (writeToFile) {
                withContext(Dispatchers.Main) { completion(null) }
                return@launch
            }

            if (!isNetworkAvailable()) {
                DebugUtils.error("No network connection available for createSession")
                withContext(Dispatchers.Main) { completion(null) }
                return@launch
            }

            val json = Gson().toJson(params).toByteArray()
            var request: HttpURLConnection? = null

            try {
                request = createRequest(
                    "POST",
                    START_URL,
                    body = json,
                    headers = mapOf("Content-Type" to "application/json; charset=utf-8")
                )

                val responseCode = request.responseCode
                if (responseCode == HttpURLConnection.HTTP_UNAUTHORIZED) {
                    withContext(Dispatchers.Main) {
                        OpenReplay.onUnauthorized(null, generation)
                        completion(null)
                    }
                    return@launch
                }
                if (responseCode !in 200..299) {
                    val errorBody = readErrorStream(request)
                    DebugUtils.error("createSession failed with code $responseCode: $errorBody")
                    withContext(Dispatchers.Main) { completion(null) }
                    return@launch
                }

                val body = request.inputStream.use { inputStream ->
                    inputStream.bufferedReader().readText()
                }

                if (body.isNotEmpty()) {
                    val sessionResponse = Gson().fromJson(body, SessionResponse::class.java)
                    synchronized(OpenReplay.sessionLock) {
                        if (SessionRequest.generation.get() != generation) return@launch
                        sessionId = sessionResponse.sessionID
                        projectId = sessionResponse.projectID
                    }
                    UserDefaults.lastToken = sessionResponse.token

                    DebugUtils.log("Session created successfully: $sessionId")
                    withContext(Dispatchers.Main) { completion(sessionResponse) }
                } else {
                    DebugUtils.error("Empty response body for createSession")
                    withContext(Dispatchers.Main) { completion(null) }
                }
            } catch (e: Exception) {
                DebugUtils.error("Error in createSession: ${e.message}")
                withContext(Dispatchers.Main) { completion(null) }
            } finally {
                request?.disconnect()
            }
        }
    }

    fun sendMessage(content: ByteArray, completion: (Boolean) -> Unit) {
        val session = SessionRequest.currentSession()
        networkScope.launch {
            if (writeToFile) {
                appendLocalFile(content)
                return@launch
            }

            if (session == null || session.unauthorized || !isNetworkAvailable()) {
                withContext(Dispatchers.Main) { completion(false) }
                return@launch
            }

            val compressedContent = try {
                compressData(content).also {
                    DebugUtils.log("Compressed ${content.size} bytes to ${it.size} bytes")
                }
            } catch (e: Exception) {
                DebugUtils.error("Error with compression: ${e.message}")
                content
            }

            var request: HttpURLConnection? = null
            try {
                request = createRequest(
                    "POST",
                    INGEST_URL,
                    body = compressedContent,
                    headers = mapOf(
                        "Authorization" to "Bearer ${session.token}",
                        "Content-Encoding" to "gzip",
                        "Content-Type" to "application/octet-stream"
                    )
                )

                val responseCode = request.responseCode
                if (responseCode == HttpURLConnection.HTTP_UNAUTHORIZED) {
                    rejectSession(session)
                    withContext(Dispatchers.Main) { completion(false) }
                } else if (responseCode in 200..299) {
                    DebugUtils.log("Message sent successfully")
                    withContext(Dispatchers.Main) { completion(true) }
                } else {
                    val errorBody = readErrorStream(request)
                    DebugUtils.error("Failed to send message: $responseCode - $errorBody")
                    withContext(Dispatchers.Main) { completion(false) }
                }
            } catch (e: Exception) {
                DebugUtils.error("Message sending failed: ${e.message}")
                withContext(Dispatchers.Main) { completion(false) }
            } finally {
                request?.disconnect()
            }
        }
    }

    fun getConditions(completion: (List<ApiResponse>) -> Unit) {
        val session = SessionRequest.currentSession()
        networkScope.launch {
            if (session == null || session.unauthorized) {
                withContext(Dispatchers.Main) { completion(emptyList()) }
                return@launch
            }

            if (!isNetworkAvailable()) {
                DebugUtils.error("No network connection available for getConditions")
                withContext(Dispatchers.Main) { completion(emptyList()) }
                return@launch
            }

            var request: HttpURLConnection? = null
            try {
                request = createRequest(
                    method = "GET",
                    path = "$CONDITIONS/${session.projectID}",
                    headers = mapOf("Authorization" to "Bearer ${session.token}")
                )

                val responseCode = request.responseCode
                if (responseCode == HttpURLConnection.HTTP_UNAUTHORIZED) {
                    rejectSession(session)
                    withContext(Dispatchers.Main) { completion(emptyList()) }
                    return@launch
                }
                if (responseCode !in 200..299) {
                    val errorBody = readErrorStream(request)
                    DebugUtils.error("getConditions failed with code $responseCode: $errorBody")
                    withContext(Dispatchers.Main) { completion(emptyList()) }
                    return@launch
                }

                val responseBody = request.inputStream.use { inputStream ->
                    inputStream.bufferedReader().readText()
                }
                val gson = Gson()
                val type = object : TypeToken<Map<String, List<ApiResponse>>>() {}.type
                val jsonResponse = gson.fromJson<Map<String, List<ApiResponse>>>(responseBody, type)
                val conditions = jsonResponse["conditions"] ?: emptyList()
                
                DebugUtils.log("Conditions fetched: ${conditions.size} items")
                withContext(Dispatchers.Main) { completion(conditions) }
            } catch (e: Exception) {
                DebugUtils.error("Conditions fetch error: ${e.message}")
                withContext(Dispatchers.Main) { completion(emptyList()) }
            } finally {
                request?.disconnect()
            }
        }
    }

    private fun compressData(data: ByteArray): ByteArray {
        val byteArrayOutputStream = ByteArrayOutputStream()
        GZIPOutputStream(byteArrayOutputStream).use { gzipOutputStream ->
            gzipOutputStream.write(data)
        }
        return byteArrayOutputStream.toByteArray()
    }

    private fun appendLocalFile(data: ByteArray) {
        networkScope.launch {
            val filePath = File(getAppContext().filesDir, "session.dat")
            try {
                // Create parent directories if they don't exist
                filePath.parentFile?.mkdirs()
                
                // Append data to file
                FileOutputStream(filePath, true).use { outputStream ->
                    outputStream.write(data)
                }
                
                DebugUtils.log("Data appended to file at: ${filePath.absolutePath}")
            } catch (e: IOException) {
                DebugUtils.error("File append error: ${e.message}")
            }
        }
    }

    fun sendLateMessage(content: ByteArray, completion: (Boolean) -> Unit) =
        sendLateMessage(content, null, completion)

    internal fun sendLateMessage(content: ByteArray, source: File?, completion: (Boolean) -> Unit) {
        networkScope.launch {
            val token = UserDefaults.lastToken ?: run {
                DebugUtils.error("No last token found for sendLateMessage.")
                withContext(Dispatchers.Main) { completion(false) }
                return@launch
            }

            val owner = SessionRequest.currentSession()?.takeIf { it.token == token }
            if (owner?.unauthorized == true || !isNetworkAvailable()) {
                withContext(Dispatchers.Main) { completion(false) }
                return@launch
            }

            val compressedContent = try {
                compressData(content).also {
                    DebugUtils.log("Compressed late message ${content.size} bytes to ${it.size} bytes")
                }
            } catch (e: Exception) {
                DebugUtils.error("Error compressing late message: ${e.message}")
                content
            }

            var request: HttpURLConnection? = null
            try {
                request = createRequest(
                    method = "POST",
                    path = LATE_URL,
                    body = compressedContent,
                    headers = mapOf(
                        "Authorization" to "Bearer $token",
                        "Content-Encoding" to "gzip",
                        "Content-Type" to "application/octet-stream"
                    )
                )

                val responseCode = request.responseCode
                if (responseCode == HttpURLConnection.HTTP_UNAUTHORIZED) {
                    if (owner != null) rejectSession(owner) else UserDefaults.clearRejectedToken(token)
                    // Do not replay rejected data with the next session's token.
                    if (source != null && source.isFile && source.readBytes().contentEquals(content)) {
                        source.delete()
                    }
                    withContext(Dispatchers.Main) { completion(false) }
                } else if (responseCode in 200..299) {
                    DebugUtils.log("Late message sent successfully")
                    withContext(Dispatchers.Main) { completion(true) }
                } else {
                    val errorBody = readErrorStream(request)
                    DebugUtils.error("Failed to send late message: $responseCode - $errorBody")
                    withContext(Dispatchers.Main) { completion(false) }
                }
            } catch (e: Exception) {
                DebugUtils.error("Error sending late message: ${e.message}")
                withContext(Dispatchers.Main) { completion(false) }
            } finally {
                request?.disconnect()
            }
        }
    }

    private data class MultipartParts(
        val formHeaders: List<ByteArray>,
        val fileHeader: ByteArray,
        val file: File,
        val fileTrailer: ByteArray,
        val closing: ByteArray,
    ) {
        // Capture the length once so it matches what writeTo() streams below; the
        // archive file is immutable once created, so this stays consistent.
        private val fileLength: Long = file.length()

        val contentLength: Long =
            formHeaders.sumOf { it.size.toLong() } +
                fileHeader.size.toLong() +
                fileLength +
                fileTrailer.size.toLong() +
                closing.size.toLong()

        fun writeTo(out: OutputStream) {
            formHeaders.forEach { out.write(it) }
            out.write(fileHeader)
            // Stream the archive straight from disk; never hold it fully in memory.
            file.inputStream().use { it.copyTo(out) }
            out.write(fileTrailer)
            out.write(closing)
        }
    }

    private fun buildMultipartParts(
        boundary: String,
        formFields: Map<String, String>,
        fileFieldName: String,
        fileName: String,
        file: File,
    ): MultipartParts {
        val formHeaders = formFields.map { (name, value) ->
            ("--$boundary\r\n" +
                "Content-Disposition: form-data; name=\"$name\"\r\n\r\n" +
                "$value\r\n").toByteArray(Charsets.UTF_8)
        }
        val fileHeader = ("--$boundary\r\n" +
            "Content-Disposition: form-data; name=\"$fileFieldName\"; filename=\"$fileName\"\r\n" +
            "Content-Type: application/gzip\r\n\r\n").toByteArray(Charsets.UTF_8)
        val fileTrailer = "\r\n".toByteArray(Charsets.UTF_8)
        val closing = "--$boundary--\r\n".toByteArray(Charsets.UTF_8)
        return MultipartParts(formHeaders, fileHeader, file, fileTrailer, closing)
    }

    // Archive names end in -<timestamp>.tar.gz. Session IDs can themselves contain dashes.
    internal fun archiveSession(name: String, current: SessionResponse?): SessionResponse? =
        current?.takeIf { name.substringBeforeLast('-', "") == it.sessionID }

    fun sendImages(
        projectKey: String,
        images: File,
        name: String,
        completion: (Boolean) -> Unit
    ) {
        val originalSession = SessionRequest.currentSession()
        networkScope.launch {
            if (shouldSkipImageUpload(name)) {
                withContext(Dispatchers.Main) { completion(false) }
                return@launch
            }

            // Cheap filesystem stat (single syscall, no I/O on contents). Reject
            // oversized archives before touching the network or the upload semaphore.
            // The archive is deleted so it is not re-enumerated and re-checked forever.
            if (isImageArchiveTooLarge(images)) {
                DebugUtils.error(
                    "Skipping image upload: archive $name is ${images.length()} bytes " +
                        "(>$maxImageUploadSizeBytes limit)"
                )
                clearImageUploadRetryState(name)
                if (images.exists()) runCatching { images.delete() }
                withContext(Dispatchers.Main) { completion(false) }
                return@launch
            }

            val session = archiveSession(name, originalSession)
            if (session == null || session.unauthorized) {
                discardArchive(name, images)
                withContext(Dispatchers.Main) { completion(false) }
                return@launch
            }

            if (!isNetworkAvailable()) {
                withContext(Dispatchers.Main) { completion(false) }
                return@launch
            }

            imageUploadSemaphore.withPermit {
                val waitMs = imageBackoffUntilMs - System.currentTimeMillis()
                if (waitMs > 0) delay(waitMs)

                var success = false
                var request: HttpURLConnection? = null
                try {
                    // Another request can revoke the session while this file waits for a permit.
                    if (session.unauthorized || OpenReplay.awaitingAuthRefresh) return@withPermit
                    val boundary = "Boundary-${UUID.randomUUID()}"
                    val parts = buildMultipartParts(
                        boundary = boundary,
                        formFields = mapOf("projectKey" to projectKey),
                        fileFieldName = "batch",
                        fileName = name,
                        file = images,
                    )

                    request = createRequest(
                        method = "POST",
                        path = IMAGES_URL,
                        contentLength = parts.contentLength,
                        bodyWriter = { os -> parts.writeTo(os) },
                        headers = mapOf(
                            "Authorization" to "Bearer ${session.token}",
                            "Content-Type" to "multipart/form-data; boundary=$boundary"
                        )
                    )

                    val responseCode = request.responseCode
                    if (responseCode == HttpURLConnection.HTTP_UNAUTHORIZED) {
                        rejectSession(session)
                    } else if (responseCode in 200..299) {
                        success = true
                        clearImageUploadRetryState(name)
                        DebugUtils.log("Images sent successfully")
                    } else {
                        val errorBody = readErrorStream(request)
                        handleImageUploadFailure(name, images)
                        DebugUtils.error("Failed to send images: $responseCode - $errorBody")
                    }
                } catch (e: Exception) {
                    handleImageUploadFailure(name, images)
                    DebugUtils.error("Error sending images: ${e.message}")
                } finally {
                    request?.disconnect()
                    if (session.unauthorized) {
                        discardArchive(name, images)
                    } else if (success) {
                        consecutiveImageFailures.set(0)
                        imageBackoffUntilMs = 0L
                    } else if (!OpenReplay.awaitingAuthRefresh) {
                        val n = consecutiveImageFailures.incrementAndGet()
                        val shift = (n - 1).coerceIn(0, 5)
                        val backoff = (IMAGE_BACKOFF_BASE_MS shl shift).coerceAtMost(IMAGE_BACKOFF_CAP_MS)
                        imageBackoffUntilMs = System.currentTimeMillis() + backoff
                        DebugUtils.log("Image upload backoff ${backoff}ms after $n consecutive failure(s)")
                    }
                    withContext(Dispatchers.Main) { completion(success) }
                }
            }
        }
    }

    /**
     * Cancel all pending network operations. Call this during app shutdown.
     */
    fun cancelAll() {
        networkScope.cancel()
        DebugUtils.log("NetworkManager: All network operations cancelled")
    }
}
