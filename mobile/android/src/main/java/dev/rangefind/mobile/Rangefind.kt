package dev.rangefind.mobile

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject
import java.io.Closeable
import java.lang.ref.PhantomReference
import java.lang.ref.ReferenceQueue
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/**
 * One native engine session backed by ABI v2 split Search / Routing / Mesh
 * lanes and raw UTF-8 ByteArray JNI calls (no Modified UTF-8 transcoding).
 *
 * Thread-safe without global `@Synchronized` locking across blocking I/O:
 * searches, route computations, and PulseMesh calls execute concurrently.
 */
class Rangefind internal constructor(private val bindings: Bindings) : Closeable {
    constructor() : this(NativeBindings)

    private val handle = AtomicLong(
        bindings.create().also { check(it != 0L) { "Could not create Rangefind session" } }
    )
    private val cleanupToken = SessionCleaner.register(this, handle.get(), bindings)

    @JvmOverloads
    fun open(
        baseUrl: String,
        cacheBudgetBytes: Long = 32L * 1024 * 1024,
        manifest: String? = null,
        cacheDir: String? = null,
        diskCacheBudgetBytes: Long? = null
    ): JSONObject =
        request("open", JSONObject().put("baseUrl", baseUrl).put("cacheBudgetBytes", cacheBudgetBytes).apply {
            if (!manifest.isNullOrBlank()) put("manifest", manifest)
            if (!cacheDir.isNullOrBlank()) put("cacheDir", cacheDir)
            if (diskCacheBudgetBytes != null) put("diskCacheBudgetBytes", diskCacheBudgetBytes)
        })

    fun search(query: String, anchor: JSONObject? = null, size: Int = 20, shards: List<String> = emptyList()): JSONObject =
        request("places.search", JSONObject().put("q", query).put("anchor", anchor).put("size", size).apply {
            if (shards.isNotEmpty()) put("shards", JSONArray(shards))
        })

    fun suggest(query: String, anchor: JSONObject? = null, inputOffset: Int = query.length): JSONObject =
        request("places.suggest", JSONObject().put("q", query).put("anchor", anchor).put("inputOffset", inputOffset))

    fun reverse(lat: Double, lon: Double): JSONObject =
        request("places.reverse", JSONObject().put("lat", lat).put("lon", lon))

    fun geoContains(
        lat: Double,
        lon: Double,
        marginMeters: Double = 50.0,
        layers: List<String> = emptyList(),
        kinds: List<String> = emptyList(),
        includeGeometry: Boolean = false
    ): JSONObject = request(
        "geoContains",
        JSONObject()
            .put("lat", lat)
            .put("lon", lon)
            .put("marginMeters", marginMeters)
            .put("includeGeometry", includeGeometry)
            .apply {
                if (layers.isNotEmpty()) put("layers", JSONArray(layers))
                if (kinds.isNotEmpty()) put("kinds", JSONArray(kinds))
            }
    )

    fun geoIntersects(
        west: Double,
        south: Double,
        east: Double,
        north: Double,
        layers: List<String> = emptyList(),
        kinds: List<String> = emptyList(),
        toleranceDegrees: Double = 0.0,
        limit: Int? = null
    ): JSONObject = request(
        "geoIntersects",
        JSONObject()
            .put("bbox", JSONArray(listOf(west, south, east, north)))
            .put("toleranceDegrees", toleranceDegrees)
            .apply {
                if (layers.isNotEmpty()) put("layers", JSONArray(layers))
                if (kinds.isNotEmpty()) put("kinds", JSONArray(kinds))
                if (limit != null) put("limit", limit)
            }
    )

    @JvmOverloads
    fun route(
        fromLat: Double,
        fromLon: Double,
        toLat: Double,
        toLon: Double,
        alternatives: Int = 0,
        avoidTolls: Boolean = false,
        avoidFerries: Boolean = false,
        fromHeading: Double? = null,
        departureTime: String? = null
    ): JSONObject = request(
        "route",
        JSONObject()
            .put("from", JSONObject().put("lat", fromLat).put("lon", fromLon))
            .put("to", JSONObject().put("lat", toLat).put("lon", toLon))
            .put("alternatives", alternatives)
            .apply {
                if (avoidTolls || avoidFerries) {
                    put("avoid", JSONObject().put("tolls", avoidTolls).put("ferries", avoidFerries))
                }
                if (fromHeading != null) put("fromHeading", fromHeading)
                if (!departureTime.isNullOrBlank()) put("departureTime", departureTime)
            }
    )

    fun snap(lat: Double, lon: Double): JSONObject =
        request("snap", JSONObject().put("lat", lat).put("lon", lon))

    @JvmOverloads
    fun device(action: String, params: JSONObject = JSONObject()): Any? =
        requestValue("device", JSONObject(params.toString()).put("action", action))

    @JvmOverloads
    fun pulseMesh(action: String, params: JSONObject = JSONObject()): JSONObject =
        request("pulseMesh", JSONObject(params.toString()).put("action", action))

    fun nextRequestId(): Long = bindings.nextRequestId()

    fun cancel(requestId: Long) {
        val active = handle.get()
        if (active != 0L && requestId != 0L) {
            bindings.cancel(active, requestId)
        }
    }

    @JvmOverloads
    fun request(method: String, params: JSONObject = JSONObject(), requestId: Long = 0L): JSONObject =
        when (val result = requestValue(method, params, requestId)) {
            null -> JSONObject()
            is JSONObject -> result
            else -> throw RangefindException("Expected an object for $method. Use requestValue for array and scalar results.")
        }

    /** Raw JSON access over UTF-8 ByteArray JNI ABI v2. */
    @JvmOverloads
    fun requestValue(method: String, params: JSONObject = JSONObject(), requestId: Long = 0L): Any? {
        val active = handle.get()
        check(active != 0L) { "Rangefind session closed" }
        val payload = JSONObject().put("method", method).put("params", params)
            .toString()
            .toByteArray(Charsets.UTF_8)
        val raw = bindings.requestBytes(active, payload, requestId)
        val response = JSONObject(String(raw, Charsets.UTF_8))
        if (!response.getBoolean("ok")) {
            throw RangefindException(
                response.optString("error", "Rangefind request failed"),
                response.opt("code") as? String,
                response.opt("minimumVersion") as? String
            )
        }
        return if (response.isNull("value")) null else response.get("value")
    }

    suspend fun requestValueAsync(method: String, params: JSONObject = JSONObject()): Any? {
        val reqId = nextRequestId()
        return withContext(Dispatchers.IO) {
            suspendCancellableCoroutine { continuation ->
                continuation.invokeOnCancellation { cancel(reqId) }
                try {
                    continuation.resume(requestValue(method, params, reqId))
                } catch (error: Throwable) {
                    continuation.resumeWithException(error)
                }
            }
        }
    }

    suspend fun requestAsync(method: String, params: JSONObject = JSONObject()): JSONObject =
        when (val result = requestValueAsync(method, params)) {
            null -> JSONObject()
            is JSONObject -> result
            else -> throw RangefindException("Expected an object for $method. Use requestValueAsync for array and scalar results.")
        }

    suspend fun openAsync(
        baseUrl: String,
        cacheBudgetBytes: Long = 32L * 1024 * 1024,
        manifest: String? = null,
        cacheDir: String? = null,
        diskCacheBudgetBytes: Long? = null
    ): JSONObject = requestAsync(
        "open",
        JSONObject().put("baseUrl", baseUrl).put("cacheBudgetBytes", cacheBudgetBytes).apply {
            if (!manifest.isNullOrBlank()) put("manifest", manifest)
            if (!cacheDir.isNullOrBlank()) put("cacheDir", cacheDir)
            if (diskCacheBudgetBytes != null) put("diskCacheBudgetBytes", diskCacheBudgetBytes)
        }
    )

    suspend fun searchAsync(
        query: String,
        anchor: JSONObject? = null,
        size: Int = 20,
        shards: List<String> = emptyList()
    ): JSONObject = requestAsync(
        "places.search",
        JSONObject().put("q", query).put("anchor", anchor).put("size", size).apply {
            if (shards.isNotEmpty()) put("shards", JSONArray(shards))
        }
    )

    suspend fun routeAsync(
        fromLat: Double,
        fromLon: Double,
        toLat: Double,
        toLon: Double,
        alternatives: Int = 0,
        avoidTolls: Boolean = false,
        avoidFerries: Boolean = false,
        fromHeading: Double? = null,
        departureTime: String? = null
    ): JSONObject = requestAsync(
        "route",
        JSONObject()
            .put("from", JSONObject().put("lat", fromLat).put("lon", fromLon))
            .put("to", JSONObject().put("lat", toLat).put("lon", toLon))
            .put("alternatives", alternatives)
            .apply {
                if (avoidTolls || avoidFerries) {
                    put("avoid", JSONObject().put("tolls", avoidTolls).put("ferries", avoidFerries))
                }
                if (fromHeading != null) put("fromHeading", fromHeading)
                if (!departureTime.isNullOrBlank()) put("departureTime", departureTime)
            }
    )

    suspend fun snapAsync(lat: Double, lon: Double): JSONObject =
        requestAsync("snap", JSONObject().put("lat", lat).put("lon", lon))

    suspend fun deviceAsync(action: String, params: JSONObject = JSONObject()): Any? =
        requestValueAsync("device", JSONObject(params.toString()).put("action", action))

    suspend fun pulseMeshAsync(action: String, params: JSONObject = JSONObject()): JSONObject =
        requestAsync("pulseMesh", JSONObject(params.toString()).put("action", action))

    override fun close() {
        val active = handle.getAndSet(0L)
        if (active == 0L) return
        cleanupToken.cancel()
        bindings.close(active)
    }
}

class RangefindException @JvmOverloads constructor(
    message: String,
    val code: String? = null,
    val minimumVersion: String? = null
) : Exception(message)

/**
 * Portable API-24+ native session leak guard using `PhantomReference` +
 * `ReferenceQueue` (avoids API-33-only `java.lang.ref.Cleaner`).
 */
private object SessionCleaner {
    private val queue = ReferenceQueue<Rangefind>()
    private val active = ConcurrentHashMap.newKeySet<CleanupRef>()

    init {
        Thread({
            while (true) {
                try {
                    val ref = queue.remove() as? CleanupRef ?: continue
                    active.remove(ref)
                    ref.run()
                } catch (_: InterruptedException) {
                    return@Thread
                }
            }
        }, "rangefind-cleaner").apply {
            isDaemon = true
            start()
        }
    }

    fun register(owner: Rangefind, handle: Long, bindings: Bindings): CleanupRef {
        val ref = CleanupRef(owner, queue, handle, bindings)
        active.add(ref)
        return ref
    }

    class CleanupRef(
        owner: Rangefind,
        queue: ReferenceQueue<Rangefind>,
        private val handle: Long,
        private val bindings: Bindings
    ) : PhantomReference<Rangefind>(owner, queue) {
        private val released = AtomicLong(handle)

        fun run() {
            val h = released.getAndSet(0L)
            if (h != 0L) {
                bindings.close(h)
            }
        }

        fun cancel() {
            released.set(0L)
            active.remove(this)
            clear()
        }
    }
}

internal interface Bindings {
    fun create(): Long
    fun nextRequestId(): Long
    fun requestBytes(handle: Long, input: ByteArray, requestId: Long): ByteArray
    fun cancel(handle: Long, requestId: Long)
    fun close(handle: Long)
}

internal object NativeBindings : Bindings {
    init {
        System.loadLibrary("rangefind_mobile")
        check(version() == 2) { "Unsupported Rangefind mobile ABI" }
    }

    private external fun version(): Int

    external override fun create(): Long
    external override fun nextRequestId(): Long
    external override fun requestBytes(handle: Long, input: ByteArray, requestId: Long): ByteArray
    external override fun cancel(handle: Long, requestId: Long)
    external override fun close(handle: Long)
}
