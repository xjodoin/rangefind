package dev.rangefind.mobile

import org.json.JSONArray
import org.json.JSONObject
import java.io.Closeable

/** One native engine session. Call blocking methods on a worker thread. */
class Rangefind internal constructor(private val bindings: Bindings) : Closeable {
    constructor() : this(NativeBindings)

    private var handle = bindings.create().also { check(it != 0L) { "Could not create Rangefind session" } }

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

    fun request(method: String, params: JSONObject = JSONObject()): JSONObject =
        when (val result = requestValue(method, params)) {
            null -> JSONObject()
            is JSONObject -> result
            else -> throw RangefindException("Expected an object for $method. Use requestValue for array and scalar results.")
        }

    /** Raw JSON access for array, scalar and nullable results. */
    @Synchronized
    fun requestValue(method: String, params: JSONObject = JSONObject()): Any? {
        check(handle != 0L) { "Rangefind session closed" }
        val message = JSONObject().put("method", method).put("params", params)
        val response = JSONObject(bindings.request(handle, message.toString()))
        if (!response.getBoolean("ok")) {
            throw RangefindException(
                response.optString("error", "Rangefind request failed"),
                response.opt("code") as? String,
                response.opt("minimumVersion") as? String
            )
        }
        return if (response.isNull("value")) null else response.get("value")
    }

    @Synchronized
    override fun close() {
        if (handle == 0L) return
        bindings.close(handle)
        handle = 0L
    }
}

class RangefindException @JvmOverloads constructor(
    message: String,
    val code: String? = null,
    val minimumVersion: String? = null
) : Exception(message)

internal interface Bindings {
    fun create(): Long
    fun request(handle: Long, json: String): String
    fun close(handle: Long)
}

internal object NativeBindings : Bindings {
    init {
        System.loadLibrary("rangefind_mobile")
        check(version() == 1) { "Unsupported Rangefind mobile ABI" }
    }

    private external fun version(): Int

    external override fun create(): Long
    external override fun request(handle: Long, json: String): String
    external override fun close(handle: Long)
}
